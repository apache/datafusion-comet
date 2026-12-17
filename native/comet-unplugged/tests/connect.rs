// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.
//! The Spark Connect server, in one process without Ballista, driven by a gRPC client the way
//! PySpark drives it.

use std::collections::HashMap;
use std::io::Cursor;

use comet_unplugged::connect::proto::expression::{self as pe, literal::LiteralType, ExprType};
use comet_unplugged::connect::proto::relation::RelType;
use comet_unplugged::connect::proto::spark_connect_service_client::SparkConnectServiceClient;
use comet_unplugged::connect::proto::*;
use comet_unplugged::connect::{Backend, SparkConnectServer};
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::util::pretty::pretty_format_batches;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Channel;

const SESSION: &str = "c8a7e0b4-8b4f-4d0e-9d3c-2f5d3f1c9a01";

async fn client() -> SparkConnectServiceClient<Channel> {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(SparkConnectServer::new(Backend::Local).into_service())
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    SparkConnectServiceClient::connect(format!("http://{addr}"))
        .await
        .unwrap()
}

fn rel(rel_type: RelType) -> Relation {
    Relation {
        common: None,
        rel_type: Some(rel_type),
    }
}

fn sql(query: &str) -> Relation {
    rel(RelType::Sql(Sql {
        query: query.into(),
        ..Default::default()
    }))
}

fn expr(expr_type: ExprType) -> Expression {
    Expression {
        common: None,
        expr_type: Some(expr_type),
    }
}

fn col(name: &str) -> Expression {
    expr(ExprType::UnresolvedAttribute(pe::UnresolvedAttribute {
        unparsed_identifier: name.into(),
        ..Default::default()
    }))
}

fn long(v: i64) -> Expression {
    expr(ExprType::Literal(pe::Literal {
        literal_type: Some(LiteralType::Long(v)),
        ..Default::default()
    }))
}

fn call(name: &str, args: Vec<Expression>) -> Expression {
    expr(ExprType::UnresolvedFunction(pe::UnresolvedFunction {
        function_name: name.into(),
        arguments: args,
        ..Default::default()
    }))
}

async fn execute(
    client: &mut SparkConnectServiceClient<Channel>,
    root: Relation,
) -> Result<Vec<ExecutePlanResponse>, tonic::Status> {
    let request = ExecutePlanRequest {
        session_id: SESSION.into(),
        plan: Some(Plan {
            op_type: Some(plan::OpType::Root(root)),
        }),
        ..Default::default()
    };
    let mut stream = client.execute_plan(request).await?.into_inner();
    let mut responses = vec![];
    while let Some(r) = stream.message().await? {
        responses.push(r);
    }
    Ok(responses)
}

fn batches(responses: &[ExecutePlanResponse]) -> Vec<RecordBatch> {
    responses
        .iter()
        .filter_map(|r| match &r.response_type {
            Some(execute_plan_response::ResponseType::ArrowBatch(b)) => Some(b),
            _ => None,
        })
        .flat_map(|b| {
            StreamReader::try_new(Cursor::new(b.data.clone()), None)
                .unwrap()
                .map(|b| b.unwrap())
                .collect::<Vec<_>>()
        })
        .collect()
}

fn pretty(responses: &[ExecutePlanResponse]) -> String {
    pretty_format_batches(&batches(responses))
        .unwrap()
        .to_string()
}

#[tokio::test]
async fn runs_sql_and_sends_spark_types() {
    let mut client = client().await;
    let responses = execute(&mut client, sql("SELECT 7 / 2 AS d, 'x' AS s"))
        .await
        .unwrap();
    assert_eq!(
        pretty(&responses),
        [
            "+-----+---+",
            "| d   | s |",
            "+-----+---+",
            "| 3.5 | x |",
            "+-----+---+",
        ]
        .join("\n")
    );
    // Strings go to the client as Utf8, which PySpark reads, not as Utf8View.
    let batch = &batches(&responses)[0];
    assert_eq!(
        batch.schema().field(1).data_type(),
        &datafusion::arrow::datatypes::DataType::Utf8
    );
    let schema = responses.iter().find_map(|r| r.schema.clone()).unwrap();
    let Some(data_type::Kind::Struct(s)) = schema.kind else {
        panic!("schema is not a struct");
    };
    assert!(matches!(
        s.fields[0].data_type.as_ref().unwrap().kind,
        Some(data_type::Kind::Double(_))
    ));
    assert!(matches!(
        s.fields[1].data_type.as_ref().unwrap().kind,
        Some(data_type::Kind::String(_))
    ));
}

#[tokio::test]
async fn runs_dataframe_plans_with_spark_names() {
    let mut client = client().await;
    // spark.range(6).filter(col("ID") % 2 == 0).select(col("id") * 10)
    let range = rel(RelType::Range(Range {
        start: None,
        end: 6,
        step: 1,
        num_partitions: None,
    }));
    let filter = rel(RelType::Filter(Box::new(Filter {
        input: Some(Box::new(range)),
        condition: Some(call(
            "==",
            vec![call("%", vec![col("ID"), long(2)]), long(0)],
        )),
    })));
    let project = rel(RelType::Project(Box::new(Project {
        input: Some(Box::new(filter)),
        expressions: vec![call("*", vec![col("id"), long(10)])],
    })));
    assert_eq!(
        pretty(&execute(&mut client, project).await.unwrap()),
        [
            "+-----------+",
            "| (id * 10) |",
            "+-----------+",
            "| 0         |",
            "| 20        |",
            "| 40        |",
            "+-----------+",
        ]
        .join("\n")
    );
}

#[tokio::test]
async fn formats_show_like_spark() {
    let mut client = client().await;
    let show = rel(RelType::ShowString(Box::new(ShowString {
        input: Some(Box::new(sql(
            "SELECT * FROM (VALUES (1, 'a'), (2, NULL), (3, 'c')) t(id, v)",
        ))),
        num_rows: 2,
        truncate: 20,
        vertical: false,
    })));
    let batch = &batches(&execute(&mut client, show).await.unwrap())[0];
    let text = datafusion::arrow::array::as_string_array(batch.column(0)).value(0);
    assert_eq!(
        text,
        [
            "+---+----+",
            "| id|   v|",
            "+---+----+",
            "|  1|   a|",
            "|  2|NULL|",
            "+---+----+",
            "only showing top 2 rows",
            "",
        ]
        .join("\n")
    );
}

#[tokio::test]
async fn reports_analysis_errors_as_spark_exceptions() {
    let mut client = client().await;
    let project = rel(RelType::Project(Box::new(Project {
        input: Some(Box::new(sql("SELECT 1 AS a"))),
        expressions: vec![col("nope")],
    })));
    let status = execute(&mut client, project).await.unwrap_err();
    assert!(status.message().contains("UNRESOLVED_COLUMN"), "{status:?}");
    // PySpark raises the exception class named in the details' ErrorInfo.
    let details = String::from_utf8_lossy(status.details()).to_string();
    assert!(
        details.contains("org.apache.spark.sql.AnalysisException"),
        "{details}"
    );
}

#[tokio::test]
async fn answers_the_settings_clients_read() {
    let mut client = client().await;
    let request = ConfigRequest {
        session_id: SESSION.into(),
        operation: Some(config_request::Operation {
            op_type: Some(config_request::operation::OpType::Get(
                config_request::Get {
                    keys: vec![
                        "spark.sql.session.timeZone".into(),
                        "spark.sql.ansi.enabled".into(),
                    ],
                },
            )),
        }),
        ..Default::default()
    };
    let pairs: HashMap<String, Option<String>> = client
        .config(request)
        .await
        .unwrap()
        .into_inner()
        .pairs
        .into_iter()
        .map(|kv| (kv.key, kv.value))
        .collect();
    assert_eq!(pairs["spark.sql.session.timeZone"].as_deref(), Some("UTC"));
    assert_eq!(pairs["spark.sql.ansi.enabled"].as_deref(), Some("true"));
}
