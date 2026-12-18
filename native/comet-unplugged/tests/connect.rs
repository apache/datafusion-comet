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

fn catalog(cat_type: catalog::CatType) -> Relation {
    rel(RelType::Catalog(Catalog {
        cat_type: Some(cat_type),
    }))
}

#[tokio::test]
async fn names_and_types_local_rows_by_their_schema() {
    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::ipc::writer::StreamWriter;
    use std::sync::Arc;

    let mut client = client().await;
    // createDataFrame([(1, "a"), (2, None)], "key INT, value STRING")
    let schema = Arc::new(Schema::new(vec![
        Field::new("_1", DataType::Int64, true),
        Field::new("_2", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(StringArray::from(vec![Some("a"), None])),
        ],
    )
    .unwrap();
    let mut writer = StreamWriter::try_new(Vec::new(), &schema).unwrap();
    writer.write(&batch).unwrap();
    writer.finish().unwrap();
    let local = rel(RelType::LocalRelation(LocalRelation {
        data: Some(writer.into_inner().unwrap()),
        schema: Some("key INT, value STRING".into()),
    }));
    let responses = execute(&mut client, local).await.unwrap();
    assert_eq!(
        pretty(&responses),
        [
            "+-----+-------+",
            "| key | value |",
            "+-----+-------+",
            "| 1   | a     |",
            "| 2   |       |",
            "+-----+-------+",
        ]
        .join("\n")
    );
    assert_eq!(
        batches(&responses)[0].schema().field(0).data_type(),
        &DataType::Int32
    );
}

#[tokio::test]
async fn parses_ddl_schemas() {
    let mut client = client().await;
    let request = AnalyzePlanRequest {
        session_id: SESSION.into(),
        analyze: Some(analyze_plan_request::Analyze::DdlParse(
            analyze_plan_request::DdlParse {
                ddl_string: "a INT, b ARRAY<STRING> NOT NULL".into(),
            },
        )),
        ..Default::default()
    };
    let response = client.analyze_plan(request).await.unwrap().into_inner();
    let Some(analyze_plan_response::Result::DdlParse(parsed)) = response.result else {
        panic!("no DDL result");
    };
    let Some(data_type::Kind::Struct(s)) = parsed.parsed.unwrap().kind else {
        panic!("not a struct");
    };
    let fields: Vec<(String, bool)> = s
        .fields
        .iter()
        .map(|f| (f.name.clone(), f.nullable))
        .collect();
    assert_eq!(fields, vec![("a".into(), true), ("b".into(), false)]);
}

#[tokio::test]
async fn lists_and_drops_temporary_views() {
    use catalog::CatType;
    let mut client = client().await;
    // spark.sql sends a command, which runs DDL eagerly.
    let request = ExecutePlanRequest {
        session_id: SESSION.into(),
        plan: Some(Plan {
            op_type: Some(plan::OpType::Command(Command {
                command_type: Some(command::CommandType::SqlCommand(SqlCommand {
                    input: Some(sql("CREATE VIEW v AS SELECT 1 AS x")),
                    ..Default::default()
                })),
            })),
        }),
        ..Default::default()
    };
    let mut stream = client.execute_plan(request).await.unwrap().into_inner();
    while stream.message().await.unwrap().is_some() {}
    let current = execute(
        &mut client,
        catalog(CatType::CurrentDatabase(CurrentDatabase {})),
    )
    .await
    .unwrap();
    assert!(
        pretty(&current).contains("| default "),
        "{}",
        pretty(&current)
    );
    let tables = execute(
        &mut client,
        catalog(CatType::ListTables(ListTables {
            db_name: None,
            pattern: Some("v*".into()),
        })),
    )
    .await
    .unwrap();
    assert_eq!(
        pretty(&tables),
        [
            "+------+---------+-----------+-------------+-----------+-------------+",
            "| name | catalog | namespace | description | tableType | isTemporary |",
            "+------+---------+-----------+-------------+-----------+-------------+",
            "| v    |         | []        |             | TEMPORARY | true        |",
            "+------+---------+-----------+-------------+-----------+-------------+",
        ]
        .join("\n")
    );
    let dropped = execute(
        &mut client,
        catalog(CatType::DropTempView(DropTempView {
            view_name: "v".into(),
        })),
    )
    .await
    .unwrap();
    assert!(pretty(&dropped).contains("| true "), "{}", pretty(&dropped));
    let exists = execute(
        &mut client,
        catalog(CatType::TableExists(TableExists {
            table_name: "v".into(),
            db_name: None,
        })),
    )
    .await
    .unwrap();
    assert!(pretty(&exists).contains("| false "), "{}", pretty(&exists));
}

fn project(input: Relation, expressions: Vec<Expression>) -> Relation {
    rel(RelType::Project(Box::new(Project {
        input: Some(Box::new(input)),
        expressions,
    })))
}

fn int(v: i32) -> Expression {
    expr(ExprType::Literal(pe::Literal {
        literal_type: Some(LiteralType::Integer(v)),
        ..Default::default()
    }))
}

fn ascending(e: Expression) -> pe::SortOrder {
    pe::SortOrder {
        child: Some(Box::new(e)),
        direction: pe::sort_order::SortDirection::Ascending as i32,
        null_ordering: pe::sort_order::NullOrdering::SortNullsFirst as i32,
    }
}

#[tokio::test]
async fn runs_window_functions() {
    use pe::window::{window_frame, WindowFrame};
    let mut client = client().await;
    let input = sql("SELECT * FROM (VALUES ('a', 1), ('b', 2), ('a', 3)) t(k, v)");
    let bound = |n: i32| {
        Some(Box::new(window_frame::FrameBoundary {
            boundary: Some(window_frame::frame_boundary::Boundary::Value(Box::new(
                int(n),
            ))),
        }))
    };
    // row_number().over(Window.partitionBy("k").orderBy("v")), and
    // sum("v").over(Window.orderBy("v").rangeBetween(-1, 1)) over an INT column
    let row_number = expr(ExprType::Window(Box::new(pe::Window {
        window_function: Some(Box::new(call("row_number", vec![]))),
        partition_spec: vec![col("k")],
        order_spec: vec![ascending(col("v"))],
        frame_spec: None,
    })));
    let sliding = expr(ExprType::Window(Box::new(pe::Window {
        window_function: Some(Box::new(call("sum", vec![col("v")]))),
        partition_spec: vec![],
        order_spec: vec![ascending(col("v"))],
        frame_spec: Some(Box::new(WindowFrame {
            frame_type: window_frame::FrameType::Range as i32,
            lower: bound(-1),
            upper: bound(1),
        })),
    })));
    let plan = rel(RelType::Sort(Box::new(Sort {
        input: Some(Box::new(project(
            input,
            vec![col("v"), row_number, sliding],
        ))),
        order: vec![ascending(col("v"))],
        is_global: Some(true),
    })));
    let responses = execute(&mut client, plan).await.unwrap();
    let schema = batches(&responses)[0].schema();
    assert_eq!(
        schema.field(1).name(),
        "row_number() OVER (PARTITION BY k ORDER BY v ASC NULLS FIRST ROWS BETWEEN UNBOUNDED \
         PRECEDING AND CURRENT ROW)"
    );
    assert_eq!(
        schema.field(2).name(),
        "sum(v) OVER (ORDER BY v ASC NULLS FIRST RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING)"
    );
    let rows: Vec<String> = pretty(&responses)
        .lines()
        .skip(3)
        .filter(|l| l.starts_with("| "))
        .map(|l| l.split_whitespace().collect::<Vec<_>>().join(" "))
        .collect();
    assert_eq!(rows, ["| 1 | 1 | 3 |", "| 2 | 1 | 6 |", "| 3 | 2 | 5 |"]);
}

#[tokio::test]
async fn explodes_arrays_and_maps() {
    let mut client = client().await;
    let input = sql(
        "SELECT * FROM (VALUES (1, [10, 20], map('x', 1)), (2, [], map('y', 2)), (3, NULL, NULL)) \
         t(id, xs, m)",
    );
    let alias = |e: Expression, names: &[&str]| {
        expr(ExprType::Alias(Box::new(pe::Alias {
            expr: Some(Box::new(e)),
            name: names.iter().map(|n| n.to_string()).collect(),
            metadata: None,
        })))
    };
    let cases = [
        (
            call("posexplode", vec![col("xs")]),
            "pos,col",
            "1 0 10|1 1 20",
        ),
        (
            alias(call("explode_outer", vec![col("xs")]), &["x"]),
            "x",
            "1 10|1 20|2|3",
        ),
        (call("explode", vec![col("m")]), "key,value", "1 x 1|2 y 2"),
    ];
    for (generator, names, expected) in cases {
        let plan = rel(RelType::Sort(Box::new(Sort {
            input: Some(Box::new(project(input.clone(), vec![col("id"), generator]))),
            order: vec![ascending(col("id"))],
            is_global: Some(true),
        })));
        let responses = execute(&mut client, plan).await.unwrap();
        let schema = batches(&responses)[0].schema();
        let got: Vec<&str> = schema
            .fields()
            .iter()
            .skip(1)
            .map(|f| f.name().as_str())
            .collect();
        assert_eq!(got.join(","), names);
        let rows: Vec<String> = pretty(&responses)
            .lines()
            .skip(3)
            .filter(|l| l.starts_with("| "))
            .map(|l| {
                l.split('|')
                    .map(str::trim)
                    .filter(|c| !c.is_empty())
                    .collect::<Vec<_>>()
                    .join(" ")
            })
            .collect();
        // Nulls print as empty cells, which are dropped here.
        assert_eq!(rows.join("|"), expected, "{names}");
    }
}

async fn command(
    client: &mut SparkConnectServiceClient<Channel>,
    command_type: command::CommandType,
) -> Result<(), tonic::Status> {
    let request = ExecutePlanRequest {
        session_id: SESSION.into(),
        plan: Some(Plan {
            op_type: Some(plan::OpType::Command(Command {
                command_type: Some(command_type),
            })),
        }),
        ..Default::default()
    };
    let mut stream = client.execute_plan(request).await?.into_inner();
    while stream.message().await?.is_some() {}
    Ok(())
}

fn with_plan_id(mut r: Relation, id: i64) -> Relation {
    r.common = Some(RelationCommon {
        plan_id: Some(id),
        ..Default::default()
    });
    r
}

#[tokio::test]
async fn writes_and_reads_back_files() {
    use write_operation::{SaveMode, SaveType};
    let mut client = client().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("out").to_string_lossy().to_string();
    let write = |mode: SaveMode| {
        command::CommandType::WriteOperation(WriteOperation {
            input: Some(sql("SELECT * FROM (VALUES (1, 'a'), (2, 'b')) t(id, v)")),
            source: Some("parquet".into()),
            save_type: Some(SaveType::Path(path.clone())),
            mode: mode as i32,
            partitioning_columns: vec!["v".into()],
            ..Default::default()
        })
    };
    command(&mut client, write(SaveMode::ErrorIfExists))
        .await
        .unwrap();
    let again = command(&mut client, write(SaveMode::ErrorIfExists)).await;
    assert!(
        again.unwrap_err().message().contains("PATH_ALREADY_EXISTS"),
        "a second write to the path fails"
    );
    command(&mut client, write(SaveMode::Append)).await.unwrap();
    let read = rel(RelType::Read(Read {
        read_type: Some(read::ReadType::DataSource(read::DataSource {
            format: Some("parquet".into()),
            paths: vec![path.clone()],
            ..Default::default()
        })),
        ..Default::default()
    }));
    let overwrite_itself = command::CommandType::WriteOperation(WriteOperation {
        input: Some(read),
        source: Some("parquet".into()),
        save_type: Some(SaveType::Path(path.clone())),
        mode: SaveMode::Overwrite as i32,
        ..Default::default()
    });
    let refused = command(&mut client, overwrite_itself).await.unwrap_err();
    assert!(
        refused.message().contains("UNSUPPORTED_OVERWRITE.PATH"),
        "{}",
        refused.message()
    );
    let read = rel(RelType::Read(Read {
        read_type: Some(read::ReadType::DataSource(read::DataSource {
            format: Some("parquet".into()),
            paths: vec![path.clone()],
            ..Default::default()
        })),
        ..Default::default()
    }));
    let counted = rel(RelType::Aggregate(Box::new(Aggregate {
        input: Some(Box::new(read)),
        group_type: aggregate::GroupType::Groupby as i32,
        grouping_expressions: vec![col("v")],
        aggregate_expressions: vec![call("count", vec![col("id")])],
        ..Default::default()
    })));
    let sorted = rel(RelType::Sort(Box::new(Sort {
        input: Some(Box::new(counted)),
        order: vec![ascending(col("v"))],
        is_global: Some(true),
    })));
    assert_eq!(
        pretty(&execute(&mut client, sorted).await.unwrap()),
        [
            "+---+-----------+",
            "| v | count(id) |",
            "+---+-----------+",
            "| a | 2         |",
            "| b | 2         |",
            "+---+-----------+",
        ]
        .join("\n")
    );
}

#[tokio::test]
async fn runs_correlated_subqueries() {
    use subquery_expression::SubqueryType;
    let mut client = client().await;
    // t1.where(t2.where(col("t1.c1") == col("t2.c1")).exists())
    let t1 = sql("VALUES (0, 1), (1, 2) AS t1(c1, c2)");
    let t2 = with_plan_id(sql("VALUES (0, 2), (0, 3) AS t2(c1, c2)"), 7);
    let correlated = rel(RelType::Filter(Box::new(Filter {
        input: Some(Box::new(t2)),
        condition: Some(call("==", vec![col("t1.c1"), col("t2.c1")])),
    })));
    let correlated = with_plan_id(correlated, 8);
    let exists = expr(ExprType::SubqueryExpression(SubqueryExpression {
        plan_id: 8,
        subquery_type: SubqueryType::Exists as i32,
        ..Default::default()
    }));
    let root = rel(RelType::Filter(Box::new(Filter {
        input: Some(Box::new(t1)),
        condition: Some(exists),
    })));
    let plan = rel(RelType::WithRelations(Box::new(WithRelations {
        root: Some(Box::new(root)),
        references: vec![correlated],
    })));
    assert_eq!(
        pretty(&execute(&mut client, plan).await.unwrap()),
        [
            "+----+----+",
            "| c1 | c2 |",
            "+----+----+",
            "| 0  | 1  |",
            "+----+----+",
        ]
        .join("\n")
    );
}
