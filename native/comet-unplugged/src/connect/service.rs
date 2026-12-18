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

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use datafusion::arrow::array::{RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::catalog::view::ViewTable;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::displayable;
use datafusion::prelude::{DataFrame, SessionContext};
use futures::{Stream, StreamExt};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};
use uuid::Uuid;

use super::config::SessionConf;
use super::ddl::parse_ddl;
use super::error::{spark_status, to_status};
use super::plan::Planner;
use super::proto::analyze_plan_request::Analyze;
use super::proto::analyze_plan_response as ar;
use super::proto::command::CommandType;
use super::proto::config_request::operation::OpType as ConfigOp;
use super::proto::execute_plan_request::request_option::RequestOption;
use super::proto::execute_plan_response::{self as er, ResponseType};
use super::proto::plan::OpType;
use super::proto::relation::RelType;
use super::proto::spark_connect_service_server::{SparkConnectService, SparkConnectServiceServer};
use super::proto::*;
use super::show::show_string;
use super::types::{client_schema, spark_schema, to_client_batch, tree_string};
use super::write;
use crate::dialect::plan_sql;

/// The Spark version reported to clients: the one whose Spark Connect protocol this implements.
const SPARK_VERSION: &str = "4.1.1";

/// Where sessions run their queries.
#[derive(Clone, Debug)]
pub enum Backend {
    /// A `comet-scheduler`, such as `df://localhost:50050`.
    Ballista(String),
    /// DataFusion in this process, without Ballista.
    Local,
}

struct Session {
    ctx: SessionContext,
    server_side_session_id: String,
    conf: Mutex<SessionConf>,
}

impl Session {
    fn time_zone(&self) -> String {
        self.conf
            .lock()
            .unwrap()
            .get(&self.ctx, "spark.sql.session.timeZone")
            .unwrap_or_else(|| "UTC".into())
    }
}

pub struct SparkConnectServer {
    backend: Backend,
    sessions: tokio::sync::Mutex<HashMap<(String, String), Arc<Session>>>,
}

impl SparkConnectServer {
    pub fn new(backend: Backend) -> Self {
        Self {
            backend,
            sessions: Default::default(),
        }
    }

    pub fn into_service(self) -> SparkConnectServiceServer<Self> {
        SparkConnectServiceServer::new(self)
            .max_decoding_message_size(256 * 1024 * 1024)
            .max_encoding_message_size(256 * 1024 * 1024)
    }

    async fn session(
        &self,
        session_id: &str,
        user: &Option<UserContext>,
    ) -> Result<Arc<Session>, Status> {
        let user_id = user.as_ref().map(|u| u.user_id.clone()).unwrap_or_default();
        let key = (user_id, session_id.to_string());
        let mut sessions = self.sessions.lock().await;
        if let Some(s) = sessions.get(&key) {
            return Ok(Arc::clone(s));
        }
        let ctx = match &self.backend {
            Backend::Ballista(url) => crate::remote(url).await.map_err(to_status)?,
            Backend::Local => SessionContext::new_with_state(
                crate::spark_session_state(crate::spark_session_config()).map_err(to_status)?,
            ),
        };
        log::info!("new Spark Connect session {session_id}");
        let session = Arc::new(Session {
            ctx,
            server_side_session_id: Uuid::new_v4().to_string(),
            conf: Mutex::new(SessionConf::default()),
        });
        sessions.insert(key, Arc::clone(&session));
        Ok(session)
    }
}

/// Builds the responses of one operation.
#[derive(Clone)]
struct Responder {
    session_id: String,
    server_side_session_id: String,
    operation_id: String,
}

impl Responder {
    fn response(&self, response_type: ResponseType) -> ExecutePlanResponse {
        ExecutePlanResponse {
            session_id: self.session_id.clone(),
            server_side_session_id: self.server_side_session_id.clone(),
            operation_id: self.operation_id.clone(),
            response_id: Uuid::new_v4().to_string(),
            response_type: Some(response_type),
            ..Default::default()
        }
    }

    fn schema(&self, schema: &Schema) -> Result<ExecutePlanResponse> {
        Ok(ExecutePlanResponse {
            session_id: self.session_id.clone(),
            server_side_session_id: self.server_side_session_id.clone(),
            operation_id: self.operation_id.clone(),
            response_id: Uuid::new_v4().to_string(),
            schema: Some(spark_schema(schema)?),
            ..Default::default()
        })
    }

    fn batch(&self, batch: &RecordBatch, start_offset: i64) -> Result<ExecutePlanResponse> {
        Ok(self.response(ResponseType::ArrowBatch(er::ArrowBatch {
            row_count: batch.num_rows() as i64,
            data: ipc(&batch.schema(), std::slice::from_ref(batch))?,
            start_offset: Some(start_offset),
            ..Default::default()
        })))
    }
}

fn ipc(schema: &SchemaRef, batches: &[RecordBatch]) -> Result<Vec<u8>> {
    let mut writer = StreamWriter::try_new(Vec::new(), schema)?;
    for b in batches {
        writer.write(b)?;
    }
    writer.finish()?;
    Ok(writer.into_inner()?)
}

type ResponseStream = Pin<Box<dyn Stream<Item = Result<ExecutePlanResponse, Status>> + Send>>;

/// What an operation sends: responses it has already computed, then the batches of `stream`.
struct Output {
    responses: Vec<ExecutePlanResponse>,
    stream: Option<(datafusion::execution::SendableRecordBatchStream, SchemaRef)>,
}

impl SparkConnectServer {
    async fn execute(
        &self,
        session: &Session,
        responder: &Responder,
        plan: Plan,
    ) -> Result<Output> {
        match plan.op_type {
            Some(OpType::Root(rel)) => self.execute_relation(session, responder, rel).await,
            Some(OpType::Command(cmd)) => self.execute_command(session, responder, cmd).await,
            Some(OpType::CompressedOperation(_)) => Err(DataFusionError::NotImplemented(
                "Spark Connect: compressed plans are not supported".into(),
            )),
            None => Err(DataFusionError::Plan("plan without an operation".into())),
        }
    }

    async fn execute_relation(
        &self,
        session: &Session,
        responder: &Responder,
        rel: Relation,
    ) -> Result<Output> {
        let time_zone = session.time_zone();
        if let Some(RelType::ShowString(show)) = &rel.rel_type {
            let input = show
                .input
                .as_ref()
                .ok_or_else(|| DataFusionError::Plan("show without input".into()))?;
            let plan = Planner::new(&session.ctx).relation(input).await?;
            let num_rows = show.num_rows.max(0) as usize;
            let df = DataFrame::new(session.ctx.state(), plan).limit(0, Some(num_rows + 1))?;
            let names: Vec<String> = df
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect();
            let batches = df.collect().await?;
            let text = show_string(
                &batches,
                &names,
                num_rows,
                show.truncate.max(0) as usize,
                show.vertical,
            )?;
            let schema = Arc::new(Schema::new(vec![Field::new(
                "show_string",
                DataType::Utf8,
                false,
            )]));
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(StringArray::from(vec![text]))],
            )?;
            return Ok(Output {
                responses: vec![responder.schema(&schema)?, responder.batch(&batch, 0)?],
                stream: None,
            });
        }
        let plan = Planner::new(&session.ctx).relation(&rel).await?;
        let df = DataFrame::new(session.ctx.state(), plan);
        let schema = client_schema(df.schema().as_arrow(), &time_zone);
        let stream = df.execute_stream().await?;
        Ok(Output {
            responses: vec![responder.schema(&schema)?],
            stream: Some((stream, schema)),
        })
    }

    async fn execute_command(
        &self,
        session: &Session,
        responder: &Responder,
        cmd: Command,
    ) -> Result<Output> {
        let ctx = &session.ctx;
        match cmd.command_type {
            Some(CommandType::SqlCommand(sql)) => {
                #[allow(deprecated)]
                let text = match sql.input.as_ref().and_then(|r| r.rel_type.as_ref()) {
                    Some(RelType::Sql(s)) => s.query.clone(),
                    _ => sql.sql.clone(),
                };
                let plan = plan_sql(&ctx.state(), &text).await?;
                let relation = if is_command(&plan) {
                    // Spark runs commands eagerly, and returns their result as a local relation.
                    let df = ctx.execute_logical_plan(plan).await?;
                    let schema = client_schema(df.schema().as_arrow(), &session.time_zone());
                    let batches = df
                        .collect()
                        .await?
                        .iter()
                        .map(|b| to_client_batch(b, &schema))
                        .collect::<Result<Vec<_>>>()?;
                    Relation {
                        common: None,
                        rel_type: Some(RelType::LocalRelation(LocalRelation {
                            data: Some(ipc(&schema, &batches)?),
                            schema: None,
                        })),
                    }
                } else {
                    Relation {
                        common: None,
                        rel_type: Some(RelType::Sql(Sql {
                            query: text,
                            ..Default::default()
                        })),
                    }
                };
                Ok(Output {
                    responses: vec![responder.response(ResponseType::SqlCommandResult(
                        er::SqlCommandResult {
                            relation: Some(relation),
                        },
                    ))],
                    stream: None,
                })
            }
            Some(CommandType::CreateDataframeView(view)) => {
                if view.is_global {
                    return Err(DataFusionError::NotImplemented(
                        "Spark Connect: global temporary views are not supported".into(),
                    ));
                }
                let input = view
                    .input
                    .as_ref()
                    .ok_or_else(|| DataFusionError::Plan("view without input".into()))?;
                let plan = Planner::new(ctx).relation(input).await?;
                if ctx.table_exist(view.name.as_str())? {
                    if !view.replace {
                        return Err(DataFusionError::Plan(format!(
                            "[TEMP_TABLE_OR_VIEW_ALREADY_EXISTS] Cannot create the temporary view \
                             `{}` because it already exists.",
                            view.name
                        )));
                    }
                    ctx.deregister_table(view.name.as_str())?;
                }
                ctx.register_table(view.name.as_str(), Arc::new(ViewTable::new(plan, None)))?;
                Ok(Output {
                    responses: vec![],
                    stream: None,
                })
            }
            Some(CommandType::WriteOperation(w)) => {
                let warehouse = write::warehouse_dir(
                    session
                        .conf
                        .lock()
                        .unwrap()
                        .get(ctx, "spark.sql.warehouse.dir"),
                );
                let written = Planner::new(ctx).write(&w, &warehouse).await;
                write::clear_file_caches(ctx);
                written?;
                Ok(Output {
                    responses: vec![],
                    stream: None,
                })
            }
            Some(CommandType::WriteOperationV2(w)) => {
                let warehouse = write::warehouse_dir(
                    session
                        .conf
                        .lock()
                        .unwrap()
                        .get(ctx, "spark.sql.warehouse.dir"),
                );
                let written = Planner::new(ctx).write_v2(&w, &warehouse).await;
                write::clear_file_caches(ctx);
                written?;
                Ok(Output {
                    responses: vec![],
                    stream: None,
                })
            }
            Some(other) => Err(DataFusionError::NotImplemented(format!(
                "Spark Connect: command {} is not supported",
                format!("{other:?}").split('(').next().unwrap_or("")
            ))),
            None => Err(DataFusionError::Plan("command without a type".into())),
        }
    }

    async fn analyze(&self, session: &Session, analyze: Analyze) -> Result<ar::Result> {
        let ctx = &session.ctx;
        let root = |plan: Option<Plan>| -> Result<Relation> {
            match plan.and_then(|p| p.op_type) {
                Some(OpType::Root(rel)) => Ok(rel),
                _ => Err(DataFusionError::NotImplemented(
                    "Spark Connect: analyzing a command".into(),
                )),
            }
        };
        let time_zone = session.time_zone();
        Ok(match analyze {
            Analyze::Schema(s) => {
                let plan = Planner::new(ctx).relation(&root(s.plan)?).await?;
                let schema = client_schema(plan.schema().as_arrow(), &time_zone);
                ar::Result::Schema(ar::Schema {
                    schema: Some(spark_schema(&schema)?),
                })
            }
            Analyze::TreeString(t) => {
                let plan = Planner::new(ctx).relation(&root(t.plan)?).await?;
                let schema = client_schema(plan.schema().as_arrow(), &time_zone);
                ar::Result::TreeString(ar::TreeString {
                    tree_string: tree_string(&schema, t.level),
                })
            }
            Analyze::Explain(e) => {
                let plan = Planner::new(ctx).relation(&root(e.plan)?).await?;
                let df = DataFrame::new(ctx.state(), plan);
                let logical = df.logical_plan().display_indent().to_string();
                let optimized = df.clone().into_optimized_plan()?;
                let physical = ctx.state().create_physical_plan(&optimized).await?;
                let explain_string = format!(
                    "== Parsed Logical Plan ==\n{logical}\n\n== Optimized Logical Plan ==\n{}\n\n\
                     == Physical Plan ==\n{}",
                    optimized.display_indent(),
                    displayable(physical.as_ref()).indent(true)
                );
                ar::Result::Explain(ar::Explain { explain_string })
            }
            Analyze::IsLocal(_) => ar::Result::IsLocal(ar::IsLocal { is_local: false }),
            Analyze::IsStreaming(_) => ar::Result::IsStreaming(ar::IsStreaming {
                is_streaming: false,
            }),
            Analyze::InputFiles(_) => ar::Result::InputFiles(ar::InputFiles { files: vec![] }),
            Analyze::SparkVersion(_) => ar::Result::SparkVersion(ar::SparkVersion {
                version: SPARK_VERSION.into(),
            }),
            Analyze::SameSemantics(s) => ar::Result::SameSemantics(ar::SameSemantics {
                result: s.target_plan == s.other_plan,
            }),
            Analyze::SemanticHash(_) => ar::Result::SemanticHash(ar::SemanticHash { result: 0 }),
            Analyze::DdlParse(d) => ar::Result::DdlParse(ar::DdlParse {
                parsed: Some(parse_ddl(&d.ddl_string)?),
            }),
            Analyze::Persist(_) => ar::Result::Persist(ar::Persist {}),
            Analyze::Unpersist(_) => ar::Result::Unpersist(ar::Unpersist {}),
            other => {
                return Err(DataFusionError::NotImplemented(format!(
                    "Spark Connect: analyze {}",
                    format!("{other:?}").split('(').next().unwrap_or("")
                )))
            }
        })
    }
}

/// Whether Spark would run `plan` eagerly when `spark.sql` is called.
fn is_command(plan: &LogicalPlan) -> bool {
    matches!(
        plan,
        LogicalPlan::Ddl(_)
            | LogicalPlan::Statement(_)
            | LogicalPlan::Dml(_)
            | LogicalPlan::Copy(_)
    )
}

fn unsupported(what: &str) -> Status {
    spark_status(
        &["java.lang.UnsupportedOperationException"],
        None,
        format!("Spark Connect: {what} is not supported by this server"),
    )
}

#[tonic::async_trait]
impl SparkConnectService for SparkConnectServer {
    type ExecutePlanStream = ResponseStream;
    type ReattachExecuteStream = ResponseStream;

    async fn execute_plan(
        &self,
        request: Request<ExecutePlanRequest>,
    ) -> Result<Response<Self::ExecutePlanStream>, Status> {
        let req = request.into_inner();
        let session = self.session(&req.session_id, &req.user_context).await?;
        let reattachable = req.request_options.iter().any(|o| {
            matches!(&o.request_option, Some(RequestOption::ReattachOptions(r)) if r.reattachable)
        });
        let responder = Responder {
            session_id: req.session_id.clone(),
            server_side_session_id: session.server_side_session_id.clone(),
            operation_id: req
                .operation_id
                .clone()
                .unwrap_or_else(|| Uuid::new_v4().to_string()),
        };
        let plan = req
            .plan
            .ok_or_else(|| Status::invalid_argument("missing plan"))?;
        let output = self
            .execute(&session, &responder, plan)
            .await
            .map_err(to_status)?;

        let (tx, rx) = mpsc::channel(4);
        tokio::spawn(async move {
            for r in output.responses {
                if tx.send(Ok(r)).await.is_err() {
                    return;
                }
            }
            if let Some((mut stream, schema)) = output.stream {
                let mut offset = 0i64;
                let mut sent = false;
                while let Some(batch) = stream.next().await {
                    let response = batch
                        .and_then(|b| to_client_batch(&b, &schema))
                        .and_then(|b| {
                            let r = responder.batch(&b, offset);
                            offset += b.num_rows() as i64;
                            r
                        });
                    sent = true;
                    let failed = response.is_err();
                    if tx.send(response.map_err(to_status)).await.is_err() || failed {
                        return;
                    }
                }
                // The client takes the Arrow schema of the result from its first batch.
                if !sent {
                    let empty = RecordBatch::new_empty(Arc::clone(&schema));
                    let response = responder.batch(&empty, 0).map_err(to_status);
                    if tx.send(response).await.is_err() {
                        return;
                    }
                }
            }
            if reattachable {
                let _ = tx
                    .send(Ok(responder.response(ResponseType::ResultComplete(
                        er::ResultComplete {},
                    ))))
                    .await;
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn analyze_plan(
        &self,
        request: Request<AnalyzePlanRequest>,
    ) -> Result<Response<AnalyzePlanResponse>, Status> {
        let req = request.into_inner();
        let session = self.session(&req.session_id, &req.user_context).await?;
        let analyze = req
            .analyze
            .ok_or_else(|| Status::invalid_argument("missing analysis"))?;
        let result = self.analyze(&session, analyze).await.map_err(to_status)?;
        Ok(Response::new(AnalyzePlanResponse {
            session_id: req.session_id,
            server_side_session_id: session.server_side_session_id.clone(),
            result: Some(result),
        }))
    }

    async fn config(
        &self,
        request: Request<ConfigRequest>,
    ) -> Result<Response<ConfigResponse>, Status> {
        let req = request.into_inner();
        let session = self.session(&req.session_id, &req.user_context).await?;
        let ctx = &session.ctx;
        let mut conf = session.conf.lock().unwrap();
        let kv = |key: String, value: Option<String>| KeyValue { key, value };
        let op = req
            .operation
            .and_then(|o| o.op_type)
            .ok_or_else(|| Status::invalid_argument("missing config operation"))?;
        let pairs = match op {
            ConfigOp::Set(set) => {
                for p in set.pairs {
                    conf.set(ctx, &p.key, p.value.as_deref().unwrap_or(""))
                        .map_err(|e| spark_status(&["org.apache.spark.SparkException"], None, e))?;
                }
                vec![]
            }
            ConfigOp::Get(get) => get
                .keys
                .into_iter()
                .map(|k| match conf.get(ctx, &k) {
                    Some(v) => Ok(kv(k, Some(v))),
                    None => Err(spark_status(
                        &[
                            "org.apache.spark.SparkNoSuchElementException",
                            "java.util.NoSuchElementException",
                        ],
                        Some("SQL_CONF_NOT_FOUND"),
                        format!("[SQL_CONF_NOT_FOUND] The SQL config \"{k}\" cannot be found."),
                    )),
                })
                .collect::<Result<Vec<_>, Status>>()?,
            ConfigOp::GetWithDefault(g) => g
                .pairs
                .into_iter()
                .map(|p| {
                    let v = conf.get(ctx, &p.key).or(p.value);
                    kv(p.key, v)
                })
                .collect(),
            ConfigOp::GetOption(g) => g
                .keys
                .into_iter()
                .map(|k| {
                    let v = conf.get(ctx, &k);
                    kv(k, v)
                })
                .collect(),
            ConfigOp::GetAll(g) => conf
                .all(ctx, g.prefix.as_deref())
                .into_iter()
                .map(|(k, v)| kv(k, Some(v)))
                .collect(),
            ConfigOp::Unset(u) => {
                for k in u.keys {
                    conf.unset(ctx, &k);
                }
                vec![]
            }
            ConfigOp::IsModifiable(m) => m
                .keys
                .into_iter()
                .map(|k| kv(k, Some("true".into())))
                .collect(),
        };
        Ok(Response::new(ConfigResponse {
            session_id: req.session_id,
            server_side_session_id: session.server_side_session_id.clone(),
            pairs,
            warnings: vec![],
        }))
    }

    async fn add_artifacts(
        &self,
        _request: Request<Streaming<AddArtifactsRequest>>,
    ) -> Result<Response<AddArtifactsResponse>, Status> {
        Err(unsupported("adding artifacts"))
    }

    async fn artifact_status(
        &self,
        request: Request<ArtifactStatusesRequest>,
    ) -> Result<Response<ArtifactStatusesResponse>, Status> {
        let req = request.into_inner();
        let session = self.session(&req.session_id, &req.user_context).await?;
        Ok(Response::new(ArtifactStatusesResponse {
            session_id: req.session_id,
            server_side_session_id: session.server_side_session_id.clone(),
            statuses: req
                .names
                .into_iter()
                .map(|n| {
                    (
                        n,
                        artifact_statuses_response::ArtifactStatus { exists: false },
                    )
                })
                .collect(),
        }))
    }

    async fn interrupt(
        &self,
        request: Request<InterruptRequest>,
    ) -> Result<Response<InterruptResponse>, Status> {
        let req = request.into_inner();
        let session = self.session(&req.session_id, &req.user_context).await?;
        Ok(Response::new(InterruptResponse {
            session_id: req.session_id,
            server_side_session_id: session.server_side_session_id.clone(),
            interrupted_ids: vec![],
        }))
    }

    async fn reattach_execute(
        &self,
        _request: Request<ReattachExecuteRequest>,
    ) -> Result<Response<Self::ReattachExecuteStream>, Status> {
        // Every operation ends with `ResultComplete`, so a client only reattaches when the
        // stream broke, and results are not kept to resend.
        Err(spark_status(
            &["org.apache.spark.SparkSQLException"],
            Some("INVALID_HANDLE.OPERATION_NOT_FOUND"),
            "[INVALID_HANDLE.OPERATION_NOT_FOUND] The operation is not found.".into(),
        ))
    }

    async fn release_execute(
        &self,
        request: Request<ReleaseExecuteRequest>,
    ) -> Result<Response<ReleaseExecuteResponse>, Status> {
        let req = request.into_inner();
        let session = self.session(&req.session_id, &req.user_context).await?;
        Ok(Response::new(ReleaseExecuteResponse {
            session_id: req.session_id,
            server_side_session_id: session.server_side_session_id.clone(),
            operation_id: Some(req.operation_id),
        }))
    }

    async fn release_session(
        &self,
        request: Request<ReleaseSessionRequest>,
    ) -> Result<Response<ReleaseSessionResponse>, Status> {
        let req = request.into_inner();
        let user_id = req
            .user_context
            .as_ref()
            .map(|u| u.user_id.clone())
            .unwrap_or_default();
        let removed = self
            .sessions
            .lock()
            .await
            .remove(&(user_id, req.session_id.clone()));
        Ok(Response::new(ReleaseSessionResponse {
            session_id: req.session_id,
            server_side_session_id: removed
                .map(|s| s.server_side_session_id.clone())
                .unwrap_or_default(),
        }))
    }

    async fn fetch_error_details(
        &self,
        request: Request<FetchErrorDetailsRequest>,
    ) -> Result<Response<FetchErrorDetailsResponse>, Status> {
        let req = request.into_inner();
        let session = self.session(&req.session_id, &req.user_context).await?;
        Ok(Response::new(FetchErrorDetailsResponse {
            session_id: req.session_id,
            server_side_session_id: session.server_side_session_id.clone(),
            root_error_idx: None,
            errors: vec![],
        }))
    }

    async fn clone_session(
        &self,
        _request: Request<CloneSessionRequest>,
    ) -> Result<Response<CloneSessionResponse>, Status> {
        Err(unsupported("cloning a session"))
    }
}
