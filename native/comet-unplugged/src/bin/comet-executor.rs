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
//! Ballista's executor, running stages with the Spark functions of datafusion-spark. It takes the
//! same command-line options as Ballista's `ballista-executor`.

use std::net::SocketAddr;
use std::sync::Arc;

use ballista_core::error::BallistaError;
use ballista_core::object_store::runtime_env_with_s3_support;
use ballista_core::RuntimeProducer;
use ballista_executor::config::Config;
use ballista_executor::executor_process::{
    raise_open_file_limit, start_executor_process, with_spill_dir, ExecutorProcessConfig,
};
use ballista_executor::health::spawn_health_server;
use clap::Parser;
use comet_unplugged::{logging, spark_function_registry, spark_session_config};

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[tokio::main]
async fn main() -> ballista_core::error::Result<()> {
    let opt = Config::parse();
    let health_addr: SocketAddr = format!("{}:{}", opt.bind_host, opt.bind_health_port)
        .parse()
        .map_err(|e| BallistaError::General(format!("invalid --bind-health-port address: {e}")))?;

    let mut config: ExecutorProcessConfig = opt.try_into()?;
    config.override_config_producer = Some(Arc::new(spark_session_config));
    config.override_function_registry = Some(Arc::new(spark_function_registry()?));
    let s3_runtime: RuntimeProducer = Arc::new(runtime_env_with_s3_support);
    config.override_runtime_producer = Some(match config.work_dir.clone() {
        Some(work_dir) => with_spill_dir(s3_runtime, work_dir),
        None => s3_runtime,
    });
    logging::init(
        &config.special_mod_log_level,
        config.log_dir.as_deref(),
        &config.log_file_name_prefix(),
        config.log_rotation_policy,
        config.print_thread_info,
    );
    raise_open_file_limit();

    let (health_shutdown_tx, health_shutdown_rx) = tokio::sync::oneshot::channel();
    let health = spawn_health_server(health_addr, config.health.clone(), health_shutdown_rx);
    let result = start_executor_process(Arc::new(config)).await;
    let _ = health_shutdown_tx.send(());
    if let Err(e) = health.await {
        log::warn!("health server task join error: {e}");
    }
    result
}
