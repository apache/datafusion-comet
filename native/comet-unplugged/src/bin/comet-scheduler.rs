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
//! Ballista's scheduler, planning with the Spark SQL session of this crate. It takes the same
//! command-line options as Ballista's `ballista-scheduler`.

use std::net::SocketAddr;
use std::sync::Arc;

use ballista_core::error::BallistaError;
use ballista_core::utils::shutdown_signal;
use ballista_scheduler::cluster::BallistaCluster;
use ballista_scheduler::config::{Config, SchedulerConfig};
use ballista_scheduler::scheduler_process::start_server_with_shutdown;
use clap::Parser;
use comet_unplugged::{logging, spark_session_config, spark_session_state};

fn main() -> ballista_core::error::Result<()> {
    // Ballista's scheduler binary uses the same stack size, for deep plans.
    tokio::runtime::Builder::new_multi_thread()
        .enable_io()
        .enable_time()
        .thread_stack_size(32 * 1024 * 1024)
        .build()?
        .block_on(run())
}

async fn run() -> ballista_core::error::Result<()> {
    let opt = Config::parse();
    logging::init(
        &opt.log_level_setting,
        opt.log_dir.as_deref(),
        &format!(
            "comet_scheduler_{}_{}_{}",
            opt.namespace, opt.external_host, opt.bind_port
        ),
        opt.log_rotation_policy,
        opt.print_thread_info,
    );
    let addr: SocketAddr = format!("{}:{}", opt.bind_host, opt.bind_port)
        .parse()
        .map_err(|e: std::net::AddrParseError| BallistaError::Configuration(e.to_string()))?;

    let config: SchedulerConfig = opt.try_into()?;
    let config = config
        .with_override_config_producer(Arc::new(spark_session_config))
        .with_override_session_builder(Arc::new(spark_session_state));
    let cluster = BallistaCluster::new_from_config(&config).await?;
    start_server_with_shutdown(cluster, addr, Arc::new(config), shutdown_signal).await
}
