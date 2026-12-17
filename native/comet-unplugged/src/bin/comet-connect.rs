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
//! A Spark Connect server, so that PySpark and other Spark Connect clients can run queries on
//! `comet-scheduler`, or on DataFusion in this process.

use std::net::SocketAddr;

use ballista_core::config::LogRotationPolicy;
use clap::Parser;
use comet_unplugged::connect::{Backend, SparkConnectServer};
use comet_unplugged::logging;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[derive(Parser)]
#[command(version, about)]
struct Args {
    /// The address to serve Spark Connect on. 15002 is Spark's default port.
    #[arg(long, default_value = "0.0.0.0:15002")]
    bind: SocketAddr,

    /// The scheduler to run queries on, such as `df://localhost:50050`. Without it, queries run
    /// on DataFusion in this process, without Ballista.
    #[arg(long)]
    scheduler: Option<String>,

    #[arg(long, default_value = "info")]
    log_level: String,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    logging::init(
        &args.log_level,
        None,
        "comet_connect",
        LogRotationPolicy::Never,
        false,
    );
    let backend = match args.scheduler {
        Some(url) => Backend::Ballista(url),
        None => Backend::Local,
    };
    log::info!("Spark Connect on {} with {backend:?}", args.bind);
    tonic::transport::Server::builder()
        .add_service(SparkConnectServer::new(backend).into_service())
        .serve_with_shutdown(args.bind, async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}
