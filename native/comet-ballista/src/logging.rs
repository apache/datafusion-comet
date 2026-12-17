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
//! Logging for the binaries, set up as Ballista's own scheduler and executor binaries do it.

use std::io;

use ballista_core::config::LogRotationPolicy;
use tracing_subscriber::EnvFilter;

/// Logs to stdout, or to files in `log_dir` named after `file_prefix`. `RUST_LOG` takes
/// precedence over `level`.
pub fn init(
    level: &str,
    log_dir: Option<&str>,
    file_prefix: &str,
    rotation: LogRotationPolicy,
    print_thread_info: bool,
) {
    let filter = EnvFilter::new(std::env::var(EnvFilter::DEFAULT_ENV).unwrap_or(level.to_string()));
    let builder = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_thread_names(print_thread_info)
        .with_thread_ids(print_thread_info)
        .with_writer(io::stdout)
        .with_env_filter(filter);
    match log_dir {
        Some(dir) => {
            let file = match rotation {
                LogRotationPolicy::Minutely => {
                    tracing_appender::rolling::minutely(dir, file_prefix)
                }
                LogRotationPolicy::Hourly => tracing_appender::rolling::hourly(dir, file_prefix),
                LogRotationPolicy::Daily => tracing_appender::rolling::daily(dir, file_prefix),
                LogRotationPolicy::Never => tracing_appender::rolling::never(dir, file_prefix),
            };
            builder.with_writer(file).init();
        }
        None => builder.init(),
    }
}
