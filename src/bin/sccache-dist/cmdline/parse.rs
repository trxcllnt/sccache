// Copyright 2022 <LovecraftianHorror@pm.me>
// Copyright 2016 Mozilla Foundation
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::{env, ffi::OsString, path::PathBuf};

use anyhow::Context;
use sccache::config::{
    LogOutput, dist::scheduler::Config as SchedulerConfig, dist::server::Config as ServerConfig,
};

use crate::cmdline::Command;

fn flag_infer_long(name: &'static str) -> clap::Arg {
    clap::Arg::new(name).long(name)
}

fn get_clap_command() -> clap::Command {
    let syslog = flag_infer_long("syslog")
        .help("Log to the syslog with LEVEL")
        .value_name("LEVEL")
        .value_parser(clap::value_parser!(String));
    let config_with_help_message = |help: &'static str| {
        flag_infer_long("config")
            .help(help)
            .value_name("PATH")
            .value_parser(clap::value_parser!(PathBuf))
    };

    clap::Command::new(env!("CARGO_PKG_NAME"))
        .version(env!("CARGO_PKG_VERSION"))
        .subcommand_required(true)
        .subcommand(
            clap::Command::new("scheduler")
                .about(
                    "Launch as a scheduler, to dispatch distributed builds across multiple servers",
                )
                .args(&[
                    config_with_help_message("Use the scheduler config file at PATH")
                        .required(false),
                    syslog.clone(),
                ]),
        )
        .subcommand(
            clap::Command::new("server")
                .about("Launch as a server, to handle distributed builds assigned by the scheduler")
                .args(&[
                    config_with_help_message("Use the server config file at PATH").required(false),
                    syslog,
                ]),
        )
}

// fn check_init_syslog(name: &str, log_level: LogLevel) {
//     let level = log::LevelFilter::from(log_level);
//     drop(syslog::init(syslog::Facility::LOG_DAEMON, level, Some(name)));
// }

/// Parse commandline `args` into a `Result<Command>` to execute.
pub fn try_parse_from(
    args: impl IntoIterator<Item = impl Into<OsString> + Clone>,
) -> anyhow::Result<Command> {
    let matches = get_clap_command().try_get_matches_from(args)?;

    Ok(match matches.subcommand() {
        Some(("scheduler", matches)) => {
            let config_path = matches.get_one::<PathBuf>("config");
            let mut config = SchedulerConfig::load::<&PathBuf, _>(config_path)
                .with_context(|| "Could not load config")?;

            if matches.contains_id("syslog") {
                let log_level = matches
                    .get_one::<String>("syslog")
                    .expect("`syslog` is required");
                config.log.insert(
                    "syslog".into(),
                    LogOutput::Syslog {
                        filter: log_level.clone(),
                        name: Some("sccache-dist-scheduler".into()),
                    },
                );
            }

            Command::Scheduler(config)
        }
        Some(("server", matches)) => {
            let config_path = matches.get_one::<PathBuf>("config");
            let mut config = ServerConfig::load::<&PathBuf, _>(config_path)
                .with_context(|| "Could not load config")?;

            if matches.contains_id("syslog") {
                let log_level = matches
                    .get_one::<String>("syslog")
                    .expect("`syslog` is required");
                config.log.insert(
                    "syslog".into(),
                    LogOutput::Syslog {
                        filter: log_level.clone(),
                        name: Some("sccache-dist-server".into()),
                    },
                );
            }

            Command::Server(config)
        }
        _ => unreachable!("Subcommand is enforced by clap"),
    })
}
