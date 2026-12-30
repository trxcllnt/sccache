// Copyright 2016 Mozilla Foundation
// Copyright 2025 Mozilla Foundation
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

//! The server process: starting it, the stats it reports, its logs, and the
//! errors it reports for bad cache storage configs.

use crate::harness::{
    client::{SccacheClient, make_sccache_client},
    init_logger,
};
use anyhow::{Context, Result};
use assert_cmd::prelude::*;
use fs_err as fs;
#[cfg(any(unix, feature = "gcs", feature = "s3"))]
use predicates::prelude::*;
use regex::Regex;
use std::path::Path;
use tempfile::TempDir;
use test_case::test_case;
#[cfg(not(target_os = "macos"))]
use {crate::harness::sccache_command, std::net::TcpListener};
#[cfg(unix)]
use {
    crate::harness::{
        client::with_local_server,
        compilers::{Compiler, find_compilers, find_dtlto_toolchain},
        stats::{AdditionalStats, ExpectedStats},
        write_source,
    },
    sccache::{
        compiler::{CCompilerKind, Language},
        server::ServerStats,
    },
};

#[test]
// test fails intermittently on macos:
// https://github.com/mozilla/sccache/issues/234
#[cfg(not(target_os = "macos"))]
fn test_server_port_in_use() {
    // Bind an arbitrary free port.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let config = tempfile::NamedTempFile::new()
        .map(|p| p.into_temp_path())
        .unwrap();
    let output = sccache_command()
        .arg("--start-server")
        .env("SCCACHE_CONF", &config)
        .env(
            "SCCACHE_SERVER_PORT",
            listener.local_addr().unwrap().port().to_string(),
        )
        .output()
        .unwrap();
    assert!(!output.status.success());
    let s = String::from_utf8_lossy(&output.stderr);
    const MSG: &str = "Server startup failed:";
    assert!(
        s.contains(MSG),
        "Output did not contain '{MSG}':\n========\n{s}\n========"
    );
}

#[test]
fn test_stats_no_server() {
    let config = tempfile::NamedTempFile::new()
        .map(|p| p.into_temp_path())
        .unwrap();
    let client = SccacheClient::new(&config, &config);
    let _ = client.stats();
    assert!(
        !client.stop(),
        "Server shouldn't be running after --show-stats"
    );
}

#[test]
fn test_log_timestamp_format_without_millis() {
    // Test that without SCCACHE_LOG_MILLIS, timestamps have second precision
    let tempdir = TempDir::new().unwrap();

    let mut cmd = SccacheClient::new_no_cfg().cmd();
    cmd.arg("--show-stats")
        .env("SCCACHE_LOG", "debug")
        .env("SCCACHE_DIR", tempdir.path())
        .env_remove("SCCACHE_LOG_MILLIS");

    let output = cmd.output().unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);

    // Pattern for timestamp without milliseconds: [2025-10-09T14:42:35Z DEBUG ...]
    let timestamp_regex = Regex::new(r"\[\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z\s+\w+\s+").unwrap();

    // Check that we have at least one log line with the expected format
    assert!(
        timestamp_regex.is_match(&stderr),
        "Expected timestamp format without milliseconds not found in stderr:\n{stderr}"
    );

    // Ensure NO milliseconds are present (no decimal point after seconds)
    let millis_regex = Regex::new(r"\[\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d+Z").unwrap();
    assert!(
        !millis_regex.is_match(&stderr),
        "Unexpected milliseconds found in timestamp when SCCACHE_LOG_MILLIS not set:\n{stderr}"
    );
}

#[test]
fn test_log_timestamp_format_with_millis() {
    // Test that with SCCACHE_LOG_MILLIS, timestamps have millisecond precision
    let tempdir = TempDir::new().unwrap();

    let mut cmd = SccacheClient::new_no_cfg().cmd();
    cmd.arg("--show-stats")
        .env("SCCACHE_LOG", "debug")
        .env("SCCACHE_LOG_MILLIS", "1")
        .env("SCCACHE_DIR", tempdir.path());

    let output = cmd.output().unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);

    // Pattern for timestamp with milliseconds: [2025-10-09T14:44:56.628Z DEBUG ...]
    let millis_regex =
        Regex::new(r"\[\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z\s+\w+\s+").unwrap();

    // Check that we have at least one log line with millisecond precision
    assert!(
        millis_regex.is_match(&stderr),
        "Expected timestamp format with milliseconds not found in stderr:\n{stderr}"
    );
}

#[test]
fn test_log_millis_flag_with_various_values() {
    // Test that SCCACHE_LOG_MILLIS accepts any value (not just "1")
    let tempdir = TempDir::new().unwrap();

    // Pattern for timestamp with milliseconds
    let millis_regex = Regex::new(r"\[\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z").unwrap();

    for value in &["1", "true", "yes", "anything"] {
        let mut cmd = SccacheClient::new_no_cfg().cmd();
        cmd.arg("--show-stats")
            .env("SCCACHE_LOG", "debug")
            .env("SCCACHE_LOG_MILLIS", value)
            .env("SCCACHE_DIR", tempdir.path());

        let output = cmd.output().unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);

        assert!(
            millis_regex.is_match(&stderr),
            "Expected timestamp with milliseconds for SCCACHE_LOG_MILLIS={value}, but not found in:\n{stderr}"
        );
    }
}

#[test]
#[cfg(unix)]
fn test_run_log_no_perm() -> Result<()> {
    trace!("sccache with log");
    let client = SccacheClient::new_no_cfg();
    let mut cmd = client.cmd();
    cmd.arg("gcc")
        .env("SCCACHE_ERROR_LOG", "/no-perm.log") // Should not work
        .env("SCCACHE_LOG", "debug");

    cmd.assert().failure().stderr(predicate::str::contains(
        "Cannot open/write log file '/no-perm.log'",
    ));
    Ok(())
}

#[test]
fn test_run_log() -> Result<()> {
    trace!("sccache with log");
    let client = SccacheClient::new_no_cfg();

    let tempdir = tempfile::Builder::new()
        .prefix("sccache_test_rust_cargo")
        .tempdir()
        .context("Failed to create tempdir")?;
    let tmppath = tempdir.path().join("perm.log");
    let config = tempfile::NamedTempFile::new_in(tempdir.path()).map(|p| p.into_temp_path())?;
    let mut cmd = client.cmd();
    cmd.arg("--start-server")
        .env("SCCACHE_CONF", &config)
        .env("SCCACHE_ERROR_LOG", &tmppath) // Should not work
        .env("SCCACHE_LOG", "debug");

    cmd.assert().success();
    client.stop();
    assert!(Path::new(&tmppath).is_file());
    Ok(())
}

#[test]
#[cfg(feature = "gcs")]
fn test_gcp_arg_check() -> Result<()> {
    trace!("sccache with log");
    let client = SccacheClient::new_no_cfg();

    let config = tempfile::NamedTempFile::new().map(|p| p.into_temp_path())?;

    let mut cmd = client.cmd();
    cmd.arg("--start-server")
        .env("SCCACHE_CONF", &config)
        .env("SCCACHE_LOG", "sccache=debug")
        .env("SCCACHE_GCS_KEY_PATH", "foo.json");

    cmd.assert().success().stderr(predicate::str::contains(
        "If setting GCS credentials, `bucket` and an auth mechanism need to be set.",
    ));

    client.stop();

    let mut cmd = client.cmd();
    cmd.arg("--start-server")
        .env("SCCACHE_CONF", &config)
        .env("SCCACHE_LOG", "sccache=debug")
        .env("SCCACHE_GCS_OAUTH_URL", "http://127.0.0.1");

    cmd.assert()
        .failure()
        .stderr(predicate::str::contains("`oauth_url` has been deprecated"));

    client.stop();
    let mut cmd = client.cmd();
    cmd.arg("--start-server")
        .env("SCCACHE_CONF", &config)
        .env("SCCACHE_LOG", "sccache=debug")
        .env("SCCACHE_GCS_BUCKET", "b")
        .env("SCCACHE_GCS_CREDENTIALS_URL", "not_valid_url//127.0.0.1")
        .env("SCCACHE_GCS_KEY_PATH", "foo.json");

    // This is just a warning
    cmd.assert()
        .failure()
        .stderr(predicate::str::contains("gcs credential url is invalid"));

    Ok(())
}

#[test]
#[cfg(feature = "s3")]
fn test_s3_invalid_args() -> Result<()> {
    let client = SccacheClient::new_no_cfg();

    let config = tempfile::NamedTempFile::new().map(|p| p.into_temp_path())?;

    let mut cmd = client.cmd();
    cmd.arg("--start-server")
        .env("SCCACHE_CONF", &config)
        .env("SCCACHE_LOG", "sccache=debug")
        .env("SCCACHE_BUCKET", "test")
        .env("SCCACHE_REGION", "us-east-1")
        .env("AWS_ACCESS_KEY_ID", "invalid_ak")
        .env("AWS_SECRET_ACCESS_KEY", "invalid_sk");

    cmd.assert()
        .failure()
        .stderr(predicate::str::contains("cache storage failed to read"));

    Ok(())
}

#[test]
fn test_clap_output_and_exit_codes() {
    let client = SccacheClient::new_no_cfg();

    client
        .cmd()
        .arg("--version")
        .assert()
        .success()
        .stdout(predicate::str::contains(env!("CARGO_PKG_VERSION")))
        .stderr("");

    client
        .cmd()
        .arg("--help")
        .assert()
        .success()
        .stdout(predicate::str::contains("Usage:"));

    client
        .cmd()
        .arg("--no-such-option")
        .assert()
        .code(2)
        .stdout("")
        .stderr(predicate::str::contains("--no-such-option"));
}

#[cfg(unix)]
fn command_with_server_conn_failure() -> Result<(tempfile::TempDir, std::process::Command)> {
    let tempdir = tempfile::tempdir()?;
    let config = tempdir.path().join("config");
    fs::write(&config, "")?;
    let client = SccacheClient::new_no_cfg();

    let mut command = client.cmd();
    command
        .args(["rustc", "--version"])
        .current_dir(tempdir.path())
        .env("SCCACHE_CONF", config)
        .env("SCCACHE_DIR", tempdir.path().join("cache"))
        .env_remove("SCCACHE_IGNORE_SERVER_IO_ERROR")
        // Force a connection to fail with an overlong unix domain socket path.
        .env("SCCACHE_SERVER_UDS", "x".repeat(4096));

    Ok((tempdir, command))
}

#[cfg(unix)]
#[test]
fn test_server_conn_failure_falls_back() -> Result<()> {
    let (_tempdir, mut command) = command_with_server_conn_failure()?;

    command
        .env("SCCACHE_IGNORE_SERVER_IO_ERROR", "1")
        .assert()
        .success()
        .stdout(predicate::str::starts_with("rustc "))
        .stderr(predicate::str::contains("compiling locally instead"));

    Ok(())
}

#[cfg(unix)]
#[test]
fn test_server_conn_failure_errors() -> Result<()> {
    let (_tempdir, mut command) = command_with_server_conn_failure()?;

    command
        .assert()
        .failure()
        .stderr(predicate::str::contains("sccache: error"));

    Ok(())
}

#[test_case(None, "failed to read DTLTO jobs", &[]; "missing_json")]
#[test_case(Some("not json"), "failed to read DTLTO jobs", &[]; "not_json")]
#[test_case(Some(r#"{"common": {"args": []}, "jobs": []}"#), "no compiler in DTLTO jobs", &[]; "no_compiler")]
#[test_case(Some(r#"{"common": {"args": ["cc"]}, "jobs": []}"#), "SCCACHE_DTLTO_JOBS=0", &[("SCCACHE_DTLTO_JOBS", "0")]; "no_threads")]
fn test_dtlto_bad_jobs(
    jobs_json: Option<&str>,
    expected_error: &str,
    env_vars: &[(&str, &str)],
) -> Result<()> {
    init_logger();

    let (tempdir, client) = make_sccache_client();
    let jobs = tempdir.path().join("jobs.json");

    if let Some(json) = jobs_json {
        fs::write(&jobs, json)?;
    }

    let client = client.start();

    client
        .dtlto(&jobs)
        .envs(env_vars.iter().copied())
        .assert()
        .failure()
        .stderr(predicate::str::contains(expected_error));

    Ok(())
}

/// A `cc` that sccache accepts, since it detects and preprocesses through the
/// real one, but that exits with 7 when it compiles `fail.c`.
#[cfg(unix)]
fn failing_cc(cc: &Compiler, dir: &Path) -> Result<std::path::PathBuf> {
    use std::os::unix::fs::PermissionsExt;

    let wrapper = dir.join("bin").join("cc");
    fs::create_dir_all(dir.join("bin"))?;
    fs::write(
        &wrapper,
        format!(
            r#"#!/bin/sh
case " $* " in
    *" -E "*) ;;
    *" -M "*) ;;
    *" -c "*"fail.c"*) exit 7 ;;
esac
exec '{}' "$@"
"#,
            cc.exe.display()
        ),
    )?;

    fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755))?;

    Ok(wrapper)
}

/// A failing job fails the command with its exit code, and no job after it
/// starts.
#[test]
#[cfg(unix)]
fn test_dtlto_failing_job_stops_the_queue() -> Result<()> {
    let Some(cc) = find_compilers().into_iter().next() else {
        eprintln!("No compilers found, skipping test");
        return Ok(());
    };

    with_local_server(cc.name, |client, cc, dir| {
        let wrapper = failing_cc(cc, dir)?;
        let jobs = dir.join("jobs.json");

        fs::write(dir.join("good.c"), "int good;\n")?;
        fs::write(dir.join("fail.c"), "int fail;\n")?;
        let jobs_json = |first: &str| {
            fs::write(
                &jobs,
                serde_json::json!({
                    "common": {"args": [wrapper, "-c"]},
                    "jobs": [
                        {"args": [first, "-o", "first.o"]},
                        {"args": ["good.c", "-o", "second.o"]},
                        {"args": ["good.c", "-o", "third.o"]},
                    ],
                })
                .to_string(),
            )?;

            Ok::<_, anyhow::Error>(jobs.as_path())
        };

        client
            .dtlto(jobs_json("good.c")?)
            .current_dir(dir)
            .env("SCCACHE_DTLTO_JOBS", "1")
            .assert()
            .success();

        assert!(dir.join("second.o").exists(), "second.o should exist");
        assert!(dir.join("third.o").exists(), "third.o should exist");

        fs::remove_file(dir.join("second.o"))?;
        fs::remove_file(dir.join("third.o"))?;

        client
            .dtlto(jobs_json("fail.c")?)
            .current_dir(dir)
            .env("SCCACHE_DTLTO_JOBS", "1")
            .assert()
            .code(7);

        assert!(!dir.join("second.o").exists(), "second.o should not exist");
        assert!(!dir.join("third.o").exists(), "third.o should not exist");

        Ok(())
    })
    .unwrap_or(Ok(()))
}

/// The files a job lists in `inputs` after its module and index (the modules
/// it imports from), and the common inputs, are part of the cache key.
#[test]
#[cfg(unix)]
fn test_dtlto_inputs_are_hashed() -> Result<()> {
    let Some(cc) = find_compilers().into_iter().next() else {
        eprintln!("No compilers found, skipping test");
        return Ok(());
    };

    with_local_server(cc.name, |client, cc, dir| {
        let wrapper = failing_cc(cc, dir)?;
        let jobs = dir.join("jobs.json");

        fs::write(dir.join("good.c"), "int good;\n")?;
        fs::write(dir.join("imported"), "1")?;
        fs::write(dir.join("profile"), "1")?;
        fs::write(
            &jobs,
            serde_json::json!({
                "common": {"args": [wrapper, "-c"], "inputs": ["profile"]},
                "jobs": [{
                    "args": ["good.c", "-o", "good.o"],
                    "inputs": ["good.c", "good.c", "imported"],
                }],
            })
            .to_string(),
        )?;

        let mut stats = ExpectedStats::new(client);

        {
            client.dtlto(&jobs).current_dir(dir).assert().success();
            stats.assert_added(AdditionalStats::miss(cc.kind(), Language::C));

            client.dtlto(&jobs).current_dir(dir).assert().success();
            stats.assert_added(AdditionalStats::hit(cc.kind(), Language::C));
        }

        {
            fs::write(dir.join("imported"), "2")?;

            client.dtlto(&jobs).current_dir(dir).assert().success();
            stats.assert_added(AdditionalStats::miss(cc.kind(), Language::C));
        }

        {
            fs::write(dir.join("profile"), "2")?;

            client.dtlto(&jobs).current_dir(dir).assert().success();
            stats.assert_added(AdditionalStats::miss(cc.kind(), Language::C));

            client.dtlto(&jobs).current_dir(dir).assert().success();
            stats.assert_added(AdditionalStats::hit(cc.kind(), Language::C));
        }

        {
            fs::remove_file(dir.join("imported"))?;

            client
                .dtlto(&jobs)
                .current_dir(dir)
                .assert()
                .failure()
                .stderr(predicate::str::contains("failed to hash the inputs"));
        }

        Ok(())
    })
    .unwrap_or(Ok(()))
}

/// lld's DTLTO hands the ThinLTO backend jobs to `sccache --dtlto`. The job
/// for `b` imports from `a`, so changing only `a` has to miss `b` too, even
/// though `b.o` is the same; and the per-link names lld gives the index files
/// must not get in the way of hits.
#[test]
#[cfg(unix)]
fn test_thinlto_backend_compiles() -> Result<()> {
    init_logger();

    let Some((clang, lld)) = find_dtlto_toolchain() else {
        warn!("No clang with a DTLTO-capable ld.lld found, skipping test");
        return Ok(());
    };

    let (tempdir, client) = make_sccache_client();
    let dir = tempdir.path();

    let client = client.start();

    write_source(dir, "a.c", "int helper(int x) { return x * BODY; }\n");
    write_source(
        dir,
        "b.c",
        "int helper(int);\nint entry(int x) { return helper(x); }\n",
    );
    // DTLTO is ELF and COFF only; -nostdlib -shared needs no target sysroot.
    let target = format!("--target={}-unknown-linux-gnu", std::env::consts::ARCH);

    // Returns the linked library; the first link of each body misses
    // everything, so it is what clang itself builds.
    let link = |body: u32, hits: u64, misses: u64| -> Result<Vec<u8>> {
        for (src, obj) in [("a.c", "a.o"), ("b.c", "b.o")] {
            client
                .command(&clang)
                .args([&target, "-O2", "-flto=thin", "-c", src, "-o", obj])
                .arg(format!("-DBODY={body}"))
                .current_dir(dir)
                .assert()
                .success();
        }

        client.zero_stats();

        let mut stats = ExpectedStats::new(&client);

        client
            .command(&clang)
            .args([&target, "-O2", "-flto=thin", "-nostdlib", "-shared"])
            .arg(format!("--ld-path={}", lld.display()))
            .args(["b.o", "a.o", "-o", "lib.so"])
            .arg(format!("-fthinlto-distributor={}", client.path.display()))
            .arg("-Xthinlto-distributor=--dtlto")
            .current_dir(dir)
            .assert()
            .success();

        if hits > 0 {
            stats.assert_added(
                (0..hits)
                    .map(|_| AdditionalStats::hit(CCompilerKind::Clang, Language::LlvmIr))
                    .fold(AdditionalStats::default(), |a, b| a + b),
            );
        }

        if misses > 0 {
            stats.assert_added(
                (0..misses)
                    .map(|_| AdditionalStats::miss(CCompilerKind::Clang, Language::LlvmIr))
                    .fold(AdditionalStats::default(), |a, b| a + b),
            );
        }

        let stats = client.stats()?;

        assert_eq!(
            ServerStats {
                cache_read_errors: 0,
                cache_write_errors: 0,
                compile_fails: 0,
                non_cacheable_compilations: 0,
                ..stats.clone()
            },
            stats
        );

        Ok(fs::read(dir.join("lib.so"))?)
    };

    let built_3 = link(3, 0, 2)?;
    assert_eq!(built_3, link(3, 2, 0)?);

    let built_5 = link(5, 0, 2)?;
    assert_ne!(built_3, built_5);
    assert_eq!(built_3, link(3, 2, 0)?);

    Ok(())
}
