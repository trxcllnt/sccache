#![cfg(all(sccache_dist_server, target_os = "linux"))]

use crate::harness::{
    dist::{DistSystem, SCHEDULER_PORT, sccache_dist_path},
    sccache_debug_filters,
};
use base64::Engine;
use nix::{
    sys::signal::{Signal, kill},
    unistd::Pid,
};
use reqwest::StatusCode;
use sccache::{
    config::dist::scheduler::{self, Config as SchedulerConfig},
    dist::{
        SchedulerStatus, Toolchain,
        v3::{NewJobRequest, NewJobResponse},
    },
    errors::*,
    util::BASE64_URL_SAFE_ENGINE,
};
use serde_json::json;
use serial_test::serial;
use std::{
    env,
    ffi::OsString,
    fs, io,
    net::{SocketAddr, TcpListener},
    os::unix::process::CommandExt,
    path::Path,
    process::{Command, ExitStatus},
    sync::{Arc, atomic::Ordering},
    time::{Duration, Instant},
};
use test_case::test_case;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener as AsyncTcpListener,
    sync::Notify,
    time::{sleep, timeout},
};
use tokio_util::task::AbortOnDropHandle;

const TEST_TIMEOUT: Duration = Duration::from_secs(20);
const POLL_INTERVAL: Duration = Duration::from_millis(10);

// Example token/jwks reply from https://github.com/Keats/jsonwebtoken/blob/086698c51620fb4fe113e3e1c0e7825b52108b25/examples/auth0.rs#L7-L10
const TOKEN: &str = "eyJhbGciOiJSUzI1NiIsInR5cCI6IkpXVCIsImtpZCI6IjFaNTdkX2k3VEU2S1RZNTdwS3pEeSJ9.eyJpc3MiOiJodHRwczovL2Rldi1kdXp5YXlrNC5ldS5hdXRoMC5jb20vIiwic3ViIjoiNDNxbW44c281R3VFU0U1N0Fkb3BhN09jYTZXeVNidmRAY2xpZW50cyIsImF1ZCI6Imh0dHBzOi8vZGV2LWR1enlheWs0LmV1LmF1dGgwLmNvbS9hcGkvdjIvIiwiaWF0IjoxNjIzNTg1MzAxLCJleHAiOjE2MjM2NzE3MDEsImF6cCI6IjQzcW1uOHNvNUd1RVNFNTdBZG9wYTdPY2E2V3lTYnZkIiwic2NvcGUiOiJyZWFkOnVzZXJzIiwiZ3R5IjoiY2xpZW50LWNyZWRlbnRpYWxzIn0.0MpewU1GgvRqn4F8fK_-Eu70cUgWA5JJrdbJhkCPCxXP-8WwfI-qx1ZQg2a7nbjXICYAEl-Z6z4opgy-H5fn35wGP0wywDqZpqL35IPqx6d0wRvpPMjJM75zVXuIjk7cEhDr2kaf1LOY9auWUwGzPiDB_wM-R0uvUMeRPMfrHaVN73xhAuQWVjCRBHvNscYS5-i6qBQKDMsql87dwR72DgHzMlaC8NnaGREBC-xiSamesqhKPVyGzSkFSaF3ZKpGrSDapqmHkNW9RDBE3GQ9OHM33vzUdVKOjU1g9Leb9PDt0o1U4p3NQoGJPShQ6zgWSUEaqvUZTfkbpD_DoYDRxA";
const JWKS: &str = r#"
{"keys":[{"alg":"RS256","kty":"RSA","use":"sig","n":"2V31IZF-EY2GxXQPI5OaEE--sezizPamNZDW9AjBE2cCErfufM312nT2jUsCnfjsXnh6Z_b-ncOMr97zIZkq1ofU7avemv8nX7NpKmoPBpVrMPprOax2-e3wt-bSfFLIHyghjFLKpkT0LOL_Fimi7xY-J86R06WHojLo3yGzAgQCswZmD4CFf6NcBWDcb6l6kx5vk_AdzHIkVEZH4aikUL_fn3zq5qbE25oOg6pT7F7Pp4zdHOAEKnIRS8tvP8tvvVRkUCrjBxz_Kx6Ne1YOD-fkIMRk_MgIWeKZZzZOYx4VrC0vqYiM-PcKWbNdt1kNoTHOeL06XZeSE6WPZ3VB1Q","e":"AQAB","kid":"1Z57d_i7TE6KTY57pKzDy","x5t":"1gA-aTE9VglLXZnrqvzwWhHsFdk","x5c":["MIIDDTCCAfWgAwIBAgIJHwhLfcIbNvmkMA0GCSqGSIb3DQEBCwUAMCQxIjAgBgNVBAMTGWRldi1kdXp5YXlrNC5ldS5hdXRoMC5jb20wHhcNMjEwNjEzMDcxMTQ1WhcNMzUwMjIwMDcxMTQ1WjAkMSIwIAYDVQQDExlkZXYtZHV6eWF5azQuZXUuYXV0aDAuY29tMIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEA2V31IZF+EY2GxXQPI5OaEE++sezizPamNZDW9AjBE2cCErfufM312nT2jUsCnfjsXnh6Z/b+ncOMr97zIZkq1ofU7avemv8nX7NpKmoPBpVrMPprOax2+e3wt+bSfFLIHyghjFLKpkT0LOL/Fimi7xY+J86R06WHojLo3yGzAgQCswZmD4CFf6NcBWDcb6l6kx5vk/AdzHIkVEZH4aikUL/fn3zq5qbE25oOg6pT7F7Pp4zdHOAEKnIRS8tvP8tvvVRkUCrjBxz/Kx6Ne1YOD+fkIMRk/MgIWeKZZzZOYx4VrC0vqYiM+PcKWbNdt1kNoTHOeL06XZeSE6WPZ3VB1QIDAQABo0IwQDAPBgNVHRMBAf8EBTADAQH/MB0GA1UdDgQWBBRPX3shmtgajnR4ly5t9VYB66ufGDAOBgNVHQ8BAf8EBAMCAoQwDQYJKoZIhvcNAQELBQADggEBAHtKpX70WU4uXOMjbFKj0e9HMXyCrdcX6TuYiMFqqlOGWM4yghSM8Bd0HkKcirm4DUoC+1dDMzXMZ+tbntavPt1xG0eRFjeocP+kIYTMQEG2LDM5HQ+Z7bdcwlxnuYOZQfpgKAfYbQ8Cxu38sB6q82I+5NJ0w0VXuG7nUZ1RD+rkXaeMYHNoibAtKBoTWrCaFWGV0E55OM+H0ckcHKUUnNXJOyZ+zEOzPFY5iuYIUmn1LfR1P0SLgIMfiooNC5ZuR/wLdbtyKtor2vzz7niEiewz+aPvfuPnWe/vMtQrfS37/yEhCozFnbIps/+S2Ay78mNBDuOAA9fg5yrnOmjABCU="]},{"alg":"RS256","kty":"RSA","use":"sig","n":"0KDpAuJZyDwPg9CfKi0R3QwDROyH0rvd39lmAoqQNqtYPghDToxFMDLpul0QHttbofHPJMKrPfeEFEOvw7KJgelCHZmckVKaz0e4tfu_2Uvw2kFljCmJGfspUU3mXxLyEea9Ef9JqUru6L8f_0_JIDMT3dceqU5ZqbG8u6-HRgRQ5Jqc_fF29Xyw3gxNP_Q46nsp_0yE68UZE1iPy1om0mpu8mpsY1-Nbvm51C8i4_tFQHdUXbhF4cjAoR0gZFNkzr7FCrL4On0hKeLcvxIHD17SxaBsTuCBGd35g7TmXsA4hSimD9taRHA-SkXh558JG5dr-YV9x80qjeSAvTyjcQ","e":"AQAB","kid":"v2HFn4VqJB-U4vtQRJ3Ql","x5t":"AhUBZjtsFdx7C1PFtWAJ756bo5k","x5c":["MIIDDTCCAfWgAwIBAgIJSSFLkuG8uAM8MA0GCSqGSIb3DQEBCwUAMCQxIjAgBgNVBAMTGWRldi1kdXp5YXlrNC5ldS5hdXRoMC5jb20wHhcNMjEwNjEzMDcxMTQ2WhcNMzUwMjIwMDcxMTQ2WjAkMSIwIAYDVQQDExlkZXYtZHV6eWF5azQuZXUuYXV0aDAuY29tMIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEA0KDpAuJZyDwPg9CfKi0R3QwDROyH0rvd39lmAoqQNqtYPghDToxFMDLpul0QHttbofHPJMKrPfeEFEOvw7KJgelCHZmckVKaz0e4tfu/2Uvw2kFljCmJGfspUU3mXxLyEea9Ef9JqUru6L8f/0/JIDMT3dceqU5ZqbG8u6+HRgRQ5Jqc/fF29Xyw3gxNP/Q46nsp/0yE68UZE1iPy1om0mpu8mpsY1+Nbvm51C8i4/tFQHdUXbhF4cjAoR0gZFNkzr7FCrL4On0hKeLcvxIHD17SxaBsTuCBGd35g7TmXsA4hSimD9taRHA+SkXh558JG5dr+YV9x80qjeSAvTyjcQIDAQABo0IwQDAPBgNVHRMBAf8EBTADAQH/MB0GA1UdDgQWBBSEkRwvkyYzzzY/jPd1n7/1VRQNdzAOBgNVHQ8BAf8EBAMCAoQwDQYJKoZIhvcNAQELBQADggEBAGtdl7QwzpaWZjbmd6UINAIlpuWIo2v4EJD9kGan/tUZTiUdBaJVwFHOkLRsbZHc5PmBB5IryjOcrqsmKvFdo6wUZA92qTuQVZrOTea07msOKSWE6yRUh1/VCXH2+vAiB9A4DFZ23WpZikBR+DmiD8NGwVgAwWw9jM6pe7ODY+qxFXGjQdTCHcDdbqG2160nKEHCBvjR1Sc/F0pzHPv8CBJCyGAPTCXX42sKZI92pPzdKSmNNijCuIEYLsjzKVxaUuwEqIshk3mYeu6im4VmXXFj+MlyMsusVWi2py7fGFadamzyiV/bxZe+4xzzrRG1Kow/WnVEizfTdEzFXO6YikE="]}]}
"#;

struct JwksServer {
    address: SocketAddr,
    requested: Arc<Notify>,
    release: Arc<Notify>,
    _task: AbortOnDropHandle<Result<()>>,
}

impl JwksServer {
    async fn new(status: StatusCode, body: String) -> Result<Self> {
        let port = SCHEDULER_PORT.fetch_add(1, Ordering::SeqCst);
        let listener = AsyncTcpListener::bind(format!("127.0.0.1:{port}")).await?;
        let address = listener.local_addr()?;
        let requested = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let task = tokio::spawn({
            let requested = requested.clone();
            let release = release.clone();
            async move {
                let (mut stream, _) = listener.accept().await?;
                let mut request = Vec::new();
                let mut buffer = [0; 1024];
                while !request.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
                    let read = stream.read(&mut buffer).await?;
                    assert_ne!(read, 0, "JWK request ended before its headers");
                    request.extend_from_slice(&buffer[..read]);
                }
                assert!(request.starts_with(b"GET /jwks HTTP/1.1\r\n"));
                requested.notify_one();
                release.notified().await;
                let response = format!(
                    "HTTP/1.1 {} {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    status.as_u16(),
                    status
                        .canonical_reason()
                        .context("expected canonical reason to exist")?,
                    body.len(),
                );
                stream.write_all(response.as_bytes()).await?;
                stream.shutdown().await?;
                Ok::<_, anyhow::Error>(())
            }
        });
        Ok(Self {
            address,
            requested,
            release,
            _task: AbortOnDropHandle::new(task),
        })
    }
}

fn scheduler_config(system: &DistSystem, jwks_address: &SocketAddr) -> Result<SchedulerConfig> {
    use std::time::SystemTime;

    let config = system.scheduler_cfg();
    let jobs = system.dist_dir().join("jobs");
    let toolchains = system.dist_dir().join("toolchains");
    [&jobs, &toolchains]
        .into_iter()
        .try_for_each(fs::create_dir_all)?;

    Ok(SchedulerConfig {
        id: "1".into(),
        auth: vec![scheduler::Auth::Jwt(scheduler::JWTDecode {
            // "aud" of TOKEN (decoded using https://www.jwt.io/)
            audience: vec!["https://dev-duzyayk4.eu.auth0.com/api/v2/".into()],
            // "iss" of TOKEN (decoded using https://www.jwt.io/)
            issuer: vec!["https://dev-duzyayk4.eu.auth0.com/".into()],
            jwks_url: vec![format!("http://{jwks_address}/jwks")],
            // (effectively) ignore token expiration time
            leeway: SystemTime::now()
                .checked_sub(Duration::from_secs(
                    // "iat" of TOKEN (decoded using https://www.jwt.io/)
                    1623585301,
                ))
                .unwrap()
                .elapsed()?
                .as_secs(),
            ..Default::default()
        })],
        jobs: vec![
            sccache::config::cache::Disk {
                dir: jobs,
                ..sccache::config::cache::Disk::default()
            }
            .into(),
        ]
        .into(),
        toolchains: vec![
            sccache::config::cache::Disk {
                dir: toolchains,
                ..sccache::config::cache::Disk::default()
            }
            .into(),
        ]
        .into(),
        log: Default::default(),
        ..config
    })
}

fn scheduler_command(system: &DistSystem, config: &SchedulerConfig) -> Result<Command> {
    let config_path = system.dist_dir().join("scheduler.json");
    let config = serde_json::to_string_pretty(config)?;
    fs::write(&config_path, config)?;
    let mut command = Command::new(sccache_dist_path());
    for (name, _) in env::vars_os() {
        if name.as_encoded_bytes().starts_with(b"SCCACHE_") {
            command.env_remove(name);
        }
    }
    command
        .current_dir(system.dist_dir())
        .args(["scheduler", "--config"])
        .arg(config_path)
        .env_remove("CARGO_BUILD_INCREMENTAL")
        .env_remove("CARGO_INCREMENTAL")
        .env("NO_PROXY", "*")
        .env("NO_COLOR", "1")
        .env("RUST_LOG_STYLE", "never")
        .env("SCCACHE_DIST_DEPLOYMENT_NAME", system.name())
        .env("SCCACHE_LOG", sccache_debug_filters())
        .env("SCCACHE_ERROR_LOG", system.dist_dir().join("scheduler.log"))
        .env("SCCACHE_PID_FILE", system.dist_dir().join("PID"));
    Ok(command)
}

struct SchedulerProcess {
    launcher: tokio::process::Child,
    system: DistSystem,
    pid: Option<Pid>,
    pidfile: Option<OsString>,
}

impl SchedulerProcess {
    fn spawn(system: DistSystem, command: Command) -> Result<Self> {
        nix::sys::prctl::set_child_subreaper(true)?;
        let logfile = system.dist_dir().join("scheduler.log");
        let logfile = fs::File::create(logfile)?;
        let pidfile = command
            .get_envs()
            .find(|&(k, _)| k == "SCCACHE_PID_FILE")
            .and_then(|(_, v)| v.map(|v| v.to_owned()))
            .filter(|_| {
                !command.get_envs().any(|(k, v)| {
                    if k == "SCCACHE_NO_DAEMON" {
                        v == Some(std::ffi::OsStr::new("1"))
                    } else {
                        false
                    }
                })
            });
        let mut command = tokio::process::Command::from(command);
        let launcher = command
            .stdout(logfile.try_clone()?)
            .stderr(logfile)
            .kill_on_drop(true)
            .spawn()?;
        Ok(Self {
            launcher,
            pid: None,
            pidfile,
            system,
        })
    }

    fn log(&self) -> io::Result<String> {
        fs::read_to_string(self.system.dist_dir().join("scheduler.log"))
    }

    async fn wait(&mut self) -> io::Result<ExitStatus> {
        let _ = self.detached_pid().await;
        drop(self.launcher.stdin.take());
        self.launcher.wait().await
    }

    async fn detached_pid(&mut self) -> Result<Option<Pid>> {
        if self.pidfile.is_some() {
            loop {
                if let Some(pid) = self.try_detached_pid()? {
                    return Ok(Some(pid));
                }
                sleep(POLL_INTERVAL).await;
            }
        } else {
            Ok(None)
        }
    }

    fn try_detached_pid(&mut self) -> Result<Option<Pid>> {
        if let Some(pid) = self.pid {
            return Ok(Some(pid));
        }
        if let Some(pidfile) = self.pidfile.as_deref().map(Path::new)
            && pidfile.exists()
            && let Ok(pid) = fs::read_to_string(pidfile)?.trim().parse()
        {
            self.pid = Some(Pid::from_raw(pid));
            return Ok(self.pid);
        }
        Ok(None)
    }
}

impl Drop for SchedulerProcess {
    fn drop(&mut self) {
        use nix::{
            errno::Errno,
            sys::wait::{WaitPidFlag, WaitStatus, waitpid},
        };

        let child = self.try_detached_pid().ok().flatten();
        let deadline = Instant::now() + Duration::from_secs(10);

        let res = if let Some(child) = child
            && child > Pid::from_raw(0)
        {
            loop {
                if Instant::now() > deadline {
                    break Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "scheduler daemon did not exit",
                    ));
                }

                eprintln!("Sending SIGTERM to scheduler daemon with pid '{child}'");

                match kill(child, Signal::SIGTERM) {
                    Ok(_) => {}
                    Err(Errno::ESRCH) => {
                        break Ok(());
                    }
                    Err(code) => {
                        break Err(io::Error::from_raw_os_error(code as i32));
                    }
                }

                match waitpid(child, Some(WaitPidFlag::WNOHANG)) {
                    Ok(WaitStatus::StillAlive) => {
                        std::thread::sleep(POLL_INTERVAL);
                        continue;
                    }
                    Ok(_) | Err(Errno::EINTR) | Err(Errno::ECHILD) => {
                        break Ok(());
                    }
                    Err(code) => break Err(io::Error::from_raw_os_error(code as i32)),
                }
            }
        } else {
            Ok(())
        };

        if let Err(err) = res {
            if std::thread::panicking() {
                eprintln!("failed to clean up scheduler processes: {err:#}");
            } else {
                panic!("failed to clean up scheduler processes: {err:#}");
            }
        }
    }
}

async fn wait_for_exit(pid: Pid, expected: i32) -> io::Result<()> {
    use nix::{
        errno::Errno,
        sys::wait::{WaitPidFlag, WaitStatus, waitpid},
    };

    let expected = WaitStatus::Exited(pid, expected);

    loop {
        match waitpid(pid, Some(WaitPidFlag::WNOHANG)) {
            Err(Errno::ECHILD) => break Ok(()),
            Err(Errno::EINTR) => sleep(POLL_INTERVAL).await,
            Err(err) => break Err(io::Error::from_raw_os_error(err as i32)),
            Ok(status) => {
                if status == expected {
                    break Ok(());
                } else if status == WaitStatus::StillAlive {
                    sleep(POLL_INTERVAL).await;
                } else {
                    break Err(io::Error::other(anyhow!(
                        "Expected {expected:?}, received {status:?}"
                    )));
                }
            }
        }
    }
}

async fn test_startup_errors(
    foreground: bool,
    system: DistSystem,
    status: StatusCode,
    expected_error: &str,
    expected_cause: &str,
) -> Result<()> {
    let jwks = JwksServer::new(status, json!({ "keys": [] }).to_string()).await?;
    let config = scheduler_config(&system, &jwks.address)?;
    let mut command = scheduler_command(&system, &config)?;
    let _listener = TcpListener::bind(config.public_addr)?;

    if foreground {
        command.env("SCCACHE_NO_DAEMON", "1");
    }

    let mut scheduler = SchedulerProcess::spawn(system, command)?;

    timeout(TEST_TIMEOUT, async {
        jwks.requested.notified().await;

        let daemon = {
            let daemon = scheduler.detached_pid().await?;
            if foreground {
                assert!(
                    daemon.is_none(),
                    "foreground initialization must not fork:\n{}",
                    scheduler.log()?
                );
            }
            daemon
        };

        jwks.release.notify_one();

        assert_eq!(
            scheduler.wait().await?.code(),
            Some(2),
            "{}",
            scheduler.log()?
        );

        let log = scheduler.log()?;
        if status == StatusCode::OK {
            assert!(
                log.contains("Scheduler starting with DANGEROUSLY_INSECURE client authentication"),
                "expected log to contain 'DANGEROUSLY_INSECURE' client auth warning:\n{log}"
            );
        }
        assert!(
            log.contains(expected_error),
            "expected log to contain '{expected_error}':\n{log}"
        );
        assert!(
            log.contains(expected_cause),
            "expected log to contain '{expected_cause}':\n{log}"
        );

        if let Some(daemon) = daemon {
            wait_for_exit(daemon, 2).await?;
        }

        Ok::<_, anyhow::Error>(())
    })
    .await
    .map_err(|_| anyhow!("startup error was not reported before timeout"))
    .and_then(|res| res)
    .or_else(|err| {
        bail!(
            "scheduler log:\n{log}\ntest error:\n{err:?}",
            log = scheduler.log()?
        )
    })
}

#[test_case(StatusCode::SERVICE_UNAVAILABLE, "Failed to create a checker for valid JWTs", "Could not retrieve JWKs, HTTP error: 503" ; "service_unavailable")]
#[test_case(StatusCode::OK, "Scheduler did not shutdown gracefully", "Axum server error" ; "ok")]
#[tokio::test]
async fn scheduler_foreground_reports_startup_errors(
    status: StatusCode,
    expected_error: &str,
    expected_cause: &str,
) -> Result<()> {
    let system = DistSystem::builder()
        .with_name(&format!(
            "scheduler_foreground_reports_startup_errors_{}",
            status.as_str().replace(" ", "_")
        ))
        .with_message_broker("rabbitmq")
        .build()
        .await?;
    test_startup_errors(true, system, status, expected_error, expected_cause).await?;
    Ok(())
}

#[test_case(StatusCode::SERVICE_UNAVAILABLE, "Failed to create a checker for valid JWTs", "Could not retrieve JWKs, HTTP error: 503" ; "service_unavailable")]
#[test_case(StatusCode::OK, "Scheduler did not shutdown gracefully", "Axum server error" ; "ok")]
#[serial]
#[tokio::test]
async fn scheduler_daemon_startup_errors_reach_launcher(
    status: StatusCode,
    expected_error: &str,
    expected_cause: &str,
) -> Result<()> {
    let system = DistSystem::builder()
        .with_name(&format!(
            "scheduler_daemon_startup_errors_reach_launcher_{}",
            status.as_str().replace(" ", "_")
        ))
        .with_message_broker("rabbitmq")
        .build()
        .await?;

    test_startup_errors(false, system, status, expected_error, expected_cause).await?;
    Ok(())
}

#[test_case(false ; "stdio open")]
#[test_case(true ; "stdio closed")]
#[serial]
#[tokio::test]
async fn scheduler_daemon_waits_for_jwks_and_serves_authenticated_requests(
    closed_stdio: bool,
) -> Result<()> {
    let system = DistSystem::builder()
        .with_name(&format!(
            "scheduler_daemon_waits_for_jwks_and_serves_authenticated_requests_stdio_{}",
            if closed_stdio { "closed" } else { "open" }
        ))
        .with_message_broker("rabbitmq")
        .build()
        .await?;

    let jwks = JwksServer::new(StatusCode::OK, JWKS.to_string()).await?;
    let config = scheduler_config(&system, &jwks.address)?;
    let mut command = scheduler_command(&system, &config)?;

    if closed_stdio {
        // SAFETY: only the child closes its standard streams before exec.
        unsafe {
            command.pre_exec(|| {
                for fd in [libc::STDIN_FILENO, libc::STDOUT_FILENO] {
                    if libc::close(fd) == -1 {
                        return Err(io::Error::last_os_error());
                    }
                }
                Ok(())
            });
        }
    }

    let mut scheduler = SchedulerProcess::spawn(system, command)?;

    timeout(TEST_TIMEOUT, async {
        jwks.requested.notified().await;

        if let Some(pid) = scheduler.detached_pid().await? {
            use nix::unistd::{getpgid, getsid};
            let session = getsid(Some(pid))?;
            assert_ne!(session, getsid(None)?, "daemon must detach its session");
            assert_ne!(session, pid, "final daemon must not lead its session");
            assert_eq!(getpgid(Some(pid))?, session);
        }

        assert!(
            timeout(Duration::from_millis(200), scheduler.wait())
                .await
                .is_err(),
            "launcher exited before JWKS retrieval completed: {}",
            scheduler.log()?
        );

        jwks.release.notify_one();

        assert!(scheduler.wait().await?.success(), "{}", scheduler.log()?);

        sccache::util::install_crypto_provider();

        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(2))
            .build()?;

        let status = client
            .get(format!("http://{}/api/v2/status", config.public_addr))
            .header("accept", "application/json")
            .bearer_auth(TOKEN)
            .send()
            .await
            .expect("scheduler must be reachable immediately after launcher success")
            .error_for_status()?
            .json::<SchedulerStatus>()
            .await?;

        assert_eq!(
            (
                status.servers.len(),
                status.info.num_cpus,
                status.jobs.running
            ),
            (0, 0, 0)
        );

        let (claims, _) = TOKEN.rsplit_once('.').unwrap();
        let wrong_signature = format!("{claims}.{}", BASE64_URL_SAFE_ENGINE.encode([0; 256]));
        let body = bincode::serialize(&NewJobRequest {
            toolchain: Toolchain {
                archive_id: blake3::hash(b"test-toolchain").to_hex().to_string(),
            },
            inputs: vec!["/foo/bar.c".into()],
        })?;
        for (token, expected) in [
            ("not-a-jwt", StatusCode::UNAUTHORIZED),
            (wrong_signature.as_str(), StatusCode::UNAUTHORIZED),
            (TOKEN, StatusCode::OK),
        ] {
            let response = client
                .post(format!("http://{}/api/v3/jobs/new", config.public_addr))
                .bearer_auth(token)
                .header("content-type", "application/octet-stream")
                .header("accept", "application/json")
                .body(body.clone())
                .send()
                .await?;
            assert_eq!(response.status(), expected);
            if expected == StatusCode::OK {
                let res = response.json::<NewJobResponse>().await?;
                assert!(!res.has_toolchain);
                assert_eq!(res.missing_inputs, vec!["/foo/bar.c".to_string()]);
            }
        }

        Ok::<_, anyhow::Error>(())
    })
    .await
    .map_err(|_| anyhow!("scheduler startup timed out"))
    .and_then(|res| res)
    .or_else(|err| {
        bail!(
            "scheduler log:\n{log}\ntest error:\n{err:?}",
            log = scheduler.log()?
        )
    })
}

#[tokio::test]
async fn scheduler_daemon_exits_when_launcher_dies_during_jwks_retrieval() -> Result<()> {
    let system = DistSystem::builder()
        .with_name("scheduler_daemon_exits_when_launcher_dies_during_jwks_retrieval")
        .with_message_broker("rabbitmq")
        .build()
        .await?;
    let jwks = JwksServer::new(StatusCode::OK, json!({ "keys": [] }).to_string()).await?;
    let config = scheduler_config(&system, &jwks.address)?;
    let command = scheduler_command(&system, &config)?;
    let mut scheduler = SchedulerProcess::spawn(system, command)?;

    timeout(TEST_TIMEOUT, async {
        jwks.requested.notified().await;
        let pid = scheduler
            .detached_pid()
            .await?
            .expect("expected daemon to have a PID");
        scheduler.launcher.kill().await?;
        assert!(!scheduler.wait().await?.success());
        // Leave JWKS blocked: only the startup watchdog can make this daemon exit.
        wait_for_exit(pid, 2).await?;
        Ok::<_, anyhow::Error>(())
    })
    .await
    .map_err(|_| anyhow!("abandoned startup did not exit before timeout"))
    .and_then(|res| res)
    .or_else(|err| {
        bail!(
            "scheduler log:\n{log}\ntest error:\n{err:?}",
            log = scheduler.log()?
        )
    })
}
