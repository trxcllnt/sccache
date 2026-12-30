use crate::harness::sccache_debug_filters;

use super::{
    TC_CACHE_SIZE, TestDir, cargo_bin, prune_command, sccache_bin, sccache_debug, write_json_cfg,
};
#[cfg(any(unix, target_env = "msvc"))]
use super::{
    compilers::{Compiler, find_compiler},
    init_logger,
};
use fs_err as fs;
use sccache::{
    compiler::SourceFileDeps,
    config::{self, CacheType, ClientConfig},
    errors::*,
    server::{ServerInfo, ServerStats},
};
use std::{
    env,
    ffi::{OsStr, OsString},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    str,
    sync::atomic::{AtomicU16, Ordering},
};

/// A client for a server with a local disk cache, configured by a file in a
/// new temporary directory. Compile the test sources in that directory too.
/// The server isn't started yet.
pub fn make_sccache_client() -> (TestDir, SccacheClient) {
    let tempdir = TestDir::new("sccache_system_test");
    let tempdir_path = tempdir.path();

    let sccache_cfg = sccache_client_cfg(
        tempdir_path,
        sccache::config::defaults::default_disk_cache_size(),
    );
    write_json_cfg(tempdir_path, "sccache-cfg.json", &sccache_cfg);
    let client = SccacheClient::new(
        &tempdir_path.join("sccache-cfg.json"),
        &tempdir_path.join("sccache-cached-cfg"),
    );

    (tempdir, client)
}

/// Runs `test` with a new local server, if `compiler` is installed.
#[cfg(any(unix, target_env = "msvc"))]
pub fn with_local_server<T>(
    compiler: &str,
    test: impl FnOnce(&SccacheClient, &Compiler, &Path) -> T,
) -> Option<T> {
    init_logger();
    let compiler = find_compiler(compiler)?;
    let (tempdir, client) = make_sccache_client();
    Some(test(&client.start(), &compiler, tempdir.path()))
}

pub fn sccache_client_cfg(data_dir: &Path, size: u64) -> ClientConfig {
    let disk_cache_dir = data_dir.join("cache");
    let toolchains_dir = data_dir.join("toolchains");
    fs::create_dir_all(&disk_cache_dir).unwrap();
    fs::create_dir_all(&toolchains_dir).unwrap();

    let disk = config::cache::Disk {
        dir: disk_cache_dir.clone(),
        size,
        ..Default::default()
    };

    ClientConfig {
        cache: vec![disk.clone().into()].into(),
        dist: config::client::dist::Config {
            auth: Default::default(), // dangerously_insecure
            url: None,
            cache_dir: toolchains_dir,
            toolchains: vec![],
            toolchain_cache_size: TC_CACHE_SIZE,
            net: config::client::dist::Networking {
                max_connections: 1,
                connect_timeout: 10,
                request_timeout: 300,
                ..Default::default()
            },
            ..Default::default()
        },
        ..Default::default()
    }
}

// Every client talks to its own server, so tests can run concurrently.
static CLIENT_PORT: AtomicU16 = AtomicU16::new(4227);

pub struct SccacheClient {
    envvars: Vec<(OsString, OsString)>,
    pub path: PathBuf,
}

impl SccacheClient {
    pub fn new_no_cfg() -> Self {
        let path = sccache_bin().into();
        let port = CLIENT_PORT.fetch_add(1, Ordering::SeqCst);

        let mut envvars = vec![
            ("SCCACHE_SERVER_PORT".into(), port.to_string().into()),
            ("SCCACHE_THREADS".into(), "4".into()),
        ];

        // Send daemon logs to a file if SCCACHE_DEBUG is defined
        if sccache_debug() {
            envvars.extend_from_slice(&[
                // Allow overriding log level
                ("SCCACHE_SERVER_LOG".into(), sccache_debug_filters().into()),
                // Allow overriding log output path
                (
                    "SCCACHE_ERROR_LOG".into(),
                    env::var_os("SCCACHE_ERROR_LOG").unwrap_or(
                        env::temp_dir()
                            .join(format!("sccache_local_daemon.{port}.txt"))
                            .into_os_string(),
                    ),
                ),
            ]);
        }

        Self { envvars, path }
    }

    pub fn new(cfg_path: &Path, cached_cfg_path: &Path) -> Self {
        Self::new_no_cfg()
            .with_env("SCCACHE_CONF", cfg_path)
            .with_env("SCCACHE_CACHED_CONF", cached_cfg_path)
    }

    pub fn with_env<K: AsRef<OsStr>, V: AsRef<OsStr>>(mut self, key: K, val: V) -> Self {
        self.envvars
            .push((key.as_ref().into(), val.as_ref().into()));
        self
    }

    pub fn start(self) -> Self {
        self.start_server();
        self
    }

    /// Restarts the server on the same port, with `vars` replacing any
    /// earlier values.
    pub fn restart_with_env(&mut self, vars: &[(&str, &OsStr)]) {
        self.envvars
            .extend(vars.iter().map(|(k, v)| (k.into(), v.into())));
        self.start_server();
    }

    fn start_server(&self) {
        // Servers don't time out, so one left on this port by an interrupted
        // run would keep this one from starting.
        self.stop();
        trace!("sccache --start-server");
        // Don't run this with run() because on Windows `wait_with_output`
        // will hang because the internal server process is not detached.
        if !self
            .cmd()
            .arg("--start-server")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .unwrap()
            .success()
        {
            panic!("Failed to start local daemon");
        }
    }

    pub fn stop(&self) -> bool {
        trace!("sccache --stop-server");
        self.cmd()
            .arg("--stop-server")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|status| status.success())
    }

    /// `program` with this client's environment instead of the test's
    /// `SCCACHE_*` variables, so any sccache it runs uses this server.
    pub fn command<S: AsRef<OsStr>>(&self, program: S) -> Command {
        let mut cmd = prune_command(Command::new(program));
        cmd.envs(
            self.envvars
                .iter()
                .map(|(k, v)| (k.as_os_str(), v.as_os_str())),
        );
        cmd
    }

    pub fn cmd(&self) -> Command {
        self.command(&self.path)
    }

    /// `cargo`, with this client as the rustc wrapper.
    pub fn cargo(&self) -> Command {
        let mut cmd = self.command(cargo_bin());
        cmd.env("RUSTC_WRAPPER", &self.path);
        cmd
    }

    pub fn dtlto(&self, jobs: &Path) -> Command {
        let mut cmd = self.cmd();
        cmd.arg("--dtlto").arg(jobs);
        cmd
    }

    pub fn info(&self) -> Result<ServerInfo> {
        self.cmd()
            .args(["--show-stats", "--stats-format=json"])
            .output()
            .map_err(anyhow::Error::new)
            .map_err(|e| e.context("`sccache --show-stats --stats-format=json` failed"))
            .map(|output| {
                let s = str::from_utf8(&output.stdout).expect("Output not UTF-8");
                serde_json::from_str(s).expect("Failed to parse JSON stats")
            })
    }

    pub fn stats(&self) -> Result<ServerStats> {
        self.info().map(|info| info.stats)
    }

    pub fn zero_stats(&self) {
        trace!("sccache --zero-stats");
        drop(
            self.cmd()
                .arg("--zero-stats")
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status(),
        );
    }

    pub fn config(&self) -> Option<ClientConfig> {
        ClientConfig::load_from_envs(
            self.envvars
                .iter()
                .map(|(k, v)| (k.as_os_str(), v.as_os_str())),
        )
        .ok()
    }

    /// Whether the server sends compilations to a dist scheduler.
    pub fn is_dist(&self) -> bool {
        self.config().and_then(|config| config.dist.url).is_some()
    }

    pub fn disk_cache(&self) -> Option<config::cache::Disk> {
        self.config().and_then(|config| {
            config.cache.configs.iter().find_map(|(_, c)| match c {
                CacheType::Disk(c) => Some(c.clone()),
                _ => None,
            })
        })
    }

    pub fn toolchain_cache(&self) -> Option<PathBuf> {
        self.config()
            .map(|config| config.dist.cache_dir.join("client").join("tc"))
            .filter(|cache_dir| cache_dir.exists())
    }

    pub fn clear_disk_cache(&self) -> Result<()> {
        self.remove_disk_cache_entries(|_| true)
    }

    pub fn clear_compilations_cache(&self) -> Result<()> {
        self.remove_disk_cache_entries(|p| deps_cache_entry(p).is_none())
    }

    pub fn clear_dependencies_cache(&self) -> Result<()> {
        self.remove_disk_cache_entries(|p| deps_cache_entry(p).is_some())
    }

    pub fn clear_toolchain_cache(&self) -> Result<()> {
        self.toolchain_cache_entries()
            .try_for_each(remove_cache_entry_and_dirs)
    }

    pub fn disk_cache_entries(&self) -> impl Iterator<Item = PathBuf> {
        self.disk_cache().into_iter().flat_map(|disk_cache| {
            sccache::lru_disk_cache::get_all_entries(disk_cache.dir).map(|(path, _)| path)
        })
    }

    pub fn dependencies_cache_entries(&self) -> Vec<(OsString, SourceFileDeps)> {
        self.disk_cache_entries()
            .filter_map(|path| {
                Some((
                    path.components().next_back()?.as_os_str().to_owned(),
                    deps_cache_entry(&path)?,
                ))
            })
            .collect::<Vec<_>>()
    }

    pub fn toolchain_cache_entries(&self) -> impl Iterator<Item = PathBuf> {
        self.toolchain_cache()
            .into_iter()
            .flat_map(|toolchains_dir| {
                sccache::lru_disk_cache::get_all_entries(toolchains_dir).map(|(path, _)| path)
            })
    }

    fn remove_disk_cache_entries<F: Fn(&Path) -> bool>(&self, selector: F) -> Result<()> {
        self.disk_cache_entries()
            .filter(|p| selector(p))
            .try_for_each(remove_cache_entry_and_dirs)
    }
}

impl Drop for SccacheClient {
    fn drop(&mut self) {
        self.stop();
    }
}

fn remove_cache_entry_and_dirs<P: AsRef<Path>>(path: P) -> Result<()> {
    println!("removing cache entry '{}'", path.as_ref().display());
    fs::remove_file(path.as_ref())?;
    let mut parent = path.as_ref().parent();
    for _ in 0..2 {
        if let Some(path) = parent
            && fs::read_dir(path)?.count() == 0
        {
            println!("removing cache dir '{}'", path.display());
            fs::remove_dir(path)?;
            parent = path.parent();
            continue;
        }
        break;
    }
    Ok(())
}

fn deps_cache_entry<P: AsRef<Path>>(p: P) -> Option<SourceFileDeps> {
    SourceFileDeps::from_buffer(fs::read(p).ok()?.into()).ok()
}
