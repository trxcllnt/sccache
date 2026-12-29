//! Compiling Rust with cargo and rustc: cache hits, read-only caches, `env!`
//! dependencies, the hit rate in the stats, and toolchains behind symlinks.

use crate::harness::{TestDir, client::SccacheClient, init_logger, tests_dir};
use anyhow::{Result, bail};
use assert_cmd::{assert::AssertResult, prelude::*};
use fs_err as fs;
use predicates::prelude::*;
use std::{
    ffi::{OsStr, OsString},
    path::{Path, PathBuf},
    process::Command,
};

/// A server for building tests/test-crate, with an empty config file and a
/// disk cache in a new temporary directory.
struct CargoTest {
    client: SccacheClient,
    tempdir: TestDir,
    rustflags: Option<OsString>,
}

#[allow(clippy::result_large_err)]
impl CargoTest {
    fn new() -> Self {
        init_logger();

        let tempdir = TestDir::new("sccache_test_rust_cargo");
        let cache_dir = tempdir.path().join("cache");
        fs::create_dir(&cache_dir).unwrap();
        fs::create_dir(tempdir.path().join("cargo")).unwrap();
        let config_file = tempdir.path().join("config");
        fs::File::create(&config_file).unwrap();

        let client = SccacheClient::new_no_cfg()
            .with_env("SCCACHE_CONF", &config_file)
            .with_env("SCCACHE_DIR", &cache_dir)
            .start();

        Self {
            client,
            tempdir,
            rustflags: None,
        }
    }

    #[cfg(feature = "unstable")]
    fn with_rustflags(rustflags: &str) -> Self {
        Self {
            rustflags: Some(rustflags.into()),
            ..Self::new()
        }
    }

    /// `cargo` in tests/test-crate, compiling through this server.
    fn cargo(&self) -> Command {
        let mut cmd = self.client.cargo();
        cmd.current_dir(tests_dir().join("test-crate"))
            .env_remove("CARGO_BUILD_TARGET")
            .env("CARGO_TARGET_DIR", self.tempdir.path().join("cargo"))
            // Keep intermediates in the per-test target dir even when the outer
            // `cargo test` sets a build-dir or cargo's default moves it (rust-lang/cargo#16147).
            .env("CARGO_BUILD_BUILD_DIR", self.tempdir.path().join("cargo"))
            // Explicitly disable incremental compilation, which sccache doesn't cache by default.
            .env("CARGO_INCREMENTAL", "0")
            .env("TEST_ENV_VAR", "1");
        if let Some(rustflags) = &self.rustflags {
            cmd.env("RUSTFLAGS", rustflags);
        }
        cmd
    }

    fn clean(&self) -> Result<()> {
        self.cargo().arg("clean").assert().try_success()?;
        Ok(())
    }

    /// The server's stats are reset when it restarts.
    fn restart_with_env(&mut self, vars: &[(&str, &OsStr)]) {
        self.client.restart_with_env(vars);
    }

    fn show_stats(&self) -> AssertResult {
        trace!("sccache --show-stats");

        self.client
            .cmd()
            .args(["--show-stats", "--stats-format=json"])
            .assert()
            .try_success()
    }

    fn show_text_stats(&self, advanced: bool) -> AssertResult {
        let cmd = if advanced {
            "--show-adv-stats"
        } else {
            "--show-stats"
        };

        trace!("sccache {cmd}");

        self.client
            .cmd()
            .args([cmd, "--stats-format=text"])
            .assert()
            .try_success()
    }
}

#[test]
fn test_rust_cargo_check() -> Result<()> {
    test_rust_cargo_cmd("check", CargoTest::new())
}

#[test]
fn test_rust_cargo_check_readonly() -> Result<()> {
    test_rust_cargo_cmd_readonly("check", CargoTest::new())
}

#[test]
fn test_rust_cargo_build() -> Result<()> {
    test_rust_cargo_cmd("build", CargoTest::new())
}

#[test]
fn test_rust_cargo_build_readonly() -> Result<()> {
    test_rust_cargo_cmd_readonly("build", CargoTest::new())
}

/// This test checks that changing an environment variable reference by env! is detected by
/// sccache, causes a rebuild and is correctly printed to stdout.
#[test]
fn test_rust_cargo_run_with_env_dep_parsing() -> Result<()> {
    test_rust_cargo_env_dep(CargoTest::new())
}

#[cfg(feature = "unstable")]
#[test]
fn test_rust_cargo_check_nightly() -> Result<()> {
    test_rust_cargo_cmd("check", CargoTest::with_rustflags("-Cprofile-generate=."))
}

#[cfg(feature = "unstable")]
#[test]
fn test_rust_cargo_check_nightly_readonly() -> Result<()> {
    test_rust_cargo_cmd_readonly("check", CargoTest::with_rustflags("-Cprofile-generate=."))
}

#[cfg(feature = "unstable")]
#[test]
fn test_rust_cargo_build_nightly() -> Result<()> {
    test_rust_cargo_cmd("build", CargoTest::with_rustflags("-Cprofile-generate=."))
}

#[cfg(feature = "unstable")]
#[test]
fn test_rust_cargo_build_nightly_readonly() -> Result<()> {
    test_rust_cargo_cmd_readonly("build", CargoTest::with_rustflags("-Cprofile-generate=."))
}

/// Test that building a simple Rust crate with cargo using sccache results in a cache hit
/// when built a second time and a cache miss, when the environment variable referenced via
/// env! is changed.
fn test_rust_cargo_cmd(cmd: &str, test_info: CargoTest) -> Result<()> {
    // `cargo clean` first, just to be sure there's no leftover build objects.
    test_info.clean()?;

    // Now build the crate with cargo.
    test_info
        .cargo()
        .args([cmd, "--color=never"])
        .assert()
        .try_stderr(predicates::str::contains("\x1b[").from_utf8().not())?
        .try_success()?;
    // Clean it so we can build it again.
    test_info.clean()?;
    test_info
        .cargo()
        .args([cmd, "--color=always"])
        .assert()
        .try_stderr(predicates::str::contains("\x1b[").from_utf8())?
        .try_success()?;

    test_info
        .show_stats()?
        .try_stdout(
            predicates::str::contains(
                r#""cache_hits":{"counts":{"Rust":2},"adv_counts":{"rust":2}}"#,
            )
            .from_utf8(),
        )?
        .try_success()?;

    Ok(())
}

/// Test that building a simple Rust crate with cargo using sccache results in the following behaviors (for three different runs):
/// - In read-only mode, a cache miss.
/// - In read-write mode, a cache miss.
/// - In read-only mode, a cache hit.
///
/// The environment variable for read/write mode is added by this function.
fn test_rust_cargo_cmd_readonly(cmd: &str, mut test_info: CargoTest) -> Result<()> {
    // `cargo clean` first, just to be sure there's no leftover build objects.
    test_info.clean()?;

    // The cache must be put into read-only mode, and that can only be configured
    // when the server starts up, so we need to restart it.
    test_info.restart_with_env(&[("SCCACHE_LOCAL_RW_MODE", "READ_ONLY".as_ref())]);

    // Now build the crate with cargo.
    test_info
        .cargo()
        .args([cmd, "--color=never"])
        .assert()
        .try_stderr(predicates::str::contains("\x1b[").from_utf8().not())?
        .try_success()?;

    // Stats reset on server restart, so this needs to be run for each build.
    test_info
        .show_stats()?
        .try_stdout(
            predicates::str::contains(r#""cache_hits":{"counts":{},"adv_counts":{}}"#).from_utf8(),
        )?
        .try_stdout(
            predicates::str::contains(
                r#""cache_misses":{"counts":{"Rust":2},"adv_counts":{"rust":2}}"#,
            )
            .from_utf8(),
        )?
        .try_success()?;

    test_info.clean()?;
    test_info.restart_with_env(&[("SCCACHE_LOCAL_RW_MODE", "READ_WRITE".as_ref())]);
    test_info
        .cargo()
        .args([cmd, "--color=always"])
        .assert()
        .try_stderr(predicates::str::contains("\x1b[").from_utf8())?
        .try_success()?;

    test_info
        .show_stats()?
        .try_stdout(
            predicates::str::contains(r#""cache_hits":{"counts":{},"adv_counts":{}}"#).from_utf8(),
        )?
        .try_stdout(
            predicates::str::contains(
                r#""cache_misses":{"counts":{"Rust":2},"adv_counts":{"rust":2}}"#,
            )
            .from_utf8(),
        )?
        .try_success()?;

    test_info.clean()?;
    test_info.restart_with_env(&[("SCCACHE_LOCAL_RW_MODE", "READ_ONLY".as_ref())]);
    test_info
        .cargo()
        .args([cmd, "--color=always"])
        .assert()
        .try_stderr(predicates::str::contains("\x1b[").from_utf8())?
        .try_success()?;

    test_info
        .show_stats()?
        .try_stdout(
            predicates::str::contains(
                r#""cache_hits":{"counts":{"Rust":2},"adv_counts":{"rust":2}}"#,
            )
            .from_utf8(),
        )?
        .try_stdout(
            predicates::str::contains(r#""cache_misses":{"counts":{},"adv_counts":{}}"#)
                .from_utf8(),
        )?
        .try_success()?;

    Ok(())
}

fn test_rust_cargo_env_dep(test_info: CargoTest) -> Result<()> {
    test_info.clean()?;
    // Now build the crate with cargo.
    test_info
        .cargo()
        .args(["run", "--color=never"])
        .assert()
        .try_stderr(predicates::str::contains("\x1b[").from_utf8().not())?
        .try_stdout(predicates::str::contains("Env var: 1"))?
        .try_success()?;
    // Clean it so we can build it again.
    test_info.clean()?;

    test_info
        .cargo()
        .args(["run", "--color=always"])
        .env("TEST_ENV_VAR", "OTHER_VALUE")
        .assert()
        .try_stderr(predicates::str::contains("\x1b[").from_utf8())?
        .try_stdout(predicates::str::contains("Env var: OTHER_VALUE"))?
        .try_success()?;

    // Now get the stats and ensure that we had one cache hit for the second build.
    // The test crate has one dependency (itoa) so there are two separate compilations, but only
    // itoa should be cached (due to the changed environment variable).
    test_info
        .show_stats()?
        .try_stdout(predicates::str::contains(r#""cache_hits":{"counts":{"Rust":1}"#).from_utf8())?
        .try_success()?;

    drop(test_info);
    Ok(())
}

/// Test that building a simple Rust crate with cargo using sccache in read-only mode with an empty cache results in
/// a cache miss that is produced by the readonly storage wrapper (and does not attempt to write to the underlying cache).
#[test]
fn test_rust_cargo_cmd_readonly_preemtive_block() -> Result<()> {
    let mut test_info = CargoTest::new();
    // `cargo clean` first, just to be sure there's no leftover build objects.
    test_info.clean()?;

    let sccache_log = test_info.tempdir.path().join("sccache.log");

    test_info.restart_with_env(&[
        ("SCCACHE_LOCAL_RW_MODE", "READ_ONLY".as_ref()),
        ("SCCACHE_SERVER_LOG", "sccache=debug".as_ref()),
        ("SCCACHE_ERROR_LOG", sccache_log.as_os_str()),
    ]);

    // Now build the crate with cargo.
    // Assert that our cache miss is due to the readonly storage wrapper, not due to the underlying disk cache.
    test_info
        .cargo()
        .args(["build", "--color=never"])
        .assert()
        .try_stderr(predicates::str::contains("\x1b[").from_utf8().not())?
        .try_success()?;

    let log_contents = fs::read_to_string(sccache_log)?;
    assert!(predicates::str::contains("Configured object storage").eval(log_contents.as_str()));
    assert!(
        predicates::str::contains("Error executing cache write: Cannot write to read-only storage")
            .eval(log_contents.as_str())
    );
    assert!(
        predicates::str::contains("DiskCache::finish_put")
            .not()
            .eval(log_contents.as_str())
    );

    // Stats reset on server restart, so this needs to be run for each build.
    test_info
        .show_stats()?
        .try_stdout(
            predicates::str::contains(r#""cache_hits":{"counts":{},"adv_counts":{}}"#).from_utf8(),
        )?
        .try_stdout(
            predicates::str::contains(
                r#""cache_misses":{"counts":{"Rust":2},"adv_counts":{"rust":2}}"#,
            )
            .from_utf8(),
        )?
        .try_success()?;
    Ok(())
}

#[test]
fn test_cache_hit_rate() -> Result<()> {
    let test_info = CargoTest::new();

    test_info
        .cargo()
        .args(["build", "--color=never"])
        .assert()
        .try_stderr(predicates::str::contains("\x1b[").from_utf8().not())?
        .try_success()?;

    test_info
        .show_text_stats(false)?
        .try_stdout(
            predicates::str::is_match(r"Cache hits rate\s+0\.00\s%")
                .unwrap()
                .from_utf8(),
        )?
        .try_stdout(
            predicates::str::is_match(r"Cache hits rate \(Rust\)\s+0\.00\s%")
                .unwrap()
                .from_utf8(),
        )?
        .try_success()?;

    // Clean it so we can build it again.
    test_info.clean()?;

    test_info
        .cargo()
        .args(["run", "--color=always"])
        .assert()
        .try_stderr(predicates::str::contains("\x1b[").from_utf8())?
        .try_success()?;

    test_info
        .show_text_stats(false)?
        .try_stdout(
            predicates::str::is_match(r"Cache hits rate\s+50\.00\s%")
                .unwrap()
                .from_utf8(),
        )?
        .try_stdout(
            predicates::str::is_match(r"Cache hits rate \(Rust\)\s+50\.00\s%")
                .unwrap()
                .from_utf8(),
        )?
        .try_success()?;

    Ok(())
}

#[test]
fn test_adv_cache_hit_rate() -> Result<()> {
    let test_info = CargoTest::new();

    test_info
        .cargo()
        .args(["build", "--color=never"])
        .assert()
        .try_stderr(predicates::str::contains("\x1b[").from_utf8().not())?
        .try_success()?;

    test_info
        .show_text_stats(true)?
        .try_stdout(
            predicates::str::is_match(r"Cache hits rate\s+0\.00\s%")
                .unwrap()
                .from_utf8(),
        )?
        .try_stdout(
            predicates::str::is_match(r"Cache hits rate \(rust\)\s+0\.00\s%")
                .unwrap()
                .from_utf8(),
        )?
        .try_success()?;

    test_info.clean()?;

    test_info
        .cargo()
        .args(["run", "--color=always"])
        .assert()
        .try_stderr(predicates::str::contains("\x1b[").from_utf8())?
        .try_success()?;

    test_info
        .show_text_stats(true)?
        .try_stdout(
            predicates::str::is_match(r"Cache hits rate\s+50\.00\s%")
                .unwrap()
                .from_utf8(),
        )?
        .try_stdout(
            predicates::str::is_match(r"Cache hits rate \(rust\)\s+50\.00\s%")
                .unwrap()
                .from_utf8(),
        )?
        .try_success()?;

    Ok(())
}

// (temp dir)
// ├── rust // symlinks to rust1 on the first run and rust2 on the second
// ├── rust1/
// │  ├── bin
// │  │  └── rustc
// │  ├── lib
// │  │  └── driver.so -> ../driver.so
// │  └── driver.so
// ├── rust2/
// │  ├── bin
// │  │  └── rustc
// │  ├── lib
// │  │  └── driver.so -> ../driver.so
// │  └── driver.so
// ├── sccache/
// ├── counter // increases by 1 for every compilation that is not cached
// ├── RUST_FILE // compile output copied from counter, same content means it was cached
// └── RUST_FILE.rs
#[test]
#[cfg(unix)]
fn test_symlinks() {
    use std::os::unix::fs::symlink;

    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    // The first compile starts the server, and dropping the client stops it.
    let client = SccacheClient::new_no_cfg().with_env("SCCACHE_DIR", root.join("sccache"));

    fs::write(root.join("counter"), b"0").unwrap();
    fs::write(root.join("RUST_FILE.rs"), []).unwrap();

    create_mock_rustc(root.join("rust1"));
    create_mock_rustc(root.join("rust2"));

    let rust = root.join("rust");
    let bin = rust.join("bin");
    let out_file = root.join("RUST_FILE");

    symlink(root.join("rust1"), &rust).unwrap();
    run_sccache(&client, root, &bin, false);
    let output1 = fs::read(&out_file).unwrap();

    fs::remove_file(&rust).unwrap();
    symlink(root.join("rust2"), &rust).unwrap();
    run_sccache(&client, root, &bin, false);
    let output2 = fs::read(out_file).unwrap();

    assert_ne!(output1, output2);
}

#[test]
#[cfg(unix)]
fn test_rmeta_notification_delivery_on_miss_and_hit() {
    rmeta_notification_delivery_on_miss_and_hit(false, CargoTest::new());
}

#[test]
#[cfg(unix)]
fn test_rmeta_notification_delivery_on_miss_and_hit_client_side() {
    rmeta_notification_delivery_on_miss_and_hit(true, CargoTest::new());
}

/// Runs the real sccache and checks the caller sees the `.rmeta`
/// notification exactly once on both the miss and the hit.
#[cfg(unix)]
fn rmeta_notification_delivery_on_miss_and_hit(client_side: bool, test_info: CargoTest) {
    let root = test_info.tempdir.path();

    fs::write(root.join("counter"), b"0").unwrap();
    fs::write(root.join("RUST_FILE.rs"), []).unwrap();
    create_mock_rustc(root.join("rust"));
    let bin = root.join("rust/bin");
    let out_file = root.join("RUST_FILE");

    let miss = run_sccache(&test_info.client, root, &bin, client_side);
    let compiled_once = fs::read(&out_file).unwrap();
    let hit = run_sccache(&test_info.client, root, &bin, client_side);
    assert_eq!(
        compiled_once,
        fs::read(&out_file).unwrap(),
        "second run was not a hit"
    );

    for (name, stderr) in [("miss", &miss.stderr), ("hit", &hit.stderr)] {
        let stderr = String::from_utf8_lossy(stderr);
        let notifications: Vec<&str> = stderr
            .lines()
            .filter(|line| line.contains("\"artifact\""))
            .collect();
        assert_eq!(
            1,
            notifications
                .iter()
                .filter(|l| l.contains(".rmeta"))
                .count(),
            "{name}: .rmeta notification count in {stderr:?}"
        );
        assert_eq!(
            1,
            notifications.iter().filter(|l| l.contains(".rlib")).count(),
            "{name}: .rlib notification count in {stderr:?}"
        );
    }
}

#[cfg(unix)]
fn create_mock_rustc(dir: PathBuf) {
    use std::{
        env::consts::DLL_SUFFIX,
        io::Write,
        os::unix::{
            fs::symlink,
            prelude::{OsStrExt, PermissionsExt},
        },
    };

    let bin = dir.join("bin");
    fs::create_dir_all(&bin).unwrap();

    let dll_name = format!("driver{DLL_SUFFIX}");
    let dll = dir.join(&dll_name);
    fs::write(&dll, dir.as_os_str().as_bytes()).unwrap();

    let lib = dir.join("lib");
    fs::create_dir(&lib).unwrap();
    symlink(dll, lib.join(&dll_name)).unwrap();

    let rustc = bin.join("rustc");
    write!(
        fs::File::create(&rustc).unwrap(),
        r#"#!/usr/bin/env sh

set -e
build=0

while [ "$#" -gt 0 ]; do
    case "$1" in
        -vV)
            echo rustc 1.0.0
            exec echo "host: unknown"
            ;;
        +stable)
            exit 1
            ;;
        --print=sysroot)
            echo {0}
            ;;
        --print=target-libdir)
            echo {0}/lib/rustlib/unknown/lib
            ;;
        --print)
            shift
            if [ "$1" = file-names ]; then
                exec echo RUST_FILE.rs
            fi
            ;;
        --emit)
            shift
            if [ "$1" = dep-info ]; then
                echo "deps.d: RUST_FILE.rs" > "$3"
                exec echo "RUST_FILE.rs:" "$3"
            fi
            ;;
        RUST_FILE.rs)
            build=1
            ;;
    esac
    shift
done

if [ "$build" -eq 1 ]; then
    echo '{{"artifact":"'"$PWD"'/libsccache_rustc_tests.rmeta","emit":"metadata"}}' >&2
    echo $(($(cat counter) + 1)) > counter
    cp counter RUST_FILE
    echo '{{"artifact":"'"$PWD"'/libsccache_rustc_tests.rlib","emit":"link"}}' >&2
fi
"#,
        dir.display(),
    )
    .unwrap();

    let mut perm = rustc.metadata().unwrap().permissions();
    perm.set_mode(0o755);
    fs::set_permissions(&rustc, perm).unwrap();
}

#[cfg(unix)]
fn run_sccache(
    client: &SccacheClient,
    root: &Path,
    path: &Path,
    client_side: bool,
) -> std::process::Output {
    let mut paths: OsString = path.into();
    paths.push(":");
    paths.push(std::env::var_os("PATH").unwrap());

    client
        .cmd()
        .current_dir(root)
        .env("PATH", paths)
        .envs(client_side.then_some(("SCCACHE_CLIENT_SIDE", "1")))
        .arg("rustc")
        .arg("RUST_FILE.rs")
        .arg("--crate-name=sccache_rustc_tests")
        .arg("--crate-type=lib")
        .arg("--emit=link")
        .arg("--out-dir")
        .arg(root)
        .assert()
        .success()
        .get_output()
        .clone()
}

/// Copy the test crate to `name` under the test tempdir
/// and build it there with its own target directory.
///
/// Returns the checkout's target directory.
fn build_checkout(test_info: &CargoTest, name: &str) -> Result<PathBuf> {
    let test_dir = tests_dir().join("test-crate");
    let checkout = test_info.tempdir.path().join(name);
    fs::create_dir_all(checkout.join("src"))?;
    for file in ["Cargo.toml", "Cargo.lock", "src/lib.rs", "src/bin.rs"] {
        fs::copy(test_dir.join(file), checkout.join(file))?;
    }
    cargo_build(test_info, &checkout)
}

/// Build the crate in `checkout` with its own target directory.
///
/// Returns the checkout's target directory.
fn cargo_build(test_info: &CargoTest, checkout: &Path) -> Result<PathBuf> {
    cargo_build_with_env(test_info, checkout, &[])
}

fn cargo_build_with_env(
    test_info: &CargoTest,
    checkout: &Path,
    env: &[(&str, &OsStr)],
) -> Result<PathBuf> {
    let target_dir = checkout.join("target");
    test_info
        .cargo()
        // `--target-dir` rather than `CARGO_TARGET_DIR`,
        // since cargo forwards `CARGO_*` to rustc and sccache hashes them.
        .args(["build", "--color=never", "--target-dir"])
        .arg(&target_dir)
        .env_remove("CARGO_TARGET_DIR")
        .env("CARGO_BUILD_BUILD_DIR", &target_dir)
        .envs(env.iter().copied())
        .current_dir(checkout)
        .assert()
        .try_success()?;
    Ok(target_dir)
}

/// Read the dep-info file cargo keeps for the crate `name` under `target_dir`.
fn read_dep_info(target_dir: &Path, name: &str) -> Result<String> {
    /// Search rather than assume `target/debug/deps`,
    /// since cargo changed the build-dir layout in rust-lang/cargo#15010.
    fn collect(dir: &Path, prefix: &str, found: &mut Vec<PathBuf>) -> Result<()> {
        for entry in fs::read_dir(dir)? {
            let path = entry?.path();
            if path.is_dir() {
                collect(&path, prefix, found)?;
            } else if path.extension().is_some_and(|e| e == "d")
                && path
                    .file_name()
                    .is_some_and(|n| n.to_string_lossy().starts_with(prefix))
            {
                found.push(path);
            }
        }
        Ok(())
    }

    let mut found = Vec::new();
    collect(target_dir, &format!("{name}-"), &mut found)?;
    found.sort();

    // One profile and no `--target`, so the crate is built exactly once.
    match found.as_slice() {
        [dep_info] => Ok(fs::read_to_string(dep_info)?),
        [] => bail!("no {name} dep-info file under {}", target_dir.display()),
        _ => bail!(
            "several {name} dep-info files under {}: {found:?}",
            target_dir.display()
        ),
    }
}

/// The same dependency built from two checkouts, the second one being a cache hit.
/// Whose paths does the second checkout's dep-info name? (mozilla/sccache#984)
#[test]
fn test_rust_cargo_dep_info_from_other_checkout() -> Result<()> {
    let test_info = CargoTest::new();

    let target_a = build_checkout(&test_info, "a")?;
    let target_b = build_checkout(&test_info, "b")?;

    // Only `itoa` is shared;
    // the crate's own lib and bin are keyed on their differing cwd.
    test_info
        .show_stats()?
        .try_stdout(
            predicates::str::contains(
                r#""cache_hits":{"counts":{"Rust":1},"adv_counts":{"rust":1}}"#,
            )
            .from_utf8(),
        )?
        .try_success()?;

    let dep_info = read_dep_info(&target_b, "itoa")?;
    assert!(
        !dep_info.contains(target_a.to_str().unwrap()),
        "dep-info names checkout a:\n{dep_info}"
    );
    assert!(
        dep_info.contains(target_b.to_str().unwrap()),
        "dep-info does not name checkout b:\n{dep_info}"
    );
    Ok(())
}

/// Write a crate to `checkout` whose path dependency includes build script output,
/// so the checkout's path reaches both crates' keys through the cwd,
/// `CARGO_MANIFEST_DIR` and the dependency's `OUT_DIR` env-dep.
fn write_out_dir_crate(checkout: &Path) -> Result<()> {
    let package = |name: &str| {
        format!("[package]\nname = \"{name}\"\nversion = \"0.1.0\"\nedition = \"2021\"\n")
    };
    fs::create_dir_all(checkout.join("src"))?;
    fs::create_dir_all(checkout.join("dep/src"))?;
    fs::write(
        checkout.join("Cargo.toml"),
        package("out-dir-test") + "\n[dependencies]\ndep = { path = \"dep\" }\n",
    )?;
    fs::write(
        checkout.join("src/lib.rs"),
        "pub fn answer() -> u32 { dep::ANSWER }\n",
    )?;
    fs::write(checkout.join("dep/Cargo.toml"), package("dep"))?;
    fs::write(
        checkout.join("dep/build.rs"),
        r#"fn main() {
    let out = std::path::PathBuf::from(std::env::var_os("OUT_DIR").unwrap());
    std::fs::write(out.join("answer.rs"), "pub const ANSWER: u32 = 42;").unwrap();
}
"#,
    )?;
    fs::write(
        checkout.join("dep/src/lib.rs"),
        "include!(concat!(env!(\"OUT_DIR\"), \"/answer.rs\"));\n",
    )?;
    Ok(())
}

/// The test's tempdir by its real path, which is how cargo names it in `CARGO_MANIFEST_DIR`
/// and `[env]` paths; on macOS the tempdir is under a symlink to /private.
fn real_tempdir(test_info: &CargoTest) -> Result<PathBuf> {
    Ok(dunce::canonicalize(test_info.tempdir.path())?)
}

/// A crate and its path dependency, built from two checkouts listed in `SCCACHE_BASEDIRS`,
/// hit in the second one, whose dep-info still names its own files.
#[test]
fn test_rust_cargo_basedirs_other_checkout() -> Result<()> {
    let mut test_info = CargoTest::new();
    let tempdir = real_tempdir(&test_info)?;
    let [a, b] = ["a", "b"].map(|name| tempdir.join(name));
    let basedirs = std::env::join_paths([&a, &b])?;

    test_info.restart_with_env(&[("SCCACHE_BASEDIRS", &basedirs)]);

    write_out_dir_crate(&a)?;
    cargo_build(&test_info, &a)?;

    test_info.client.zero_stats();

    write_out_dir_crate(&b)?;
    let target_b = cargo_build(&test_info, &b)?;

    test_info
        .show_stats()?
        .try_stdout(
            predicates::str::contains(
                r#""cache_hits":{"counts":{"Rust":2},"adv_counts":{"rust":2}}"#,
            )
            .from_utf8(),
        )?
        .try_stdout(
            predicates::str::contains(r#""cache_misses":{"counts":{},"adv_counts":{}}"#)
                .from_utf8(),
        )?
        .try_success()?;

    let dep_info = read_dep_info(&target_b, "dep")?;
    assert!(
        !dep_info.contains(a.to_str().unwrap()),
        "dep-info names checkout a:\n{dep_info}"
    );
    assert!(
        dep_info.contains(b.to_str().unwrap()),
        "dep-info does not name checkout b:\n{dep_info}"
    );

    Ok(())
}

/// `SCCACHE_BASEDIRS` set for each build rather than for the server: each checkout
/// names only its own root and the second one still hits.
#[test]
fn test_rust_cargo_basedirs_from_compile_env() -> Result<()> {
    let test_info = CargoTest::new();
    let tempdir = real_tempdir(&test_info)?;
    let [a, b] = ["a", "b"].map(|name| tempdir.join(name));

    write_out_dir_crate(&a)?;
    cargo_build_with_env(&test_info, &a, &[("SCCACHE_BASEDIRS", a.as_os_str())])?;
    test_info.client.zero_stats();
    write_out_dir_crate(&b)?;
    cargo_build_with_env(&test_info, &b, &[("SCCACHE_BASEDIRS", b.as_os_str())])?;

    test_info
        .show_stats()?
        .try_stdout(
            predicates::str::contains(
                r#""cache_hits":{"counts":{"Rust":2},"adv_counts":{"rust":2}}"#,
            )
            .from_utf8(),
        )?
        .try_stdout(
            predicates::str::contains(r#""cache_misses":{"counts":{},"adv_counts":{}}"#)
                .from_utf8(),
        )?
        .try_success()?;

    Ok(())
}

/// Test that without `SCCACHE_ALLOW_INCREMENTAL`, enabling cargo's incremental
/// compilation still makes sccache refuse to run.
#[test]
fn test_rust_cargo_incremental_refused_by_default() -> Result<()> {
    let test_info = CargoTest::new();
    // Clean before setting the env var below: the refusal fires on any rustc
    // invocation, including the `rustc -vV` probe `cargo clean` makes.
    test_info.clean()?;

    test_info
        .cargo()
        .args(["build", "--color=never"])
        .env("CARGO_INCREMENTAL", "1")
        // Explicitly off, so the default is still tested on a machine that opted
        // in globally (`.env_remove` cannot undo cargo's `[env]` table).
        .env("SCCACHE_ALLOW_INCREMENTAL", "0")
        .assert()
        .try_stderr(predicates::str::contains("incremental compilation is prohibited").from_utf8())?
        .try_failure()?;

    Ok(())
}

/// Builds with `CARGO_INCREMENTAL=1` twice, each from a clean target, and returns whether
/// rustc left an incremental session for the workspace lib after each build.
fn build_incremental_twice(test_info: &CargoTest, allow: &str) -> Result<[bool; 2]> {
    let incremental_dir = test_info.tempdir.path().join("cargo/debug/incremental");
    let mut sessions = [false; 2];
    for session in &mut sessions {
        test_info.clean()?;
        test_info
            .cargo()
            .args(["build", "--color=never"])
            .env("CARGO_INCREMENTAL", "1")
            .env("SCCACHE_ALLOW_INCREMENTAL", allow)
            .assert()
            .try_success()?;
        *session = std::fs::read_dir(&incremental_dir).is_ok_and(|dir| {
            dir.filter_map(|e| e.ok())
                .any(|e| e.file_name().to_string_lossy().starts_with("mylib"))
        });
    }
    Ok(sessions)
}

/// Test that with `SCCACHE_ALLOW_INCREMENTAL` an incremental build succeeds and
/// splits per invocation: the workspace crates cargo hands `-C incremental=`
/// bypass the cache, while its registry dependencies keep hitting it.
#[test]
fn test_rust_cargo_incremental_allowed_deps_cached() -> Result<()> {
    let test_info = CargoTest::new();

    // The workspace lib really went through rustc's incremental machinery.
    assert_eq!(build_incremental_twice(&test_info, "1")?, [true, true]);

    test_info
        .show_stats()?
        // itoa: one miss (first build), one hit (second build).
        .try_stdout(predicates::str::contains(r#""cache_hits":{"counts":{"Rust":1}"#).from_utf8())?
        .try_stdout(
            predicates::str::contains(
                r#""cache_misses":{"counts":{"Rust":1},"adv_counts":{"rust":1}}"#,
            )
            .from_utf8(),
        )?
        // The workspace lib bypassed the cache in both builds. `mybin` is rejected
        // on `--crate-type bin` first, which cargo passes ahead of the flag.
        .try_stdout(predicates::str::contains(r#""incremental":2"#).from_utf8())?
        .try_success()?;

    Ok(())
}

/// Test that with `SCCACHE_ALLOW_INCREMENTAL=cache` the workspace crates cargo hands
/// `-C incremental=` are cached too.
#[test]
fn test_rust_cargo_incremental_cached() -> Result<()> {
    let test_info = CargoTest::new();

    // Only the first build ran rustc on the workspace lib; the second hit the cache.
    assert_eq!(build_incremental_twice(&test_info, "cache")?, [true, false]);

    test_info
        .show_stats()?
        // itoa and mylib: a miss each in the first build, a hit each in the second.
        .try_stdout(predicates::str::contains(r#""cache_hits":{"counts":{"Rust":2}"#).from_utf8())?
        .try_stdout(
            predicates::str::contains(
                r#""cache_misses":{"counts":{"Rust":2},"adv_counts":{"rust":2}}"#,
            )
            .from_utf8(),
        )?
        .try_stdout(
            predicates::str::contains(r#""incremental":"#)
                .not()
                .from_utf8(),
        )?
        .try_success()?;

    Ok(())
}

/// Test that a crate using a proc-macro hits the cache when the proc-macro was built into a
/// different target directory. On macOS the linker writes the proc-macro dylib's own path into
/// it, so hashing the whole file gave every target directory its own key.
#[test]
fn test_rust_cargo_proc_macro_in_another_target_dir() -> Result<()> {
    let test_info = CargoTest::new();
    let root = test_info.tempdir.path();
    let src = root.join("src");
    fs::create_dir_all(src.join("pm/src"))?;
    fs::create_dir_all(src.join("user/src"))?;
    fs::write(
        src.join("Cargo.toml"),
        r#"[workspace]
        members = ["pm", "user"]
        resolver = "2"
        "#,
    )?;
    fs::write(
        src.join("pm/Cargo.toml"),
        r#"[package]
        name = "pm"
        version = "0.1.0"
        edition = "2021"
        [lib]
        proc-macro = true
        "#,
    )?;
    fs::write(
        src.join("pm/src/lib.rs"),
        r#"use proc_macro::TokenStream;
        #[proc_macro]
        pub fn answer(_: TokenStream) -> TokenStream {
            "42".parse().unwrap()
        }
        "#,
    )?;
    fs::write(
        src.join("user/Cargo.toml"),
        r#"[package]
        name = "user"
        version = "0.1.0"
        edition = "2021"
        [dependencies]
        pm = { path = "../pm" }
        "#,
    )?;
    fs::write(
        src.join("user/src/lib.rs"),
        "pub fn answer() -> u32 { pm::answer!() }\n",
    )?;

    for target_dir in ["t1", "target-two"] {
        test_info
            .cargo()
            // The target directory goes on the command line, because sccache hashes every `CARGO_*`
            // variable and an exported CARGO_TARGET_DIR would itself make the keys differ.
            .env_remove("CARGO_TARGET_DIR")
            .args(["build", "--color=never", "--target-dir"])
            .arg(root.join(target_dir))
            .env("CARGO_BUILD_BUILD_DIR", root.join(target_dir))
            .current_dir(&src)
            .assert()
            .try_success()?;
    }

    test_info
        .show_stats()?
        .try_stdout(
            predicates::str::contains(
                r#""cache_hits":{"counts":{"Rust":1},"adv_counts":{"rust":1}}"#,
            )
            .from_utf8(),
        )?
        .try_success()?;
    Ok(())
}
