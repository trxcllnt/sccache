use crate::dist::{ProcessOutput, Toolchain};
use crate::util::Digest;

fn roundtrip(archive_id: &str) -> bincode::Result<Toolchain> {
    let tc = Toolchain {
        archive_id: archive_id.to_owned(),
    };
    bincode::deserialize(&bincode::serialize(&tc).unwrap())
}

#[test]
fn test_toolchain_archive_id_digest_accepted() {
    let archive_id = Digest::new()
        .with_reader_sync(&b"toolchain archive"[..])
        .unwrap()
        .finish();
    assert_eq!(roundtrip(&archive_id).unwrap().archive_id, archive_id);
    assert_eq!(
        roundtrip(&archive_id.to_uppercase()).unwrap().archive_id,
        archive_id
    );
}

#[test]
fn test_toolchain_archive_id_non_digest_rejected() {
    let digest = Digest::new()
        .with_reader_sync(&b"toolchain archive"[..])
        .unwrap()
        .finish();
    for archive_id in [
        "",
        "a",
        "/tmp/toolchain",
        "../toolchain",
        &digest[1..],
        &format!("{digest}0"),
        &format!("/{}", &digest[1..]),
    ] {
        assert!(roundtrip(archive_id).is_err(), "accepted {archive_id:?}");
    }
}

#[test]
fn test_process_output_exit_code_is_kept() {
    let output = ProcessOutput::new(1, b"out".to_vec(), b"err".to_vec());
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(output.stdout, b"out");
    assert_eq!(output.stderr, b"err");
    assert_eq!(output.status.signal(), None);
}

// A remote compile that fails with an exit code reached the client as "killed by signal <code>".
#[cfg(unix)]
#[test]
fn test_process_output_roundtrip_is_not_a_signal() {
    for code in [0, 1, 2, 127] {
        let output = ProcessOutput {
            status: crate::util::exit_status_from_code(code).into(),
            stdout: vec![],
            stderr: vec![],
        };
        assert_eq!(output.status.code(), Some(code as i64), "exit code {code}");
        assert_eq!(output.status.signal(), None, "exit code {code}");
    }
}
