//! Exercises the `walrus` binary end-to-end so `src/main.rs` (runtime
//! construction + ExitCode mapping) and `cli::run`'s `Cmd` dispatch arms are
//! covered. cargo-llvm-cov merges coverage from spawned instrumented children
//! via LLVM_PROFILE_FILE.

use std::num::NonZeroU64;
use std::path::Path;
use std::process::Command;

use walrus::pg::WAL_FOLDER;
use walrus::pg::backup::{BackupSentinelDto, BackupSentinelDtoV2, sentinel_key};

fn walrus_bin() -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_walrus"));
    // Deterministic regardless of the surrounding CI env: strip every
    // storage selector so the test controls which backend (if any) resolves
    for k in ["WALG_FILE_PREFIX", "WALG_S3_PREFIX", "WALG_GS_PREFIX"] {
        cmd.env_remove(k);
    }
    cmd
}

const BACKUP: &str = "base_000000010000000000000002";

/// Seed a `file://` store with one sentinel (tli 1, seg 2) plus two
/// contiguous WAL segments so the inspect/retention subcommands have data
fn seed_store(dir: &Path) {
    let sentinel = BackupSentinelDtoV2 {
        sentinel: BackupSentinelDto {
            backup_start_lsn: NonZeroU64::new(0x0200_0000),
            backup_finish_lsn: NonZeroU64::new(0x0200_1000),
            pg_version: 160003,
            uncompressed_size: 2048,
            compressed_size: 1024,
            ..Default::default()
        },
        hostname: "h".into(),
        data_dir: "/d".into(),
        ..Default::default()
    };
    let path = dir.join(sentinel_key(BACKUP));
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, serde_json::to_vec(&sentinel).unwrap()).unwrap();

    let wal = dir.join(WAL_FOLDER);
    std::fs::create_dir_all(&wal).unwrap();
    for seg in ["000000010000000000000002", "000000010000000000000003"] {
        std::fs::write(wal.join(seg), b"").unwrap();
    }
}

#[test]
fn success_path_returns_exit_success() {
    let dir = tempfile::tempdir().unwrap();
    // Empty fs prefix: wal-show resolves storage, finds nothing, exits 0
    let status = walrus_bin()
        .env("WALG_FILE_PREFIX", dir.path())
        .arg("wal-show")
        .status()
        .unwrap();
    assert!(status.success(), "wal-show on empty storage should exit 0");
}

#[test]
fn error_path_returns_exit_failure() {
    // No storage configured -> build_storage bails -> ExitCode::FAILURE
    let status = walrus_bin()
        .args(["wal-fetch", "000000010000000000000001", "/dev/null"])
        .status()
        .unwrap();
    assert_eq!(
        status.code(),
        Some(1),
        "no storage is an operational failure"
    );
}

#[test]
fn wal_fetch_miss_exits_74() {
    let dir = tempfile::tempdir().unwrap();
    let dst = dir.path().join("dst");
    let status = walrus_bin()
        .env("WALG_FILE_PREFIX", dir.path())
        .args(["wal-fetch", "000000010000000000000001"])
        .arg(&dst)
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(74));
}

#[test]
fn dispatch_inspect_and_retention_subcommands() {
    let dir = tempfile::tempdir().unwrap();
    seed_store(dir.path());
    let run = |args: &[&str]| {
        walrus_bin()
            .env("WALG_FILE_PREFIX", dir.path())
            .args(args)
            .status()
            .unwrap()
    };

    // Each drives a distinct `Cmd` match arm against the seeded file:// store;
    // delete modes default to dry-run (no --confirm) so they only plan
    for args in [
        vec!["wal-show", "--json"],
        vec!["wal-verify", "all"],
        vec!["wal-verify", "integrity", "--json"],
        vec!["wal-verify", "timeline"],
        vec!["backup-list"],
        vec!["backup-list", "--json"],
        vec!["backup-show", BACKUP],
        vec!["backup-show", "LATEST", "--json"],
        vec!["delete", "before", BACKUP],
        vec!["delete", "retain", "1"],
        vec!["delete", "everything"],
        vec!["delete", "garbage"],
        vec!["delete", "target", BACKUP],
    ] {
        assert!(run(&args).success(), "expected exit 0 for {args:?}");
    }
}

#[test]
fn dispatch_wal_and_copy_subcommands() {
    let dir = tempfile::tempdir().unwrap();
    let store = dir.path().join("store");
    std::fs::create_dir_all(&store).unwrap();
    let run = |args: &[&str]| {
        walrus_bin()
            .env("WALG_FILE_PREFIX", &store)
            .args(args)
            .status()
            .unwrap()
    };

    // wal-push a full-size segment, then wal-fetch it back byte-for-byte
    let stage = dir.path().join("stage");
    std::fs::create_dir_all(&stage).unwrap();
    let seg = "000000010000000000000005";
    let seg_path = stage.join(seg);
    std::fs::write(&seg_path, vec![0x5au8; 16 * 1024 * 1024]).unwrap();
    assert!(
        run(&["wal-push", seg_path.to_str().unwrap()]).success(),
        "wal-push"
    );

    let fetched = dir.path().join("fetched");
    assert!(
        run(&["wal-fetch", seg, fetched.to_str().unwrap()]).success(),
        "wal-fetch"
    );
    assert_eq!(std::fs::read(&fetched).unwrap().len(), 16 * 1024 * 1024);

    // wal-prefetch walks forward from a seed, staging what exists
    let pg_wal = dir.path().join("pg_wal");
    std::fs::create_dir_all(&pg_wal).unwrap();
    assert!(
        run(&[
            "wal-prefetch",
            "000000010000000000000004",
            pg_wal.to_str().unwrap(),
            "--count",
            "2",
        ])
        .success(),
        "wal-prefetch"
    );

    // wal-restore fills gaps into a local dir
    let restore = dir.path().join("wal_restore");
    std::fs::create_dir_all(&restore).unwrap();
    assert!(
        run(&["wal-restore", restore.to_str().unwrap()]).success(),
        "wal-restore"
    );

    // copy --all to a second file:// prefix (seed a backup sentinel first)
    seed_store(&store);
    let to = format!("file://{}", dir.path().join("copydst").display());
    assert!(run(&["copy", "--all", "--to", &to]).success(), "copy --all");

    // backup-fetch by name resolves LATEST, then fails on a sentinel-only
    // backup (no tar parts) — exercises the name-resolution dispatch arm
    let bf = dir.path().join("bf");
    assert!(
        !run(&["backup-fetch", bf.to_str().unwrap(), "LATEST"]).success(),
        "backup-fetch LATEST should reach handle and fail without tar parts"
    );
}

#[test]
fn dispatch_backup_mark_roundtrip() {
    let dir = tempfile::tempdir().unwrap();
    seed_store(dir.path());
    let run = |args: &[&str]| {
        walrus_bin()
            .env("WALG_FILE_PREFIX", dir.path())
            .args(args)
            .status()
            .unwrap()
    };
    // default marks permanent, --impermanent flips it back; both exercise the
    // BackupMark arm + sentinel rewrite
    assert!(run(&["backup-mark", BACKUP]).success());
    assert!(run(&["backup-mark", BACKUP, "--impermanent"]).success());
}

#[test]
fn dispatch_bail_arms_return_failure() {
    let dir = tempfile::tempdir().unwrap();
    seed_store(dir.path());
    // PG commands fail fast on a missing socket dir instead of reaching a server
    let fail = |args: &[&str]| {
        !walrus_bin()
            .env("WALG_FILE_PREFIX", dir.path())
            .env("PGHOST", dir.path().join("nosock"))
            .env_remove("PGHOSTADDR")
            .args(args)
            .status()
            .unwrap()
            .success()
    };

    let dst = dir.path().join("dst");
    let dst = dst.to_str().unwrap();
    // backup-fetch with neither name nor --target-user-data
    assert!(fail(&["backup-fetch", dst]));
    // backup-mark with neither name nor --target-user-data
    assert!(fail(&["backup-mark"]));
    // delete target with neither name nor --target-user-data
    assert!(fail(&["delete", "target"]));
    // `delete before FULL` is explicitly unsupported
    assert!(fail(&["delete", "before", "FULL", "x"]));
    // --user-data invalid JSON bails before any PG connection
    assert!(fail(&["backup-push", "--user-data", "{not json"]));
    assert!(fail(&["backup-push", "--tar-size-threshold", "1", dst]));
    assert!(fail(&["wal-receive", dst]));

    // no sentinel carries this user data; naming a backup too is ambiguous
    let ud = r#"{"k":1}"#;
    for args in [
        vec!["backup-fetch", dst, "--target-user-data", ud],
        vec!["backup-mark", "--target-user-data", ud],
        vec!["delete", "target", "--target-user-data", ud],
        vec!["delete", "target", BACKUP, "--target-user-data", ud],
        vec!["delete", "retain", "many"],
    ] {
        assert!(fail(&args), "expected failure for {args:?}");
    }

    // env user data plus a name is ambiguous
    let both = walrus_bin()
        .env("WALG_FILE_PREFIX", dir.path())
        .env("WALG_FETCH_TARGET_USER_DATA", ud)
        .args(["backup-fetch", dst, BACKUP])
        .status()
        .unwrap();
    assert!(!both.success());

    assert!(fail(&["daemon"]));
    // socket path is a directory: stale-socket removal fails, serve returns
    assert!(fail(&["daemon", dir.path().to_str().unwrap()]));
}

#[test]
fn config_file_feeds_worker_threads() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("walg.env");
    let store = dir.path().join("store");
    std::fs::write(
        &config,
        format!("WALG_THREADS=2\nWALG_FILE_PREFIX={}\n", store.display()),
    )
    .unwrap();
    let status = walrus_bin()
        .env_remove("WALG_THREADS")
        .arg("--config")
        .arg(&config)
        .arg("wal-show")
        .status()
        .unwrap();
    assert!(status.success());
}

#[test]
fn dispatch_st_subcommands() {
    use std::io::Write;
    use std::process::{Output, Stdio};

    let dir = tempfile::tempdir().unwrap();
    let store = dir.path().join("store");
    let st = |args: &[&str], stdin: &[u8]| -> Output {
        let mut child = walrus_bin()
            .env("WALG_FILE_PREFIX", &store)
            .arg("st")
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        child.stdin.take().unwrap().write_all(stdin).unwrap();
        child.wait_with_output().unwrap()
    };
    let ok = |args: &[&str]| {
        let out = st(args, b"");
        assert!(out.status.success(), "st {args:?} failed");
        String::from_utf8(out.stdout).unwrap()
    };

    let local = dir.path().join("local");
    std::fs::write(&local, b"hello").unwrap();
    let local = local.to_str().unwrap();
    ok(&["put", local, "obj", "--no-compress"]);
    ok(&["put", local, "dir/x", "--no-compress"]);
    let piped = st(
        &["put", "--read-stdin", "piped.raw", "--no-compress"],
        b"stdin!",
    );
    assert!(piped.status.success(), "put --read-stdin failed");
    // put arg shapes wal-g RangeArgs(1,2) rejects
    assert!(!st(&["put", "obj"], b"").status.success());
    assert!(!st(&["put", "--read-stdin"], b"").status.success());

    assert_eq!(ok(&["cat", "obj"]), "hello");
    assert_eq!(ok(&["cat", "piped.raw", "--decompress"]), "stdin!");
    assert_eq!(ok(&["--glob", "cat", "o*"]), "hello");
    let got = dir.path().join("got");
    ok(&["get", "dir/x", got.to_str().unwrap()]);
    assert_eq!(std::fs::read(&got).unwrap(), b"hello");

    let flat = ok(&["ls"]);
    assert!(flat.contains("dir\t0\t\tdir/\n"), "{flat}");
    assert!(flat.contains("\tobj\n"), "{flat}");
    assert!(ok(&["ls", "-r"]).contains("\tdir/x\n"));
    assert!(ok(&["--glob", "ls", "d*"]).starts_with("dir/:\n"));

    ok(&["check", "read", "obj"]);
    ok(&["check", "write"]);
    let to = format!("file://{}", dir.path().join("copy").display());
    ok(&["copy", "--to", &to]);
    assert_eq!(
        std::fs::read(dir.path().join("copy/piped.raw")).unwrap(),
        b"stdin!"
    );

    ok(&["rm", "obj"]);
    ok(&["--glob", "rm", "d*"]);
    assert!(!st(&["rm", "obj"], b"").status.success());
}
