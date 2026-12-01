use std::fs;
use std::io::Write as _;
use std::sync::{Arc, Barrier};

use super::super::{
    check_no_legacy_db, DurableState, LocalStateV1, CURRENT_SCHEMA_VERSION, MAX_LOCAL_STATE_BYTES,
    MAX_LOCAL_STATE_RECORDS,
};
use super::cache_entry;

#[test]
fn legacy_db_guard_blocks_when_db_exists_without_json() {
    let dir = tempfile::tempdir().expect("create temp dir");
    fs::write(dir.path().join("local_cache.db"), b"legacy").expect("write legacy db");

    let error = check_no_legacy_db(dir.path()).expect_err("legacy database should block");

    assert!(error.to_string().contains("feanorfs migrate"));
}

#[test]
fn legacy_db_guard_rejects_when_db_exists_with_json() {
    let dir = tempfile::tempdir().expect("create temp dir");
    fs::write(dir.path().join("local_cache.db"), b"legacy").expect("write legacy db");
    fs::write(dir.path().join("local_state.json"), b"{}").expect("write state");

    let error = check_no_legacy_db(dir.path()).expect_err("legacy database should block");

    assert!(error.to_string().contains("feanorfs migrate"));
}

#[test]
fn legacy_db_guard_allows_when_neither_exist() {
    let dir = tempfile::tempdir().expect("create temp dir");
    assert!(check_no_legacy_db(dir.path()).is_ok());
}

#[test]
fn durable_state_open_initializes_empty() {
    let dir = tempfile::tempdir().expect("create temp dir");

    let state_store = DurableState::new(dir.path()).expect("open durable state");

    assert!(state_store.state_path().exists());
    assert!(state_store.lock_path().exists());
    let content = fs::read_to_string(state_store.state_path()).expect("read state");
    let state = LocalStateV1::from_json(&content).expect("parse state");
    assert_eq!(state.schema_version, CURRENT_SCHEMA_VERSION);
    assert!(state.local_files.is_empty());
}

#[test]
fn durable_state_reopen_preserves_data() {
    let dir = tempfile::tempdir().expect("create temp dir");
    let first = DurableState::new(dir.path()).expect("open durable state");
    first
        .with_write(|state| {
            state
                .local_files
                .insert("a.txt".into(), cache_entry("a", 42));
            Ok(())
        })
        .expect("write entry");

    let second = DurableState::new(dir.path()).expect("reopen durable state");
    let entries = second
        .with_read(|state| Ok(state.local_files.clone()))
        .expect("read back");

    assert_eq!(entries.len(), 1);
    assert_eq!(entries.get("a.txt").expect("entry").size, 42);
}

#[test]
fn durable_state_streaming_bytes_match_canonical_serialization() {
    let dir = tempfile::tempdir().expect("create temp dir");
    let state_store = DurableState::new(dir.path()).expect("open durable state");
    state_store
        .with_write(|state| {
            state
                .local_files
                .insert("a.txt".into(), cache_entry("a", 42));
            Ok(())
        })
        .expect("write entry");

    let expected = state_store
        .with_read(LocalStateV1::to_json)
        .expect("serialize canonical state");
    let persisted = fs::read_to_string(state_store.state_path()).expect("read persisted state");

    assert_eq!(persisted, expected);
}

#[test]
fn durable_state_streaming_overflow_preserves_destination_and_temp_cleanup() {
    let dir = tempfile::tempdir().expect("create temp dir");
    let state_store = DurableState::new(dir.path()).expect("open durable state");
    let destination = state_store.state_path();
    let original = fs::read(destination).expect("read initial state");
    let temporary_files_before = temporary_state_files(dir.path());

    let error = state_store
        .with_write_limit_for_test(16, |state| {
            state
                .local_files
                .insert("a.txt".into(), cache_entry("a", 42));
            Ok(())
        })
        .expect_err("bounded streaming write should fail");

    assert!(error.to_string().contains("exceeds"));
    assert_eq!(fs::read(destination).expect("read destination"), original);
    assert_eq!(temporary_state_files(dir.path()), temporary_files_before);
}

#[test]
#[ignore = "manual 100k-entry streaming local-state persistence profile"]
fn local_state_persistence_profile_100k() {
    let dir = tempfile::tempdir().expect("create temp dir");
    let state_store = DurableState::new(dir.path()).expect("open durable state");

    let started = std::time::Instant::now();
    state_store
        .with_write(|state| {
            for index in 0..100_000 {
                let path = format!("src/file_{index:06}.txt");
                state
                    .local_files
                    .insert(path, cache_entry(&format!("entry-{index:06}"), index));
            }
            Ok(())
        })
        .expect("persist large local state");
    let elapsed = started.elapsed();
    let bytes = fs::metadata(state_store.state_path())
        .expect("inspect persisted state")
        .len();

    assert!(bytes > 10_000_000);
    eprintln!("local_state_persistence_profile_100k: elapsed={elapsed:.2?} bytes={bytes}");
}

#[test]
fn durable_state_read_sees_latest_commit() {
    let dir = tempfile::tempdir().expect("create temp dir");
    let state_store = DurableState::new(dir.path()).expect("open durable state");
    for (path, marker, size) in [("a", "a", 1), ("b", "b", 2)] {
        state_store
            .with_write(|state| {
                state
                    .local_files
                    .insert(path.into(), cache_entry(marker, size));
                Ok(())
            })
            .expect("write entry");
    }

    let entries = state_store
        .with_read(|state| Ok(state.local_files.clone()))
        .expect("read entries");

    assert_eq!(entries.len(), 2);
}

#[test]
fn durable_state_rejects_oversized_json_before_reading_it() {
    let dir = tempfile::tempdir().expect("create temp dir");
    let file = fs::File::create(dir.path().join("local_state.json")).expect("create sparse state");
    file.set_len((MAX_LOCAL_STATE_BYTES + 1) as u64)
        .expect("size sparse state");
    fs::write(dir.path().join("local_state.lock"), b"").expect("create lock");

    let error = DurableState::new(dir.path()).expect_err("oversized state should fail");
    assert!(error.to_string().contains("exceeds"));
}

#[test]
fn durable_state_new_validates_malformed_state() {
    let dir = tempfile::tempdir().expect("create temp dir");
    fs::write(dir.path().join("local_state.json"), b"not json").expect("write malformed");
    fs::write(dir.path().join("local_state.lock"), b"").expect("create lock");

    let error = DurableState::new(dir.path()).expect_err("malformed state should fail");

    assert!(error.to_string().contains("parse local state JSON"));
}

#[test]
fn durable_state_new_rejects_future_schema() {
    let dir = tempfile::tempdir().expect("create temp dir");
    fs::write(
        dir.path().join("local_state.json"),
        r#"{"schema_version": 99, "local_files": {}}"#,
    )
    .expect("write future state");
    fs::write(dir.path().join("local_state.lock"), b"").expect("create lock");

    let error = DurableState::new(dir.path()).expect_err("future schema should fail");

    assert!(error.to_string().contains("newer than supported"));
}

#[test]
fn durable_state_concurrent_first_opens_preserve_data() {
    let dir = tempfile::tempdir().expect("create temp dir");
    let directory = dir.path().to_path_buf();
    let barrier = Arc::new(Barrier::new(2));
    let written = Arc::new(std::sync::atomic::AtomicBool::new(false));

    let first_barrier = Arc::clone(&barrier);
    let first_written = Arc::clone(&written);
    let first_directory = directory.clone();
    let first = std::thread::spawn(move || {
        let state_store = DurableState::new(&first_directory).expect("open first");
        state_store
            .with_write(|state| {
                state
                    .local_files
                    .insert("thread1.txt".into(), cache_entry("thread1", 1));
                Ok(())
            })
            .expect("write first entry");
        first_written.store(true, std::sync::atomic::Ordering::SeqCst);
        first_barrier.wait();
        first_barrier.wait();
        let entries = state_store
            .with_read(|state| Ok(state.local_files.clone()))
            .expect("read after second open");
        assert!(entries.contains_key("thread1.txt"));
    });

    let second_barrier = Arc::clone(&barrier);
    let second = std::thread::spawn(move || {
        while !written.load(std::sync::atomic::Ordering::SeqCst) {
            std::thread::yield_now();
        }
        second_barrier.wait();
        let state_store = DurableState::new(&directory).expect("open second");
        second_barrier.wait();
        let entries = state_store
            .with_read(|state| Ok(state.local_files.clone()))
            .expect("read from second");
        assert!(entries.contains_key("thread1.txt"));
    });

    first.join().expect("first thread panicked");
    second.join().expect("second thread panicked");
}

#[test]
fn durable_state_read_fails_on_missing_state_file() {
    let dir = tempfile::tempdir().expect("create temp dir");
    let state_store = DurableState::new(dir.path()).expect("open durable state");
    fs::remove_file(state_store.state_path()).expect("delete state file");

    let error = state_store
        .with_read(|_| Ok(()))
        .expect_err("missing state should fail");

    assert!(error.to_string().contains("local_state.json is missing"));
}

#[test]
fn wal_append_replays_to_the_compacted_state() {
    let dir = tempfile::tempdir().expect("create temp dir");
    let state_store = DurableState::new(dir.path()).expect("open durable state");
    state_store
        .append_cache_delta(
            &[
                ("a.txt".into(), cache_entry("a", 1)),
                ("b.txt".into(), cache_entry("b", 2)),
            ],
            &[],
        )
        .expect("append WAL batch");
    assert!(state_store.wal_path().exists());
    assert!(!fs::read_to_string(state_store.state_path())
        .expect("read base")
        .contains("a.txt"));

    let replayed = state_store
        .with_read(LocalStateV1::to_json)
        .expect("replay WAL");
    state_store
        .with_write(|_| Ok(()))
        .expect("compact WAL into JSON");
    assert!(!state_store.wal_path().exists(), "with_write removes WAL");
    let compacted = state_store
        .with_read(LocalStateV1::to_json)
        .expect("read compacted state");

    assert_eq!(replayed, compacted);
}

#[test]
fn wal_ignores_a_torn_trailing_line_and_recovers_on_append() {
    let dir = tempfile::tempdir().expect("create temp dir");
    let state_store = DurableState::new(dir.path()).expect("open durable state");
    state_store
        .append_cache_delta(&[("a.txt".into(), cache_entry("a", 1))], &[])
        .expect("append committed record");
    let mut wal = fs::OpenOptions::new()
        .append(true)
        .open(state_store.wal_path())
        .expect("open WAL for torn record");
    wal.write_all(br#"{"op":"delete_cache","path":"torn"#)
        .expect("write torn record");
    drop(wal);

    let replayed = state_store
        .with_read(|state| Ok(state.local_files.keys().cloned().collect::<Vec<_>>()))
        .expect("torn tail is ignored");
    assert_eq!(replayed, vec!["a.txt".to_string()]);

    state_store
        .append_cache_delta(&[("b.txt".into(), cache_entry("b", 2))], &[])
        .expect("append after torn tail");
    let recovered = state_store
        .with_read(|state| Ok(state.local_files.keys().cloned().collect::<Vec<_>>()))
        .expect("append truncates the torn tail");
    assert_eq!(recovered, vec!["a.txt".to_string(), "b.txt".to_string()]);
}

#[test]
fn wal_malformed_middle_line_fails_closed() {
    let dir = tempfile::tempdir().expect("create temp dir");
    let state_store = DurableState::new(dir.path()).expect("open durable state");
    state_store
        .append_cache_delta(&[("a.txt".into(), cache_entry("a", 1))], &[])
        .expect("append committed record");
    let mut wal = fs::read(state_store.wal_path()).expect("read committed WAL");
    wal.extend_from_slice(b"not json\n");
    fs::write(state_store.wal_path(), wal).expect("write malformed WAL");

    let error = state_store
        .with_read(|_| Ok(()))
        .expect_err("malformed committed line must fail");
    assert!(error.to_string().contains("parse local state WAL"));
    drop(state_store);

    let error = DurableState::new(dir.path()).expect_err("open rejects malformed WAL");
    assert!(error.to_string().contains("parse local state WAL"));
}

#[test]
fn wal_auto_compacts_at_the_byte_threshold() {
    let dir = tempfile::tempdir().expect("create temp dir");
    let state_store = DurableState::new(dir.path()).expect("open durable state");
    let path = "x".repeat(300 * 1024);

    state_store
        .append_cache_delta(&[(path.clone(), cache_entry("large", 1))], &[])
        .expect("append large record");

    assert!(
        !state_store.wal_path().exists(),
        "byte threshold must compact the WAL into JSON"
    );
    let entries = state_store
        .with_read(|state| Ok(state.local_files.clone()))
        .expect("read compacted state");
    assert!(entries.contains_key(&path));
}

#[test]
fn wal_auto_compacts_at_the_record_threshold() {
    let dir = tempfile::tempdir().expect("create temp dir");
    let state_store = DurableState::new(dir.path()).expect("open durable state");
    for index in 0..511 {
        state_store
            .append_cache_delta(
                &[(format!("file_{index:03}.txt"), cache_entry("r", index))],
                &[],
            )
            .expect("append below the record threshold");
    }
    assert!(
        state_store.wal_path().exists(),
        "WAL stays below 512 records"
    );

    state_store
        .append_cache_delta(&[("file_511.txt".into(), cache_entry("r", 511))], &[])
        .expect("append at the record threshold");

    assert!(
        !state_store.wal_path().exists(),
        "record threshold must compact the WAL into JSON"
    );
    let entries = state_store
        .with_read(|state| Ok(state.local_files.clone()))
        .expect("read compacted state");
    assert_eq!(entries.len(), 512);
}

#[test]
fn wal_rejects_an_oversized_file_before_reading_it() {
    let dir = tempfile::tempdir().expect("create temp dir");
    let state_store = DurableState::new(dir.path()).expect("open durable state");
    let file = fs::File::create(state_store.wal_path()).expect("create sparse WAL");
    file.set_len((MAX_LOCAL_STATE_BYTES + 1) as u64)
        .expect("size sparse WAL");
    drop(state_store);

    let error = DurableState::new(dir.path()).expect_err("oversized WAL should fail");
    assert!(error.to_string().contains("local_state.wal exceeds"));
}

#[test]
fn wal_rejects_more_than_the_record_bound() {
    let dir = tempfile::tempdir().expect("create temp dir");
    let state_store = DurableState::new(dir.path()).expect("open durable state");
    let base_hash =
        feanorfs_common::hash_bytes(&fs::read(state_store.state_path()).expect("read base state"));
    let line = format!(
        "{{\"base_hash\":\"{base_hash}\",\"op\":{{\"op\":\"delete_cache\",\"path\":\"\"}}}}\n"
    );
    let mut wal = String::with_capacity((MAX_LOCAL_STATE_RECORDS + 1) * line.len());
    for _ in 0..=MAX_LOCAL_STATE_RECORDS {
        wal.push_str(&line);
    }
    fs::write(state_store.wal_path(), wal).expect("write oversized record count");
    drop(state_store);

    let error = DurableState::new(dir.path()).expect_err("record bound should fail");
    assert!(error.to_string().contains("too many records"));
}

#[test]
fn stale_wal_after_compaction_does_not_roll_back_writes() {
    let dir = tempfile::tempdir().expect("create temp dir");
    let state_store = DurableState::new(dir.path()).expect("open durable state");
    state_store
        .append_cache_delta(&[("shared.txt".into(), cache_entry("old", 1))], &[])
        .expect("append old WAL value");
    let stale_wal = fs::read(state_store.wal_path()).expect("capture WAL before compaction");
    state_store
        .with_write(|state| {
            state
                .local_files
                .insert("shared.txt".into(), cache_entry("new", 99));
            state
                .local_files
                .insert("written.txt".into(), cache_entry("written", 2));
            Ok(())
        })
        .expect("compact with a newer mutation");
    assert!(!state_store.wal_path().exists());
    // Simulate a crash between the atomic base rewrite and the WAL unlink.
    fs::write(state_store.wal_path(), &stale_wal).expect("restore pre-unlink WAL");

    let entries = state_store
        .with_read(|state| Ok(state.local_files.clone()))
        .expect("stale WAL is ignored");
    assert_eq!(
        entries.get("shared.txt").expect("shared entry").size,
        99,
        "stale WAL must not restore the old value"
    );
    assert!(entries.contains_key("written.txt"));

    state_store
        .append_cache_delta(&[("new.txt".into(), cache_entry("new", 3))], &[])
        .expect("append replaces the stale WAL");
    let entries = state_store
        .with_read(|state| Ok(state.local_files.clone()))
        .expect("new base generation replays");
    assert_eq!(entries.get("shared.txt").expect("shared entry").size, 99);
    assert!(entries.contains_key("written.txt"));
    assert!(entries.contains_key("new.txt"));
    let base_hash = feanorfs_common::hash_bytes(
        &fs::read(state_store.state_path()).expect("read current base"),
    );
    let wal = fs::read_to_string(state_store.wal_path()).expect("read replaced WAL");
    assert!(
        wal.contains(&base_hash),
        "replacement WAL must bind the current base hash"
    );
}

#[test]
fn wal_ignores_torn_invalid_utf8_tail() {
    let dir = tempfile::tempdir().expect("create temp dir");
    let state_store = DurableState::new(dir.path()).expect("open durable state");
    state_store
        .append_cache_delta(&[("a.txt".into(), cache_entry("a", 1))], &[])
        .expect("append first record");
    state_store
        .append_cache_delta(&[("b.txt".into(), cache_entry("b", 2))], &[])
        .expect("append second record");
    let mut wal = fs::OpenOptions::new()
        .append(true)
        .open(state_store.wal_path())
        .expect("open WAL for torn tail");
    // Truncated 4-byte UTF-8 sequence: invalid on its own and at EOF.
    wal.write_all(&[0xF0, 0x9F, 0x92])
        .expect("write torn invalid UTF-8");
    drop(wal);

    let entries = state_store
        .with_read(|state| Ok(state.local_files.keys().cloned().collect::<Vec<_>>()))
        .expect("torn invalid UTF-8 tail is ignored");
    assert_eq!(entries, vec!["a.txt".to_string(), "b.txt".to_string()]);
}

#[tokio::test]
async fn server_mtime_batch_appends_to_wal_without_rewriting_base() {
    let dir = tempfile::tempdir().expect("create temp dir");
    let db = crate::local::ClientDb::new(dir.path())
        .await
        .expect("open ClientDb");
    db.upsert_cache_entry(&client_entry("a.txt", 3))
        .await
        .expect("seed entry");
    let wal_path = dir.path().join("local_state.wal");
    let base_path = dir.path().join("local_state.json");
    let base_before = fs::read(&base_path).expect("read base before mtime batch");
    let wal_before = fs::metadata(&wal_path).expect("stat WAL before").len();

    db.set_cache_server_mtimes(&[("a.txt".to_string(), 4242), ("missing".to_string(), 7)])
        .await
        .expect("record server mtimes");

    assert_eq!(
        fs::read(&base_path).expect("read base after mtime batch"),
        base_before,
        "server-mtime batches must not rewrite local_state.json"
    );
    let wal = fs::read_to_string(&wal_path).expect("read WAL");
    assert!(
        wal.contains("\"set_server_mtimes\""),
        "the batch must be a WAL record: {wal}"
    );
    assert!(
        u64::try_from(wal.len()).unwrap_or(u64::MAX) > wal_before,
        "the WAL must have grown"
    );
    let entries = db.get_cache_entries().await.expect("read replayed cache");
    assert_eq!(entries.get("a.txt").expect("entry").server_mtime, 4242);
}

#[cfg(unix)]
#[test]
fn repeated_reads_hit_the_in_process_cache() {
    let dir = tempfile::tempdir().expect("create temp dir");
    let state_store = DurableState::new(dir.path()).expect("open durable state");
    state_store
        .with_write(|state| {
            state
                .local_files
                .insert("a.txt".into(), cache_entry("a", 42));
            Ok(())
        })
        .expect("write entry");
    let first = state_store
        .with_read(LocalStateV1::to_json)
        .expect("first read");

    // Corrupt the on-disk base but keep its generation signature. A cached
    // read must still return the exact committed state.
    corrupt_base_preserving_signature(state_store.state_path());

    let second = state_store
        .with_read(LocalStateV1::to_json)
        .expect("cached read");
    assert_eq!(first, second);
    assert!(second.contains("a.txt"));
}

#[test]
fn second_handle_writes_are_observed_by_the_first() {
    let dir = tempfile::tempdir().expect("create temp dir");
    let first = DurableState::new(dir.path()).expect("open first");
    let second = DurableState::new(dir.path()).expect("open second");
    first.with_read(LocalStateV1::to_json).expect("warm first");
    second
        .with_read(LocalStateV1::to_json)
        .expect("warm second");

    second
        .append_cache_delta(&[("wal.txt".into(), cache_entry("w", 1))], &[])
        .expect("append from second");
    assert!(
        first
            .with_read(|state| Ok(state.local_files.contains_key("wal.txt")))
            .expect("first observes the WAL append"),
        "a WAL append from another handle must be visible immediately"
    );

    second
        .with_write(|state| {
            state
                .local_files
                .insert("base.txt".into(), cache_entry("b", 2));
            Ok(())
        })
        .expect("compact from second");
    let keys = first
        .with_read(|state| Ok(state.local_files.keys().cloned().collect::<Vec<_>>()))
        .expect("first observes the base rewrite");
    assert_eq!(keys, vec!["base.txt".to_string(), "wal.txt".to_string()]);
}

#[cfg(unix)]
#[test]
fn incremental_wal_replay_observes_another_handles_append() {
    let dir = tempfile::tempdir().expect("create temp dir");
    let first = DurableState::new(dir.path()).expect("open first");
    let second = DurableState::new(dir.path()).expect("open second");
    second
        .append_cache_delta(&[("seed.txt".into(), cache_entry("seed", 1))], &[])
        .expect("seed WAL");
    assert!(first
        .with_read(|state| Ok(state.local_files.contains_key("seed.txt")))
        .expect("warm first"));
    assert!(second
        .with_read(|state| Ok(state.local_files.contains_key("seed.txt")))
        .expect("warm second"));

    // Corrupt the base while preserving its signature: only the incremental
    // WAL-tail path can still produce the committed state from here.
    corrupt_base_preserving_signature(first.state_path());
    second
        .append_cache_delta(&[("tail.txt".into(), cache_entry("tail", 2))], &[])
        .expect("append tail from second");

    let keys = first
        .with_read(|state| Ok(state.local_files.keys().cloned().collect::<Vec<_>>()))
        .expect("first replays the appended tail");
    assert_eq!(keys, vec!["seed.txt".to_string(), "tail.txt".to_string()]);
}

#[test]
fn wal_without_base_state_fails_closed() {
    let dir = tempfile::tempdir().expect("create temp dir");
    let state_store = DurableState::new(dir.path()).expect("open durable state");
    state_store
        .append_cache_delta(&[("a.txt".into(), cache_entry("a", 1))], &[])
        .expect("append record");
    fs::remove_file(state_store.state_path()).expect("delete base state");
    drop(state_store);

    let error = DurableState::new(dir.path()).expect_err("missing base must fail");
    assert!(error.to_string().contains("local_state.json is missing"));
}

fn client_entry(path: &str, size: u64) -> crate::local::CacheEntry {
    crate::local::CacheEntry {
        path: path.into(),
        plaintext_hash: format!("plaintext-{path}"),
        encrypted_hash: format!("encrypted-{path}"),
        size,
        mtime: i64::try_from(size).unwrap_or(i64::MAX),
        server_mtime: i64::try_from(size).unwrap_or(i64::MAX),
        mode: 0,
        hydrated: true,
        deleted_at: None,
    }
}

#[cfg(unix)]
fn corrupt_base_preserving_signature(path: &std::path::Path) {
    let metadata = fs::metadata(path).expect("stat base state");
    let modified = metadata.modified().expect("read base mtime");
    let len = usize::try_from(metadata.len()).expect("base length");
    // Truncate-and-write keeps the same inode; restoring the mtime keeps the
    // full `FileSig` identical while the bytes stop being valid JSON.
    fs::write(path, vec![b'#'; len]).expect("corrupt base in place");
    let file = fs::OpenOptions::new()
        .write(true)
        .open(path)
        .expect("reopen corrupted base");
    file.set_times(fs::FileTimes::new().set_modified(modified))
        .expect("restore base mtime");
}

fn temporary_state_files(directory: &std::path::Path) -> Vec<std::ffi::OsString> {
    let mut files = fs::read_dir(directory)
        .expect("read state directory")
        .filter_map(|entry| entry.ok())
        .map(|entry| entry.file_name())
        .filter(|name| name.to_string_lossy().starts_with(".local_state.json."))
        .collect::<Vec<_>>();
    files.sort();
    files
}
