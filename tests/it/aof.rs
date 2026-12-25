use std::fmt::Write;
use std::fs;

use redis_rs::{AofWriter, AppendFsync};

#[test]
fn setup_creates_dir_file_and_manifest_when_missing() {
    let tmp = tempfile::tempdir().unwrap();
    let (writer, _) = AofWriter::setup(
        tmp.path(),
        "appendonlydir",
        "appendonly.aof",
        AppendFsync::No,
    )
    .unwrap();
    drop(writer);

    let aof_dir = tmp.path().join("appendonlydir");
    assert!(aof_dir.is_dir());

    let incr = aof_dir.join("appendonly.aof.1.incr.aof");
    assert!(incr.is_file());
    assert_eq!(fs::read(&incr).unwrap(), b"");

    let manifest = aof_dir.join("appendonly.aof.manifest");
    assert_eq!(
        fs::read_to_string(manifest).unwrap(),
        "file appendonly.aof.1.incr.aof seq 1 type i\n"
    );
}

#[test]
fn setup_returns_existing_commands_for_replay() {
    let tmp = tempfile::tempdir().unwrap();
    let aof_dir = tmp.path().join("appendonlydir");
    fs::create_dir_all(&aof_dir).unwrap();

    let random_incr = "abc.1.incr.aof";
    fs::write(
        aof_dir.join(random_incr),
        b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n*2\r\n$4\r\nINCR\r\n$1\r\nk\r\n",
    )
    .unwrap();
    fs::write(
        aof_dir.join("appendonly.aof.manifest"),
        format!("file {random_incr} seq 1 type i\n"),
    )
    .unwrap();

    let (_writer, commands) = AofWriter::setup(
        tmp.path(),
        "appendonlydir",
        "appendonly.aof",
        AppendFsync::No,
    )
    .unwrap();
    assert_eq!(commands.len(), 2);
    assert_eq!(commands[0].name(), b"SET");
    assert_eq!(commands[0].args(), [&b"k"[..], b"v"]);
    assert_eq!(commands[1].name(), b"INCR");
    assert_eq!(commands[1].args(), [&b"k"[..]]);
}

#[test]
fn setup_reads_binary_values_and_ignores_truncated_tail() {
    let tmp = tempfile::tempdir().unwrap();
    let aof_dir = tmp.path().join("appendonlydir");
    fs::create_dir_all(&aof_dir).unwrap();
    fs::write(
        aof_dir.join("appendonly.aof.1.incr.aof"),
        b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$2\r\n\xff\x00\r\n*2\r\n$4\r\nINCR",
    )
    .unwrap();
    fs::write(
        aof_dir.join("appendonly.aof.manifest"),
        "file appendonly.aof.1.incr.aof seq 1 type i\n",
    )
    .unwrap();

    let (writer, commands) = AofWriter::setup(
        tmp.path(),
        "appendonlydir",
        "appendonly.aof",
        AppendFsync::No,
    )
    .unwrap();
    assert_eq!(commands.len(), 1);
    assert_eq!(commands[0].args(), [&b"k"[..], b"\xff\x00"]);

    // The torn tail is cut, so the next command starts a clean frame.
    writer.append(b"*1\r\n$4\r\nPING\r\n");
    drop(writer);
    let (_writer, commands) = AofWriter::setup(
        tmp.path(),
        "appendonlydir",
        "appendonly.aof",
        AppendFsync::No,
    )
    .unwrap();
    assert_eq!(commands.len(), 2);
    assert_eq!(commands[1].name(), b"PING");
}

#[test]
fn setup_reuses_existing_manifest_incr_filename() {
    let tmp = tempfile::tempdir().unwrap();
    let aof_dir = tmp.path().join("appendonlydir");
    fs::create_dir_all(&aof_dir).unwrap();

    let random_incr = "xyz123.1.incr.aof";
    fs::write(aof_dir.join(random_incr), b"").unwrap();
    fs::write(
        aof_dir.join("appendonly.aof.manifest"),
        format!("file {random_incr} seq 1 type i\n"),
    )
    .unwrap();

    let (writer, _) = AofWriter::setup(
        tmp.path(),
        "appendonlydir",
        "appendonly.aof",
        AppendFsync::Always,
    )
    .unwrap();
    writer.append(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n");
    drop(writer);

    let written = fs::read(aof_dir.join(random_incr)).unwrap();
    assert_eq!(
        written,
        b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n".to_vec()
    );
    assert!(!aof_dir.join("appendonly.aof.1.incr.aof").exists());
}

#[test]
fn setup_errors_on_malformed_manifest() {
    let tmp = tempfile::tempdir().unwrap();
    let aof_dir = tmp.path().join("appendonlydir");
    fs::create_dir_all(&aof_dir).unwrap();
    fs::write(
        aof_dir.join("appendonly.aof.manifest"),
        "not a valid manifest line\n",
    )
    .unwrap();

    assert!(AofWriter::setup(
        tmp.path(),
        "appendonlydir",
        "appendonly.aof",
        AppendFsync::No
    )
    .is_err());
}

/// After a base, a missing incr file means lost commands, so it is not
/// recreated empty.
#[test]
fn setup_errors_on_a_missing_incr_after_a_base() {
    let tmp = tempfile::tempdir().unwrap();
    let aof_dir = tmp.path().join("appendonlydir");
    fs::create_dir_all(&aof_dir).unwrap();
    fs::write(aof_dir.join("appendonly.aof.2.base.rdb"), b"").unwrap();
    fs::write(
        aof_dir.join("appendonly.aof.manifest"),
        "file appendonly.aof.2.base.rdb seq 2 type b\n\
         file appendonly.aof.2.incr.aof seq 2 type i\n",
    )
    .unwrap();

    assert!(AofWriter::setup(
        tmp.path(),
        "appendonlydir",
        "appendonly.aof",
        AppendFsync::No
    )
    .is_err());
    assert!(!aof_dir.join("appendonly.aof.2.incr.aof").exists());
}

#[test]
fn append_concatenates_multiple_commands() {
    let tmp = tempfile::tempdir().unwrap();
    let (writer, _) = AofWriter::setup(
        tmp.path(),
        "appendonlydir",
        "appendonly.aof",
        AppendFsync::No,
    )
    .unwrap();

    writer.append(b"*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\n");
    writer.append(b"*2\r\n$4\r\nINCR\r\n$1\r\na\r\n");
    writer.flush().unwrap();
    drop(writer);

    let contents = fs::read(
        tmp.path()
            .join("appendonlydir")
            .join("appendonly.aof.1.incr.aof"),
    )
    .unwrap();
    assert_eq!(
        contents,
        b"*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\n*2\r\n$4\r\nINCR\r\n$1\r\na\r\n".to_vec()
    );
}

#[test]
fn replay_pops_for_blpop_whatever_its_timeout() {
    let tmp = tempfile::tempdir().unwrap();
    let aof_dir = tmp.path().join("appendonlydir");
    fs::create_dir_all(&aof_dir).unwrap();
    let incr = "appendonly.aof.1.incr.aof";
    fs::write(
        aof_dir.join(incr),
        b"*4\r\n$5\r\nRPUSH\r\n$1\r\nl\r\n$1\r\na\r\n$1\r\nb\r\n\
          *3\r\n$5\r\nBLPOP\r\n$1\r\nl\r\n$2\r\n-1\r\n",
    )
    .unwrap();
    fs::write(
        aof_dir.join("appendonly.aof.manifest"),
        format!("file {incr} seq 1 type i\n"),
    )
    .unwrap();

    let (_writer, commands) = AofWriter::setup(
        tmp.path(),
        "appendonlydir",
        "appendonly.aof",
        AppendFsync::No,
    )
    .unwrap();
    let dbs = std::rc::Rc::new(redis_rs::Databases::default());
    redis_rs::AofReplayer::new(std::rc::Rc::clone(&dbs))
        .replay(&commands)
        .unwrap();
    let store = dbs.db(0);
    assert_eq!(&*store.lrange(b"l", 0, -1).unwrap()[0], b"b");
    assert_eq!(store.llen(b"l").unwrap(), 1);
}

#[test]
fn appendfsync_parses_like_redis() {
    assert_eq!(
        "always".parse::<AppendFsync>().unwrap(),
        AppendFsync::Always
    );
    assert_eq!(
        "EverySec".parse::<AppendFsync>().unwrap(),
        AppendFsync::EverySec
    );
    assert_eq!("no".parse::<AppendFsync>().unwrap(), AppendFsync::No);
    assert!("sometimes".parse::<AppendFsync>().is_err());
}

#[test]
fn everysec_appends_through_the_writer() {
    let tmp = tempfile::tempdir().unwrap();
    let (writer, _) = AofWriter::setup(
        tmp.path(),
        "appendonlydir",
        "appendonly.aof",
        AppendFsync::EverySec,
    )
    .unwrap();
    writer.append(b"*1\r\n$4\r\nPING\r\n");
    drop(writer);

    let incr = tmp.path().join("appendonlydir/appendonly.aof.1.incr.aof");
    assert_eq!(fs::read(incr).unwrap(), b"*1\r\n$4\r\nPING\r\n");
}

#[test]
fn replay_skips_a_command_that_fails() {
    let tmp = tempfile::tempdir().unwrap();
    let aof_dir = tmp.path().join("appendonlydir");
    fs::create_dir_all(&aof_dir).unwrap();
    let incr = "appendonly.aof.1.incr.aof";
    fs::write(
        aof_dir.join(incr),
        b"*5\r\n$4\r\nXADD\r\n$1\r\ns\r\n$3\r\n1-1\r\n$1\r\nf\r\n$1\r\nv\r\n\
          *5\r\n$4\r\nXADD\r\n$1\r\ns\r\n$3\r\n0-1\r\n$1\r\nf\r\n$1\r\nv\r\n\
          *3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n",
    )
    .unwrap();
    fs::write(
        aof_dir.join("appendonly.aof.manifest"),
        format!("file {incr} seq 1 type i\n"),
    )
    .unwrap();

    let (_writer, commands) = AofWriter::setup(
        tmp.path(),
        "appendonlydir",
        "appendonly.aof",
        AppendFsync::No,
    )
    .unwrap();
    let dbs = std::rc::Rc::new(redis_rs::Databases::default());
    redis_rs::AofReplayer::new(std::rc::Rc::clone(&dbs))
        .replay(&commands)
        .unwrap();
    let store = dbs.db(0);
    assert_eq!(store.type_(b"k"), "string");
}

#[test]
fn replay_keeps_an_absolute_expiry() {
    let tmp = tempfile::tempdir().unwrap();
    let aof_dir = tmp.path().join("appendonlydir");
    fs::create_dir_all(&aof_dir).unwrap();
    let incr = "appendonly.aof.1.incr.aof";
    fs::write(
        aof_dir.join(incr),
        b"*5\r\n$3\r\nSET\r\n$4\r\npast\r\n$1\r\nv\r\n$4\r\nPXAT\r\n$1\r\n1\r\n\
          *5\r\n$3\r\nSET\r\n$6\r\nfuture\r\n$1\r\nv\r\n$4\r\nPXAT\r\n$13\r\n9999999999999\r\n",
    )
    .unwrap();
    fs::write(
        aof_dir.join("appendonly.aof.manifest"),
        format!("file {incr} seq 1 type i\n"),
    )
    .unwrap();

    let (_writer, commands) = AofWriter::setup(
        tmp.path(),
        "appendonlydir",
        "appendonly.aof",
        AppendFsync::No,
    )
    .unwrap();
    let dbs = std::rc::Rc::new(redis_rs::Databases::default());
    redis_rs::AofReplayer::new(std::rc::Rc::clone(&dbs))
        .replay(&commands)
        .unwrap();
    let store = dbs.db(0);
    let get = |key| store.with_string(key, |v| v.is_some()).unwrap();
    assert!(!get(b"past"));
    assert!(get(b"future"));
}

/// Clients get Redis' strict `LPOP` count and `SET` options, but older
/// versions logged any count `str::parse` accepted and a `SET` with
/// anything after its first option, and replaying those writes must still
/// apply them.
#[test]
fn replay_applies_writes_older_versions_accepted() {
    let tmp = tempfile::tempdir().unwrap();
    let aof_dir = tmp.path().join("appendonlydir");
    fs::create_dir_all(&aof_dir).unwrap();
    let incr = "appendonly.aof.1.incr.aof";
    fs::write(
        aof_dir.join(incr),
        b"*5\r\n$5\r\nRPUSH\r\n$1\r\nl\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n\
          *3\r\n$4\r\nLPOP\r\n$1\r\nl\r\n$2\r\n+1\r\n\
          *3\r\n$4\r\nLPOP\r\n$1\r\nl\r\n$2\r\n01\r\n\
          *6\r\n$3\r\nSET\r\n$1\r\ns\r\n$1\r\nv\r\n$4\r\nPXAT\r\n$13\r\n9999999999999\r\n$4\r\njunk\r\n\
          *7\r\n$3\r\nSET\r\n$1\r\nr\r\n$1\r\nv\r\n$4\r\nPXAT\r\n$1\r\n1\r\n$4\r\nPXAT\r\n$13\r\n9999999999999\r\n",
    )
    .unwrap();
    fs::write(
        aof_dir.join("appendonly.aof.manifest"),
        format!("file {incr} seq 1 type i\n"),
    )
    .unwrap();

    let (_writer, commands) = AofWriter::setup(
        tmp.path(),
        "appendonlydir",
        "appendonly.aof",
        AppendFsync::No,
    )
    .unwrap();
    let dbs = std::rc::Rc::new(redis_rs::Databases::default());
    redis_rs::AofReplayer::new(std::rc::Rc::clone(&dbs))
        .replay(&commands)
        .unwrap();
    let store = dbs.db(0);
    assert_eq!(&*store.lrange(b"l", 0, -1).unwrap()[0], b"c");
    assert_eq!(store.llen(b"l").unwrap(), 1);
    assert!(store.with_string(b"s", |v| v.is_some()).unwrap());
    // As Redis, which relays a repeated `PXAT` as sent, the last one counts.
    assert!(store.with_string(b"r", |v| v.is_some()).unwrap());
}

#[test]
fn replay_applies_a_del() {
    let tmp = tempfile::tempdir().unwrap();
    let aof_dir = tmp.path().join("appendonlydir");
    fs::create_dir_all(&aof_dir).unwrap();
    let incr = "appendonly.aof.1.incr.aof";
    // A leader sends DEL k before a write that dropped k on expiry.
    fs::write(
        aof_dir.join(incr),
        b"*2\r\n$4\r\nINCR\r\n$1\r\nk\r\n\
          *2\r\n$3\r\nDEL\r\n$1\r\nk\r\n\
          *3\r\n$5\r\nRPUSH\r\n$1\r\nk\r\n$1\r\na\r\n",
    )
    .unwrap();
    fs::write(
        aof_dir.join("appendonly.aof.manifest"),
        format!("file {incr} seq 1 type i\n"),
    )
    .unwrap();

    let (_writer, commands) = AofWriter::setup(
        tmp.path(),
        "appendonlydir",
        "appendonly.aof",
        AppendFsync::No,
    )
    .unwrap();
    let dbs = std::rc::Rc::new(redis_rs::Databases::default());
    redis_rs::AofReplayer::new(std::rc::Rc::clone(&dbs))
        .replay(&commands)
        .unwrap();
    let store = dbs.db(0);
    assert_eq!(&*store.lrange(b"k", 0, -1).unwrap()[0], b"a");
    assert_eq!(store.llen(b"k").unwrap(), 1);
}

/// Write `files` and a manifest naming them, in order, as `type i` files,
/// after the lines in `before`, then set up the AOF, returning the names
/// of the commands read.
fn setup_with_incrs(
    before: &str,
    files: &[(&str, &[u8])],
) -> (tempfile::TempDir, anyhow::Result<Vec<Vec<u8>>>) {
    let tmp = tempfile::tempdir().unwrap();
    let aof_dir = tmp.path().join("appendonlydir");
    fs::create_dir_all(&aof_dir).unwrap();
    let mut manifest = before.to_owned();
    for (seq, (name, contents)) in (1..).zip(files) {
        fs::write(aof_dir.join(name), contents).unwrap();
        writeln!(manifest, "file {name} seq {seq} type i").unwrap();
    }
    fs::write(aof_dir.join("appendonly.aof.manifest"), manifest).unwrap();
    let setup = AofWriter::setup(
        tmp.path(),
        "appendonlydir",
        "appendonly.aof",
        AppendFsync::No,
    );
    let names = setup.map(|(_, commands)| {
        commands
            .iter()
            .map(|command| command.name().to_vec())
            .collect()
    });
    (tmp, names)
}

/// A manifest a rewrite left naming several incr files is replayed in
/// order, skipping the history files Redis keeps until it deletes them,
/// and writes go to the last.
#[test]
fn setup_replays_every_incr_file_in_order() {
    let set = |v: &str| format!("*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\n{v}\r\n").into_bytes();
    let (tmp, names) = setup_with_incrs(
        "file appendonly.aof.1.base.rdb seq 1 type h\n",
        &[
            ("appendonly.aof.1.incr.aof", &set("1")),
            ("appendonly.aof.2.incr.aof", &set("2")),
        ],
    );
    assert_eq!(names.unwrap(), [b"SET".to_vec(), b"SET".to_vec()]);
    let (writer, commands) = AofWriter::setup(
        tmp.path(),
        "appendonlydir",
        "appendonly.aof",
        AppendFsync::No,
    )
    .unwrap();
    assert_eq!(commands[0].args()[1], "1");
    assert_eq!(commands[1].args()[1], "2");
    writer.append(&set("3"));
    drop(writer);
    let last = fs::read(tmp.path().join("appendonlydir/appendonly.aof.2.incr.aof")).unwrap();
    assert_eq!(last, [set("2"), set("3")].concat());
}

/// Writes moved on from every incr file but the last, so a torn command
/// in one of them, or one missing, means lost writes.
#[test]
fn setup_errors_on_a_torn_or_missing_incr_file_before_the_last() {
    let torn: &[u8] = b"*1\r\n$4\r\nPI";
    let ping: &[u8] = b"*1\r\n$4\r\nPING\r\n";
    let (_tmp, names) = setup_with_incrs(
        "",
        &[
            ("appendonly.aof.1.incr.aof", torn),
            ("appendonly.aof.2.incr.aof", ping),
        ],
    );
    assert!(names.is_err());

    let (tmp, names) = setup_with_incrs(
        "",
        &[
            ("appendonly.aof.1.incr.aof", ping),
            ("appendonly.aof.2.incr.aof", ping),
        ],
    );
    assert!(names.is_ok());
    fs::remove_file(tmp.path().join("appendonlydir/appendonly.aof.1.incr.aof")).unwrap();
    assert!(AofWriter::setup(
        tmp.path(),
        "appendonlydir",
        "appendonly.aof",
        AppendFsync::No
    )
    .is_err());

    // So may one followed only by empty files, as when a rewrite named
    // its new incr file but could not make the name durable, and writes
    // stayed in the old one: its tail is cut.
    let ping_torn = [ping, torn].concat();
    let (tmp, names) = setup_with_incrs(
        "",
        &[
            ("appendonly.aof.1.incr.aof", &ping_torn),
            ("appendonly.aof.2.incr.aof", b""),
        ],
    );
    assert_eq!(names.unwrap(), [b"PING".to_vec()]);
    let first = fs::read(tmp.path().join("appendonlydir/appendonly.aof.1.incr.aof")).unwrap();
    assert_eq!(first, ping);

    // The last may be torn: its tail is cut.
    let (_tmp, names) = setup_with_incrs(
        "",
        &[
            ("appendonly.aof.1.incr.aof", ping),
            ("appendonly.aof.2.incr.aof", torn),
        ],
    );
    assert_eq!(names.unwrap(), [b"PING".to_vec()]);
}
