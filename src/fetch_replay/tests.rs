//! The two paths that are worth a real test rather than a comment: the match the ledger cannot address, and a
//! download that continues where an earlier one stopped.
//!
//! These live beside the module instead of in `companion/tests/` because this change was scoped to `src/`. They
//! are integration tests in everything but location: a real ledger file on disk, a real socket, the real
//! `reqwest` client and the real store layout, and no fixture of the parsing path at all — a 300 MB replay is not
//! something to put in a test.

use std::io::Write;
use std::path::{Path, PathBuf};

use super::*;
use crate::cache::Cache;
use crate::queries::STAMP;
use crate::salts::Sources;

const MATCH: u64 = 154_432_237;

/// A scratch directory of this test's own: these run in parallel, and one test's cleanup is another's `NotFound`.
fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("poststats-fetch-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn store_at(root: &Path) -> Cache {
    Cache {
        root: root.join("store"),
        stamp: STAMP.to_string(),
    }
}

/// Everything under a directory, as relative paths — the "was the store changed?" question, asked of the
/// filesystem rather than of the code.
fn tree(dir: &Path) -> Vec<String> {
    fn walk(dir: &Path, base: &Path, out: &mut Vec<String>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(&path, base, out);
            } else if let Ok(rel) = path.strip_prefix(base) {
                out.push(rel.display().to_string());
            }
        }
    }
    let mut out = Vec::new();
    walk(dir, dir, &mut out);
    out.sort();
    out
}

/// A stand-in for `replay{cluster}.valve.net` on a real loopback socket: it answers one request the way the CDN
/// answers a `Range`, and hands back the request head so the test can check what was asked for. Mocking
/// `reqwest`'s transport instead would test the mock.
mod stub {
    use std::io::{Read, Write};
    use std::net::{Shutdown, TcpListener};
    use std::sync::mpsc::{channel, Receiver};

    #[derive(Clone)]
    pub enum Reply {
        /// Serve these bytes, honouring `Range` with a 206.
        Body(Vec<u8>),
        /// What the CDN says for a match past retention.
        NotFound,
    }

    /// `(base url, request heads)`. The server answers up to eight requests, so a retry loop in the client does
    /// not hang the test.
    pub fn serve(reply: Reply) -> (String, Receiver<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind a loopback port");
        let addr = listener.local_addr().expect("the port it bound");
        let (tx, rx) = channel();
        std::thread::spawn(move || {
            for _ in 0..8 {
                let Ok((mut socket, _)) = listener.accept() else {
                    return;
                };
                let mut head: Vec<u8> = Vec::new();
                let mut buf = [0u8; 512];
                while !head.windows(4).any(|w| w == &b"\r\n\r\n"[..]) {
                    match socket.read(&mut buf) {
                        Ok(0) => break,
                        Ok(n) => head.extend_from_slice(&buf[..n]),
                        Err(_) => break,
                    }
                }
                let text = String::from_utf8_lossy(&head).to_string();
                let _ = tx.send(text.clone());
                let response = answer(&reply, &text);
                let _ = socket.write_all(&response);
                let _ = socket.flush();
                let _ = socket.shutdown(Shutdown::Both);
            }
        });
        (format!("http://{addr}"), rx)
    }

    fn answer(reply: &Reply, head: &str) -> Vec<u8> {
        match reply {
            Reply::NotFound => {
                b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_vec()
            }
            Reply::Body(body) => {
                // `reqwest` sends the header lowercased; the test's assertions do the same.
                let start = head
                    .to_ascii_lowercase()
                    .split("range: bytes=")
                    .nth(1)
                    .and_then(|rest| rest.split('-').next())
                    .and_then(|n| n.trim().parse::<usize>().ok())
                    .unwrap_or(0)
                    .min(body.len());
                let slice = &body[start..];
                let head = if start > 0 {
                    format!(
                        "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {}-{}/{}\r\nConnection: close\r\n\r\n",
                        slice.len(),
                        start,
                        body.len().saturating_sub(1),
                        body.len()
                    )
                } else {
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        slice.len()
                    )
                };
                let mut out = head.into_bytes();
                out.extend_from_slice(slice);
                out
            }
        }
    }
}

/// `valve::DOWNLOADING` is process-wide on purpose — two 300 MiB downloads at once is a disk and a link
/// arguing over nothing — so every test that reaches the download takes this lock in turn. (Found the hard way:
/// without it the 404 test made the resume test report `Busy`.) Poisoning is not a failure
/// here: the lock only orders them.
fn one_download_at_a_time() -> std::sync::MutexGuard<'static, ()> {
    static ONE: std::sync::Mutex<()> = std::sync::Mutex::new(());
    ONE.lock().unwrap_or_else(|held| held.into_inner())
}

/// A ledger with these lines, and the path to it.
fn ledger(root: &Path, lines: &[&str]) -> PathBuf {
    let dir = root.join("ingest");
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("fetched-salts.jsonl");
    let mut file = std::fs::File::create(&path).unwrap();
    for line in lines {
        writeln!(file, "{line}").unwrap();
    }
    path
}

/// A request against a stub host, with the httpcache off: a test must not read this machine's Steam cache and
/// start depending on what happens to be in it.
fn request(id: u64, cache: Cache, ledger: Option<PathBuf>, base: &str) -> Request {
    Request {
        id,
        sources: Sources {
            ledger,
            httpcache: None,
        },
        cache,
        valve: Valve::at(base).allowing_replays(true),
        keep_replay: false,
    }
}

/// The no-salt path, both halves of it: a match the ledger never saw, and a row whose `replay_salt` is null. The
/// host is a closed port and the store is checked afterwards, so the test also proves nothing was asked for and
/// nothing was written.
#[tokio::test]
async fn a_match_with_no_salt_is_refused_before_a_byte_is_asked_for() {
    let root = scratch("no-salt");
    let path = ledger(
        &root,
        &[
            // A real row shape from this machine's ledger: the ingest fetched the document, never the demo.
            r#"{"match_id":154432237,"cluster_id":429,"metadata_salt":1407852157,"replay_salt":null,"source":"cache"}"#,
            r#"{"match_id":153628800,"cluster_id":429,"metadata_salt":11,"replay_salt":22,"source":"gc"}"#,
        ],
    );
    let cache = store_at(&root);

    // The row exists, the demo's salt does not.
    let refused = fetch(request(MATCH, cache.clone(), Some(path.clone()), "http://127.0.0.1:1"))
        .await
        .expect_err("a null replay_salt must not be addressable");
    match &refused {
        FetchError::NoSalt {
            why: NoSalt::NoReplaySalt,
            ..
        } => {}
        other => panic!("expected NoSalt::NoReplaySalt, got {other:?}"),
    }
    let said = refused.to_string();
    assert!(
        said.contains("replay_salt") && said.contains(&MATCH.to_string()) && said.contains("154432237"),
        "the message has to name the match and the missing half: {said}"
    );
    assert_eq!(refused.code(), 2, "and a script can branch on the code");
    assert!(!refused.retryable(), "asking again changes nothing");

    // A match the ledger never mentions, and a machine with no ledger at all.
    let unknown = fetch(request(1, cache.clone(), Some(path), "http://127.0.0.1:1"))
        .await
        .expect_err("an unknown match has no salt either");
    assert!(matches!(
        unknown,
        FetchError::NoSalt {
            why: NoSalt::NotInLedger,
            ..
        }
    ));
    assert!(
        unknown.to_string().contains("30 days"),
        "and says why the match can no longer be fetched: {unknown}"
    );
    let bare = fetch(request(MATCH, cache.clone(), None, "http://127.0.0.1:1"))
        .await
        .expect_err("no ledger, no salt");
    assert!(matches!(bare, FetchError::NoSalt { .. }));

    // The store as it was: no match directory, no replay, nothing.
    assert_eq!(
        tree(&cache.root),
        Vec::<String>::new(),
        "a run that could not start must leave the store untouched"
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// The resume: a `.part` left by an earlier run, and a server that answers `Range` with 206. The client must ask
/// for the rest, append it, and end up with the exact frame Valve would have served.
#[tokio::test]
async fn a_partial_download_resumes_from_the_part_file() {
    let _one_at_a_time = one_download_at_a_time();
    let root = scratch("resume");
    let cache = store_at(&root);

    // What the CDN serves for a replay: a zstd frame with a demo inside it. The payload never reaches a parser
    // here — this test is the download half — but it is the right shape.
    let mut demo = valve::DEMO_MAGIC.to_vec();
    demo.extend((0..50_000).map(|i| (i % 251) as u8));
    let frame = zstd::encode_all(&demo[..], 1).expect("a zstd frame");
    let half = frame.len() / 2;

    let (base, requests) = stub::serve(stub::Reply::Body(frame.clone()));

    // An interrupted run: half the frame, under the name `ensure_replay` leaves while it is incomplete.
    let (part, done) = cache.replay_paths(MATCH);
    std::fs::create_dir_all(part.parent().unwrap()).unwrap();
    std::fs::write(&part, &frame[..half]).unwrap();

    let salt = Salt {
        cluster: 429,
        metadata_salt: None,
        replay_salt: Some(1_177_521_991),
    };
    let valve = Valve::at(&base).allowing_replays(true);
    let resumed = super::download(MATCH, &salt, &cache, &valve)
        .await
        .expect("a range the server honours is a successful download");

    assert_eq!(resumed.resumed_from, half as u64, "the part is the resume point");
    assert_eq!(resumed.bytes, frame.len() as u64, "and the file is whole");
    assert_eq!(
        std::fs::read(&done).unwrap(),
        frame,
        "the two halves are the frame, byte for byte"
    );
    assert!(!part.exists(), "the part is renamed, not left beside the whole file");

    let head = requests.recv().expect("the server was asked something");
    let asked = head.to_ascii_lowercase();
    assert!(
        asked.contains(&format!("range: bytes={half}-")),
        "the client must ask for the rest, not the whole file again: {head}"
    );
    assert!(
        asked.contains(&format!("{MATCH}_1177521991.dem.bz2")),
        "and for the URL the salt names: {head}"
    );
    assert!(
        requests.try_recv().is_err(),
        "one request is enough when the range is honoured"
    );

    // A second `download` with the whole file already in place asks for nothing and reports no new bytes.
    let again = super::download(MATCH, &salt, &cache, &valve)
        .await
        .expect("already whole");
    assert_eq!(again.bytes, frame.len() as u64);
    assert!(requests.try_recv().is_err(), "no request for a file that is there");

    let _ = std::fs::remove_dir_all(&root);
}

/// A 404: past retention, or a salt that names nothing. Named apart from a transport fault because the answer is
/// different — stop, rather than try again — and nothing may be left behind either way.
#[tokio::test]
async fn a_404_is_reported_as_retention_and_leaves_the_store_alone() {
    let _one_at_a_time = one_download_at_a_time();
    let root = scratch("not-found");
    let path = ledger(
        &root,
        &[r#"{"match_id":154432237,"cluster_id":429,"metadata_salt":7,"replay_salt":31,"source":"gc"}"#],
    );
    let cache = store_at(&root);
    let (base, requests) = stub::serve(stub::Reply::NotFound);

    let refused = fetch(request(MATCH, cache.clone(), Some(path), &base))
        .await
        .expect_err("a 404 is not a replay");
    match &refused {
        FetchError::Expired { cluster, salt, .. } => {
            assert_eq!((*cluster, *salt), (429, 31), "the message names the URL that failed")
        }
        other => panic!("expected Expired, got {other:?}"),
    }
    assert_eq!(refused.code(), 3);
    assert!(!refused.retryable(), "the CDN will say 404 again");
    assert!(refused.to_string().contains("404"), "{refused}");
    assert!(requests.try_recv().is_ok(), "one request was made");

    assert_eq!(
        tree(&cache.root),
        Vec::<String>::new(),
        "no artifacts, no index, no replay: {:#?}",
        tree(&cache.root)
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// A body that arrives and is not a demo. The compressed replay is removed too: it is 300 MB of a match whose
/// artifacts do not exist, and the next run can fetch it again.
#[tokio::test]
async fn a_frame_that_is_not_a_demo_is_corrupt_and_leaves_the_store_alone() {
    let _one_at_a_time = one_download_at_a_time();
    let root = scratch("corrupt");
    let path = ledger(
        &root,
        &[r#"{"match_id":154432237,"cluster_id":429,"metadata_salt":7,"replay_salt":31,"source":"gc"}"#],
    );
    let cache = store_at(&root);
    let frame = zstd::encode_all(&b"not a demo at all"[..], 1).unwrap();
    let (base, _requests) = stub::serve(stub::Reply::Body(frame));

    let refused = fetch(request(MATCH, cache.clone(), Some(path), &base))
        .await
        .expect_err("a frame of something else is not a replay");
    match &refused {
        FetchError::Corrupt { stage, .. } => assert_eq!(*stage, "the decompressed body"),
        other => panic!("expected Corrupt, got {other:?}"),
    }
    assert_eq!(refused.code(), 5);

    assert_eq!(
        tree(&cache.root),
        Vec::<String>::new(),
        "the twin, the replay and every artifact are gone: {:#?}",
        tree(&cache.root)
    );
    let _ = std::fs::remove_dir_all(&root);
}

/// The two ways a parse is not a match, told apart. A replay with zero tickers is a truncated or wrong file; one
/// with tickers and no observation is a demo of something this reader does not watch. Both must be refusals: a set
/// of empty artifacts would be drawn as an empty map and would then read as a finished match.
#[test]
fn zero_tickers_and_zero_rows_are_told_apart() {
    let none = check_parse(MATCH, 0, 0, 12_345).expect_err("no ticker");
    assert!(matches!(none, FetchError::NoTicks { bytes: 12_345, .. }), "{none:?}");
    assert!(none.to_string().contains("zero tickers"), "{none}");
    assert_eq!(none.code(), 6);

    let nothing = check_parse(MATCH, 127_662, 0, 1).expect_err("tickers, no observation");
    assert!(matches!(nothing, FetchError::NoRows { ticks: 127_662, .. }), "{nothing:?}");
    assert!(nothing.to_string().contains("127662"), "{nothing}");
    assert_eq!(nothing.code(), 7);

    assert!(check_parse(MATCH, 127_662, 1_234_567, 1).is_ok(), "a real parse passes");
}

/// The registry is what the flow writes, so it has to be exactly the families the one parse accumulates, in the
/// order their file names are numbered.
#[test]
fn every_registered_family_has_an_accumulator_and_an_artifact_number() {
    let sink = localdemo::Sink::default();
    for extractor in families::REGISTRY.iter().copied() {
        assert!(
            sink.table(extractor.id()).is_some(),
            "`{}` is registered but localdemo accumulates no such counter",
            extractor.id()
        );
        assert!(extractor.est() >= 0, "{}: est must be a number", extractor.id());
        assert!(extractor.s() >= 0, "{}: s must be a number", extractor.id());
    }
    let ids: Vec<&str> = families::REGISTRY.iter().map(|e| e.id()).collect();
    assert_eq!(
        ids,
        vec![
            "creeps",
            "creepsBoss",
            "neutrals",
            "objectives",
            "creepCells",
            "minions",
            "board",
            "items",
            "fow",
            "deaths",
            "result",
            "heroDamage",
            "ziplines"
        ],
        "the order is the artifact numbering: the provider's five, then the local-only families"
    );
    assert_eq!(
        extract::by_id("minions").map(|e| e.s()),
        Some(1),
        "minions is decimated to 1 Hz and says so itself"
    );
    assert_eq!(
        extract::by_id("board").map(|e| e.s()),
        Some(1),
        "the board is one row per player per second and says so itself"
    );
    assert_eq!(
        extract::by_id("deaths").map(|e| e.s()),
        Some(1),
        "a death is an event at a second and says so itself"
    );
    assert_eq!(
        extract::by_id("result").map(|e| e.s()),
        Some(0),
        "the result has no time axis — two rows are two sides — and says so itself"
    );
    assert_eq!(
        extract::by_id("ziplines").map(|e| e.s()),
        Some(1),
        "a zipline change is an event at a second and says so itself"
    );
    assert!(extract::by_id("nope").is_none());

    // **The pin between the two places one family's `s`/`est` lives.** A local family states them twice: in its own
    // `families/<name>.rs` (which is what this fetch path puts in `index.json`) and in `localdemo::local_s_est` (which is
    // what a local parse puts in `demo.json`). The comment above that lookup has claimed for a while that "the two are
    // pinned together by" this test; until now they were not, and a family whose two numbers drifted would advertise one
    // bucket width to a fetched index and another to a local parse of the same match — the page would bucket rows at the
    // width it was told and draw the wrong slice of the match. So compare them, for every registered family that states
    // both.
    for extractor in families::REGISTRY.iter().copied() {
        let Some(local) = localdemo::local_s_est(extractor.id()) else {
            continue;
        };
        assert_eq!(
            (extractor.s(), extractor.est()),
            local,
            "`{}`: the extractor and `localdemo::local_s_est` must state one (s, est)",
            extractor.id()
        );
    }
}
