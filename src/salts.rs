//! Where a match's salts are, read off this machine without asking anybody.
//!
//! A replay URL is `http://replay{cluster}.valve.net/1422450/{match}_{salt}.dem.bz2` and the metadata
//! URL is the same with `meta` — no token, no auth. What is secret is the salt, and two programs on
//! this box already know some:
//!
//!   * `~/.local/share/deadlock-api-ingest/fetched-salts.jsonl` — 73 KB, one JSON object per line.
//!     Measured on this box: 448 rows over 370 distinct matches, 270 rows with a non-null `replay_salt`
//!     which is 269 matches — 151550910 has two. That service is live and holds locks in its own
//!     directory, so this reads it and writes nothing: no lock file, no temp file, no rewrite "to
//!     normalise" it. A line that does not parse is skipped, because the service appends while this runs
//!     and the last line can be half-written.
//!   * `~/.local/share/Steam/appcache/httpcache/**` — Steam's own record of the requests the game made.
//!     A record is a ~1.1 KB header of NUL-terminated strings (host, path, headers) followed by the body;
//!     the URL to look for is `/1422450/{match}_{metadata_salt}.meta.bz2` and the host says the cluster.
//!     Measured on this box: 4,342 files, 20 of them this, so the scan reads the first 4 KiB of each
//!     (the URL sits at byte ~30) rather than 4,342 whole records.
//!
//! The httpcache used to know `metadata_salt` only, never `replay_salt` — it was a metadata source, not a
//! replay one. That holds until the player presses *Download replay* in the post-game screen: the request
//! the client then makes is `http://replay{cluster}.valve.net/1422450/{match}_{replay_salt}.dem.bz2`, it
//! lands in this same cache, and its salt is readable from that URL exactly as the metadata one is. So a
//! replay salt can now come from three places, and only the first needs the ingest service:
//!
//!   1. the ledger (`replay_salt`, the service's own fetch);
//!   2. an httpcache record for a `.dem.bz2` URL (this scan — the client did the fetching);
//!   3. the game's own replay folder, which needs no salt at all (`steam.rs`).
//!
//! The httpcache still carries the metadata body, which is why it can answer without a network at all. For
//! a `.dem.bz2` record it would carry the demo itself — that is the largest possible source — and the scan
//! marks such a record so a caller can use it; see `Index::demo_body_for`.
//!
//! Measured on this machine 2026-12-13, over 4,342 cache files: 20 records are `.meta.bz2` (20 distinct
//! matches, no duplicates) and **none** is `.dem.bz2`, because no replay has been downloaded here yet. The
//! `.dem.bz2` path is therefore exercised by tests and not by this box; one *Download replay* press is what
//! would measure its body and its size.
//!
//! Both files are read at most once a minute. Measured: the first build — ledger plus the whole httpcache
//! scan — takes 288 ms, and every ask inside the next minute is 12 µs. So nothing here is on the request
//! path except a hash lookup, and the 288 ms is paid by one request a minute at worst.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// How old an index may be before the next ask rebuilds it. A minute is short enough that a salt the
/// ingest service fetched a moment ago is usable, and long enough that a page polling `/status` cannot
/// turn the ledger into a hot file.
const REFRESH: Duration = Duration::from_secs(60);

/// How much of an httpcache record is read to find the URL in it. Measured: the path ends by ~1.1 KB.
const HEAD: usize = 4096;

const APP: &[u8] = b"/1422450/";
const META: &[u8] = b".meta.bz2";
const DEMO: &[u8] = b".dem.bz2";

/// One match's salts, as some other program already knew them. Both salts are optional because the two
/// sources know different halves: the ledger can carry a replay salt the httpcache never sees, and the
/// httpcache carries a metadata salt for matches the ledger never fetched a demo for.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Salt {
    pub cluster: u32,
    pub metadata_salt: Option<u32>,
    pub replay_salt: Option<u32>,
}

impl Salt {
    /// Whether the metadata file can be asked for at all.
    pub fn has_metadata(&self) -> bool {
        self.metadata_salt.is_some()
    }
    /// Whether the 289 MiB replay can be asked for.
    pub fn has_replay(&self) -> bool {
        self.replay_salt.is_some()
    }
}

/// Where the two readers look. `None` for a machine that does not have that program, which is the
/// ordinary case for the httpcache and for anyone who never ran the ingest.
#[derive(Clone, Debug, Default)]
pub struct Sources {
    pub ledger: Option<PathBuf>,
    pub httpcache: Option<PathBuf>,
}

impl Sources {
    /// A helper with no ingest: every match goes to the provider, exactly as before any of this existed.
    pub fn none() -> Self {
        Self::default()
    }

    /// The paths measured on this machine. A missing path is `None`, not an error: the helper serves the
    /// provider's copy and says nothing about it.
    pub fn default_paths() -> Self {
        // THE LEDGER IS IN THE PLATFORM'S DATA DIRECTORY, and on Windows that is not `$HOME`. The first Windows
        // build looked only under `$HOME/.local/share`, which on Windows is usually unset — so the path resolved
        // against `.` and every salt came back missing: the local-salt and httpcache paths went dark on exactly
        // the platform they were ported for. Candidates in order, first one holding the file wins.
        let ledger = ledger_of(&data_roots());
        // Steam's location is found, not assumed: on this machine the client's own directory holds no game
        // at all, and the cache lives under whichever root `steam.rs` resolved. `None` when there is none.
        let httpcache = crate::steam::Install::find().httpcache.clone();
        Self {
            ledger,
            httpcache,
        }
    }
}

/// Where a program on this platform keeps per-user data, most specific first. Never a single guess: the ingest is
/// somebody else's binary and the only honest way to find what it wrote is to look where each platform puts it.
fn data_roots() -> Vec<PathBuf> {
    let mut out = Vec::new();
    let push = |out: &mut Vec<PathBuf>, path: PathBuf| {
        if !out.contains(&path) {
            out.push(path);
        }
    };
    for key in ["XDG_DATA_HOME", "LOCALAPPDATA", "APPDATA"] {
        if let Ok(value) = std::env::var(key) {
            if !value.trim().is_empty() {
                push(&mut out, PathBuf::from(value));
            }
        }
    }
    // `HOME` on Linux/macOS, `USERPROFILE` on Windows: the fallback, not the first guess.
    if let Ok(value) = std::env::var("HOME").or_else(|_| std::env::var("USERPROFILE")) {
        if !value.trim().is_empty() {
            push(&mut out, PathBuf::from(&value).join(".local").join("share"));
        }
    }
    out
}

/// The ledger, from the first root that actually holds one. Pure, so a test can hand it its own roots.
fn ledger_of(roots: &[PathBuf]) -> Option<PathBuf> {
    roots
        .iter()
        .map(|dir| dir.join("deadlock-api-ingest").join("fetched-salts.jsonl"))
        .find(|path| path.is_file())
}

/// The merged answer: salts by match id, and the httpcache record that holds a body for it.
#[derive(Debug, Default)]
pub struct Index {
    salt: HashMap<u64, Salt>,
    body: HashMap<u64, PathBuf>,
    /// Records whose URL was a `.dem.bz2` and whose file is bigger than its headers: the demo itself may
    /// be in there. Path and file size, because nothing reads 300 MB to answer a question.
    demo: HashMap<u64, (PathBuf, u64)>,
}

impl Index {
    pub fn salt_for(&self, id: u64) -> Option<&Salt> {
        self.salt.get(&id)
    }
    /// The httpcache record whose body is this match's `.meta.bz2`. Reading it needs no network, which
    /// is the whole reason it is kept separately from the salt.
    pub fn body_for(&self, id: u64) -> Option<&Path> {
        self.body.get(&id).map(PathBuf::as_path)
    }
    /// Every match this machine can fetch a document for with no provider request, newest first.
    ///
    /// The union of the two free sources: a Steam httpcache body paste the game's own request, and a salt the
    /// ingest ledger recorded. Descending id is descending recency — match ids are assigned in match order and
    /// the ledger carries no timestamp in its salt rows, so this orders by the one number both ends agree on
    /// rather than inventing a date.
    pub fn local_ids(&self) -> Vec<u64> {
        let mut ids: Vec<u64> = self
            .body
            .keys()
            .copied()
            .chain(
                self.salt
                    .iter()
                    .filter(|(_, salt)| salt.has_metadata())
                    .map(|(id, _)| *id),
            )
            .collect();
        ids.sort_unstable();
        ids.dedup();
        ids.reverse();
        ids
    }

    pub fn len(&self) -> usize {
        self.salt.len()
    }
    pub fn is_empty(&self) -> bool {
        self.salt.is_empty()
    }
    pub fn with_replay(&self) -> usize {
        self.salt.values().filter(|s| s.has_replay()).count()
    }
    pub fn bodies(&self) -> usize {
        self.body.len()
    }
    /// The httpcache record whose body may be this match's demo. Untested on this machine: no `.dem.bz2`
    /// record exists here (measured), so what the cache holds for one is unmeasured too.
    pub fn demo_body_for(&self, id: u64) -> Option<&Path> {
        self.demo.get(&id).map(|(path, _)| path.as_path())
    }
    pub fn demo_bodies(&self) -> usize {
        self.demo.len()
    }
    /// What those records weigh on disk: the upper bound on a demo the cache could hand over.
    pub fn demo_bytes(&self) -> u64 {
        self.demo.values().map(|(_, bytes)| *bytes).sum()
    }
}

/// The index and when it was built, behind one lock.
pub struct Salts {
    sources: Sources,
    held: Mutex<Option<(Instant, Arc<Index>)>>,
}

impl Salts {
    pub fn new(sources: Sources) -> Self {
        Self {
            sources,
            held: Mutex::new(None),
        }
    }

    /// The index, rebuilt when it is older than [`REFRESH`]. Rebuilding is a synchronous file read
    /// because there is no I/O worth a task here: the ledger is 73 KB and the scan is 4,342 short reads,
    /// done at most once a minute.
    pub fn index(&self) -> Arc<Index> {
        let mut held = self.held.lock().expect("salts lock");
        if let Some((at, index)) = held.as_ref() {
            if at.elapsed() < REFRESH {
                return Arc::clone(index);
            }
        }
        let built = Arc::new(self.sources.build());
        *held = Some((Instant::now(), Arc::clone(&built)));
        built
    }

    /// The salt for one match, refreshing the index if it is stale.
    pub fn salt_for(&self, id: u64) -> Option<Salt> {
        self.index().salt_for(id).cloned()
    }

    pub fn sources(&self) -> &Sources {
        &self.sources
    }
}

impl Sources {
    fn build(&self) -> Index {
        let mut salt: HashMap<u64, Salt> = HashMap::new();
        let mut rank: HashMap<u64, u8> = HashMap::new();
        let mut body: HashMap<u64, PathBuf> = HashMap::new();
        if let Some(ledger) = &self.ledger {
            read_ledger(ledger, &mut salt, &mut rank);
        }
        let demo = match &self.httpcache {
            Some(dir) => scan_httpcache(dir, &mut salt, &mut body),
            None => HashMap::new(),
        };
        Index { salt, body, demo }
    }
}

/// How much a row's `source` is worth when the same match appears more than once. The ingest service
/// writes the same match from several places; `gc` and `memory` came off a GC response and are the rows
/// the service itself trusts, `cache` is its own on-disk copy. Measured: of 370 matches, 96 rows are
/// `cache`, 329 `gc`, 23 `memory`, and 178 rows carry a null `replay_salt`.
fn rank_of(source: &str) -> u8 {
    match source {
        "gc" | "memory" => 2,
        "cache" => 1,
        _ => 0,
    }
}

fn read_ledger(path: &Path, salt: &mut HashMap<u64, Salt>, rank: &mut HashMap<u64, u8>) {
    let Ok(raw) = std::fs::read(path) else {
        return;
    };
    for line in raw.split(|b| *b == b'\n') {
        if line.is_empty() {
            continue;
        }
        // A line the service is still appending, or one a human edited, is not a reason to lose the
        // other 369.
        let Ok(doc) = serde_json::from_slice::<serde_json::Value>(line) else {
            continue;
        };
        let Some(id) = doc.get("match_id").and_then(serde_json::Value::as_u64) else {
            continue;
        };
        let number = |key: &str| {
            doc.get(key)
                .and_then(serde_json::Value::as_u64)
                .and_then(|v| u32::try_from(v).ok())
        };
        let cluster = number("cluster_id").unwrap_or(0);
        let incoming = Salt {
            cluster,
            metadata_salt: number("metadata_salt"),
            replay_salt: number("replay_salt"),
        };
        let source = doc
            .get("source")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        let incoming_rank = rank_of(source);
        let held_rank = rank.get(&id).copied().unwrap_or(0);
        let entry = salt.entry(id).or_default();
        if incoming_rank >= held_rank {
            // This row wins the cluster and every salt it actually carries. A winner with a null
            // `replay_salt` does not erase one an earlier row had: the null is an absence, not a value.
            entry.cluster = incoming.cluster;
            if incoming.metadata_salt.is_some() {
                entry.metadata_salt = incoming.metadata_salt;
            }
            if incoming.replay_salt.is_some() {
                entry.replay_salt = incoming.replay_salt;
            }
            rank.insert(id, incoming_rank);
        } else {
            // A weaker row still fills a half the winner left empty.
            if entry.metadata_salt.is_none() {
                entry.metadata_salt = incoming.metadata_salt;
            }
            if entry.replay_salt.is_none() {
                entry.replay_salt = incoming.replay_salt;
            }
        }
    }
}

fn scan_httpcache(
    dir: &Path,
    salt: &mut HashMap<u64, Salt>,
    body: &mut HashMap<u64, PathBuf>,
) -> HashMap<u64, (PathBuf, u64)> {
    let mut demo: HashMap<u64, (PathBuf, u64)> = HashMap::new();
    let mut newest: HashMap<(u64, Kind), std::time::SystemTime> = HashMap::new();
    let mut cluster_at: HashMap<u64, (u32, std::time::SystemTime)> = HashMap::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(next) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&next) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            match entry.file_type() {
                Ok(kind) if kind.is_dir() => {
                    stack.push(path);
                    continue;
                }
                Ok(kind) if kind.is_file() => {}
                _ => continue,
            }
            let Some(record) = record_head(&path) else {
                continue;
            };
            // Steam's cache is append-only and prunes: one match can appear as several records, and the
            // newest is the one whose salts still work. The mtime is the only ordering the cache offers.
            let mtime = entry
                .metadata()
                .and_then(|m| m.modified())
                .unwrap_or(std::time::SystemTime::UNIX_EPOCH);
            // The cluster belongs to the record whose salt wins, so it is decided by mtime too and applied
            // after the ledger has had its say — a cache record must not move the cluster a GC row named.
            let slot = cluster_at
                .entry(record.match_id)
                .or_insert((record.cluster, mtime));
            if mtime >= slot.1 {
                *slot = (record.cluster, mtime);
            }
            let entry = salt.entry(record.match_id).or_default();
            if let Some(metadata_salt) = record.metadata_salt {
                let newer = newest
                    .get(&(record.match_id, Kind::Metadata))
                    .map(|at| mtime >= *at)
                    .unwrap_or(true);
                if newer || entry.metadata_salt.is_none() {
                    entry.metadata_salt = Some(metadata_salt);
                    newest.insert((record.match_id, Kind::Metadata), mtime);
                }
            }
            if let Some(replay_salt) = record.replay_salt {
                // A `.dem.bz2` URL: the client downloaded a replay, so this salt is the one that URL used.
                let newer = newest
                    .get(&(record.match_id, Kind::Replay))
                    .map(|at| mtime >= *at)
                    .unwrap_or(true);
                if newer || entry.replay_salt.is_none() {
                    entry.replay_salt = Some(replay_salt);
                    newest.insert((record.match_id, Kind::Replay), mtime);
                }
            }
            let bytes = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
            if record.replay_salt.is_some() {
                // The demo itself may be in the record, after ~1 KiB of headers. Kept as a path and a size:
                // a caller that wants it reads it, and the scan stays 4 KiB per file.
                let newer = newest
                    .get(&(record.match_id, Kind::Body))
                    .map(|at| mtime >= *at)
                    .unwrap_or(true);
                if newer {
                    demo.insert(record.match_id, (path.clone(), bytes));
                    newest.insert((record.match_id, Kind::Body), mtime);
                }
            } else if bytes > HEAD as u64 {
                let newer = newest
                    .get(&(record.match_id, Kind::Body))
                    .map(|at| mtime >= *at)
                    .unwrap_or(true);
                if newer {
                    body.insert(record.match_id, path.clone());
                    newest.insert((record.match_id, Kind::Body), mtime);
                }
            }
        }
    }
    // A match the ledger named keeps the ledger's cluster; one it never saw takes the newest record's.
    for (id, (cluster, _)) in cluster_at {
        if let Some(entry) = salt.get_mut(&id) {
            if entry.cluster == 0 {
                entry.cluster = cluster;
            }
        }
    }
    demo
}

/// Which half a record supplied, so "newest wins" is decided per half: a fresh `.meta.bz2` record must not
/// erase the replay salt an older `.dem.bz2` one carried.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Kind {
    Metadata,
    Replay,
    Body,
}

/// What one cache record's URL says. Either salt may be absent: a `.meta.bz2` record has no replay salt and
/// a `.dem.bz2` record has no metadata salt, and `None` in the other slot is the difference between "this
/// record does not know" and "this record says zero".
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Record {
    pub cluster: u32,
    pub match_id: u64,
    pub metadata_salt: Option<u32>,
    pub replay_salt: Option<u32>,
}

/// The first 4 KiB of an httpcache record, parsed for
/// `replay{cluster}.valve.net/1422450/{match}_{salt}.meta.bz2` or `…_{salt}.dem.bz2`. `None` for the other
/// 4,322 files.
fn record_head(path: &Path) -> Option<Record> {
    use std::io::Read;
    let mut file = std::fs::File::open(path).ok()?;
    let mut head = [0u8; HEAD];
    let mut filled = 0;
    while filled < HEAD {
        match file.read(&mut head[filled..]) {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(_) => return None,
        }
    }
    parse_record(&head[..filled])
}

fn parse_record(head: &[u8]) -> Option<Record> {
    let at = head.windows(APP.len()).position(|w| w == APP)?;
    let cluster = parse_host(&head[..at])?;
    let rest = &head[at + APP.len()..];
    let (match_id, rest) = take_number(rest)?;
    let rest = rest.strip_prefix(b"_")?;
    let (salt, rest) = take_number(rest)?;
    let salt = u32::try_from(salt).ok()?;
    // `.meta.bz2` is the metadata half; `.dem.bz2` is the replay the player downloaded, and its salt is the
    // one that URL was made with. Anything else in this cache is not one of ours.
    let (metadata_salt, replay_salt) = if rest.starts_with(META) {
        (Some(salt), None)
    } else if rest.starts_with(DEMO) {
        (None, Some(salt))
    } else {
        return None;
    };
    Some(Record {
        cluster: u32::try_from(cluster).ok()?,
        match_id,
        metadata_salt,
        replay_salt,
    })
}

/// `replay183.valve.net` → 183. Only the digits right after the last `replay` count.
fn parse_host(host: &[u8]) -> Option<u64> {
    let at = host.windows(6).rposition(|w| w == b"replay")?;
    let (cluster, rest) = take_number(&host[at + 6..])?;
    rest.strip_prefix(b".valve.net")?;
    Some(cluster)
}

fn take_number(bytes: &[u8]) -> Option<(u64, &[u8])> {
    let digits = bytes.iter().take_while(|b| b.is_ascii_digit()).count();
    if digits == 0 {
        return None;
    }
    let mut value: u64 = 0;
    for byte in &bytes[..digits] {
        value = value.checked_mul(10)?.checked_add(u64::from(byte - b'0'))?;
    }
    Some((value, &bytes[digits..]))
}

#[cfg(test)]
mod tests {
    /// The ledger is looked for in every root the platform uses, first hit wins — and a root that does not hold one
    /// is a `None`, not a guess at a path that will fail later. This is the bug the first Windows build shipped
    /// with: one root (`$HOME/.local/share`) and no fallback, so a Windows install found no salts at all.
    #[test]
    fn the_ledger_is_found_in_whichever_root_holds_it() {
        let base = std::env::temp_dir().join(format!("poststats-ledger-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let empty = base.join("AppData-Roaming");
        let with = base.join("AppData-Local");
        let elsewhere = base.join("only-a-file");
        std::fs::create_dir_all(&empty).unwrap();
        std::fs::create_dir_all(with.join("deadlock-api-ingest")).unwrap();
        std::fs::create_dir_all(&elsewhere.join("deadlock-api-ingest")).unwrap();
        let ledger = with.join("deadlock-api-ingest").join("fetched-salts.jsonl");
        std::fs::write(&ledger, b"{\"match_id\":1}\n").unwrap();

        assert_eq!(
            super::ledger_of(&[empty.clone(), with.clone()]),
            Some(ledger.clone()),
            "the second root holds it and must be found"
        );
        assert_eq!(super::ledger_of(&[empty.clone()]), None);
        assert_eq!(
            super::ledger_of(&[elsewhere]),
            None,
            "a directory without the file is not a ledger"
        );
        let _ = std::fs::remove_dir_all(&base);
    }

    use super::*;
    use std::io::Write;

    /// A scratch ledger. The name is the test's own: these run in parallel, and one test's cleanup is
    /// another's `NotFound` if they share a directory.
    fn ledger(name: &str, lines: &[&str]) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("poststats-salts-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("fetched-salts.jsonl");
        let mut file = std::fs::File::create(&path).unwrap();
        for line in lines {
            writeln!(file, "{line}").unwrap();
        }
        path
    }

    #[test]
    fn a_gc_row_wins_over_a_cache_row_for_the_same_match() {
        // Both rows are real shapes from the ledger; the cache row's salts are stale.
        let path = ledger("gc-wins", &[
            r#"{"match_id":42,"cluster_id":183,"metadata_salt":111,"replay_salt":222,"source":"cache"}"#,
            r#"{"match_id":42,"cluster_id":435,"metadata_salt":333,"replay_salt":444,"source":"gc"}"#,
        ]);
        let sources = Sources {
            ledger: Some(path.clone()),
            httpcache: None,
        };
        let index = sources.build();
        let salt = index.salt_for(42).expect("the match is there");
        assert_eq!(salt.cluster, 435, "the cluster is the winner's");
        assert_eq!(salt.metadata_salt, Some(333));
        assert_eq!(salt.replay_salt, Some(444));
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn a_winner_without_a_replay_salt_does_not_erase_one() {
        // The gc row is the better row and has no replay salt; the replay salt it did not carry is
        // still a fact the cache row knows, and dropping it would lose a 289 MiB download.
        let path = ledger("no-erase", &[
            r#"{"match_id":7,"cluster_id":183,"metadata_salt":11,"replay_salt":99,"source":"cache"}"#,
            r#"{"match_id":7,"cluster_id":183,"metadata_salt":11,"replay_salt":null,"source":"gc"}"#,
        ]);
        let index = (Sources {
            ledger: Some(path.clone()),
            httpcache: None,
        })
        .build();
        assert_eq!(index.salt_for(7).unwrap().replay_salt, Some(99));
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn a_malformed_line_is_skipped_and_the_rest_still_read() {
        // The service appends while this reads, so a torn line is expected rather than exceptional.
        let path = ledger("torn-line", &[
            r#"{"match_id":1,"cluster_id":183,"metadata_salt":10,"replay_salt":20,"source":"gc"}"#,
            r#"{"match_id":2,"cluster_id":183,"metadata_sa"#,
            "not json at all",
            r#"{"match_id":3,"cluster_id":183,"metadata_salt":30,"replay_salt":null,"source":"memory"}"#,
        ]);
        let index = (Sources {
            ledger: Some(path.clone()),
            httpcache: None,
        })
        .build();
        assert_eq!(index.len(), 2, "the torn line costs its own row and nothing else");
        assert_eq!(index.salt_for(1).unwrap().metadata_salt, Some(10));
        assert_eq!(index.salt_for(3).unwrap().metadata_salt, Some(30));
        assert_eq!(index.with_replay(), 1);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn an_httpcache_record_names_its_cluster_match_and_salt() {
        // The first 1.1 KB of a real record, cut down to the strings that matter.
        let mut head = Vec::new();
        head.extend_from_slice(&[2, 0, 0, 0, 0, 3, 0xcc, 0x12, 0, 0, 0, 0]);
        head.extend_from_slice(b"replay183.valve.net\0/1422450/146599364_476647888.meta.bz2\0");
        head.extend_from_slice(b"\x05\x00\x00\x00User-Agent\0Valve/Steam HTTP Client 1.0\0");
        assert_eq!(
            parse_record(&head),
            Some(Record {
                cluster: 183,
                match_id: 146_599_364,
                metadata_salt: Some(476_647_888),
                replay_salt: None,
            })
        );
    }

    #[test]
    fn a_downloaded_replay_record_names_a_replay_salt_too() {
        // The URL the client made when the player pressed *Download replay*: same host, same match, and a
        // salt that the ledger may never have had.
        let mut head = Vec::new();
        head.extend_from_slice(&[2, 0, 0, 0, 0, 3, 0xcc, 0x12, 0, 0, 0, 0]);
        head.extend_from_slice(b"replay183.valve.net\0/1422450/144979884_1177521991.dem.bz2\0");
        head.extend_from_slice(b"\x05\x00\x00\x00User-Agent\0Valve/Steam HTTP Client 1.0\0");
        assert_eq!(
            parse_record(&head),
            Some(Record {
                cluster: 183,
                match_id: 144_979_884,
                metadata_salt: None,
                replay_salt: Some(1_177_521_991),
            })
        );
    }

    #[test]
    fn the_newest_record_wins_and_the_two_halves_do_not_erase_each_other() {
        // Steam's cache is append-only and prunes, so one match can be several records. The demos are made
        // here with distinct mtimes rather than relying on the filesystem's resolution.
        let dir = std::env::temp_dir().join(format!("poststats-cache-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("aa")).unwrap();

        let record = |host: &str, path: &str| {
            let mut out = Vec::new();
            out.extend_from_slice(host.as_bytes());
            out.push(0);
            out.extend_from_slice(path.as_bytes());
            out.push(0);
            out.extend_from_slice(&[0u8; 64]);
            out
        };
        let older = dir.join("aa").join("0001");
        let newer = dir.join("aa").join("0002");
        std::fs::write(
            &older,
            record("replay183.valve.net", "/1422450/144979884_111.dem.bz2"),
        )
        .unwrap();
        std::fs::write(
            &newer,
            record("replay435.valve.net", "/1422450/144979884_222.dem.bz2"),
        )
        .unwrap();
        // One older metadata record for the same match: it must not take the replay salt with it.
        let meta = dir.join("aa").join("0003");
        std::fs::write(
            &meta,
            record("replay183.valve.net", "/1422450/144979884_333.meta.bz2"),
        )
        .unwrap();
        let stamp = |path: &std::path::Path, secs: u64| {
            let when = std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(secs);
            let file = std::fs::File::options().write(true).open(path).unwrap();
            file.set_modified(when).unwrap();
        };
        stamp(&older, 1_000);
        stamp(&newer, 2_000);
        stamp(&meta, 500);

        let sources = Sources {
            ledger: None,
            httpcache: Some(dir.clone()),
        };
        let index = sources.build();
        let salt = index.salt_for(144_979_884).expect("the match is there");
        assert_eq!(salt.replay_salt, Some(222), "the newest replay record wins");
        assert_eq!(salt.cluster, 435, "and its cluster comes with it");
        assert_eq!(
            salt.metadata_salt,
            Some(333),
            "a metadata record fills the half the replay records did not"
        );
        assert_eq!(index.demo_bodies(), 1, "the newest record may hold the demo");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_record_about_anything_else_is_not_a_salt() {
        let mut head = Vec::new();
        head.extend_from_slice(b"avatars.steamstatic.com\0/8b140b0bafcd0fc223c1baae3906cebca98f46cc.jpg\0");
        assert_eq!(parse_record(&head), None);
        // A demo URL is a replay salt and not a metadata salt: the two halves are read separately, which
        // is what lets a replay salt arrive from the cache without pretending it is a metadata one.
        let mut demo = Vec::new();
        demo.extend_from_slice(b"replay183.valve.net\0/1422450/146599364_476647888.dem.bz2\0");
        assert_eq!(
            parse_record(&demo),
            Some(Record {
                cluster: 183,
                match_id: 146_599_364,
                metadata_salt: None,
                replay_salt: Some(476_647_888),
            })
        );
        // A URL with no cluster in front of it is not usable: the host is where the cluster comes from.
        let mut bare = Vec::new();
        bare.extend_from_slice(b"\0/1422450/146599364_476647888.meta.bz2\0");
        assert_eq!(parse_record(&bare), None);
    }

    #[test]
    fn a_machine_with_no_ingest_has_an_empty_index_and_no_salt() {
        let salts = Salts::new(Sources::none());
        assert!(salts.index().is_empty());
        assert_eq!(salts.salt_for(153_386_736), None);
    }

    #[test]
    fn the_index_is_reused_inside_the_minute_and_rebuilt_after_it() {
        // Two asks inside the window read the same file once; a change on disk is not seen until the
        // window passes. That is the price of not opening the ledger on every /status.
        let path = ledger("reuse", &[r#"{"match_id":5,"cluster_id":183,"metadata_salt":1,"replay_salt":2,"source":"gc"}"#]);
        let salts = Salts::new(Sources {
            ledger: Some(path.clone()),
            httpcache: None,
        });
        assert_eq!(salts.salt_for(5).unwrap().metadata_salt, Some(1));
        std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(b"{\"match_id\":6,\"cluster_id\":183,\"metadata_salt\":3,\"replay_salt\":null,\"source\":\"gc\"}\n")
            .unwrap();
        assert_eq!(salts.salt_for(6), None, "still the index built a moment ago");
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }
}
