//! A match id in, the compact artifacts out — the whole job, with nothing hand-run in between.
//!
//! ```text
//! cargo run --release --bin replay-fetch -- 154432237
//! ```
//!
//! # What it does, in order
//!
//! 1. **The salt.** `salts::Sources::default_paths()` finds the ingest ledger and Steam's httpcache; the
//!    replay salt and the cluster come from whichever of them knows them. No salt is not a network problem and
//!    is reported as [`FetchError::NoSalt`], before a byte is asked for.
//! 2. **The download.** `valve::Valve::ensure_replay` fetches
//!    `http://replay{cluster}.valve.net/1422450/{id}_{salt}.dem.bz2` into the store's own replay directory —
//!    `cache::replay_paths`, so `POSTSTATS_REPLAY_DIR` and the `{id}.dem.part` name behave exactly as they do
//!    for the helper. Bytes that already arrived are kept and continued with a `Range` request; what is stored
//!    is what Valve serves (a zstd frame under a `.dem` name), which is smaller than the demo inside it and
//!    resumes as easily.
//! 3. **The decompression.** `valve::decode_replay` streams the frame out to `{id}.dem.dec` beside it, and
//!    refuses a body that is not `PBDEMS2` before a parser sees it.
//! 4. **The parse.** `localdemo::parse` — the existing one-pass reader, on a blocking thread, panic-guarded
//!    because a parser crash must be one match's failure and not the process's.
//! 5. **The extraction.** Every family in [`families::REGISTRY`], each asked for its own table, encoded as
//!    parquet in the provider's schema. `extract.rs` documents why a new family is one file plus one line.
//! 6. **The commit.** The artifacts and their `index.json` are written into a staging directory inside the
//!    match's stamp directory and moved into place; the index goes last, because its presence is what says the
//!    set is complete (`cache::Cache::is_complete_sync`). `demo.source.json` then records that this run, not a
//!    provider job, produced them.
//! 7. **The deletion.** The compressed replay and the decompressed twin are removed. They are 310 MB and
//!    476 MB (measured, match 144979884); the whole artifact set for that match is ~8 MB, and the CDN keeps the
//!    replay for 30 days anyway. `--keep-replay` leaves both for a re-parse.
//!
//! Then one line: bytes downloaded, bytes kept, families and rows.
//!
//! # Failure modes, each explicit
//!
//! The rule is one sentence: **a failed run leaves the store as it was.** Nothing is written inside
//! `matches/<id>/<stamp>/` until every family has been extracted and encoded, so there is no state in which a
//! match has half a set — and half a set is worse than none, because `is_complete_sync` would call it finished.
//!
//! | what happened | what you get | what the store keeps |
//! |---|---|---|
//! | no ledger row for the match, or a row with `replay_salt: null` | [`FetchError::NoSalt`], naming which half is missing | nothing new |
//! | the CDN answers 404 (past retention, or a salt that names nothing) | [`FetchError::Expired`] | nothing new |
//! | the device fills up — downloading, decompressing or writing artifacts | [`FetchError::DiskFull`] | nothing new, and the partial replay is deleted to give the space back |
//! | bytes that are not a readable zstd frame, or not a demo inside one | [`FetchError::Corrupt`] | nothing new |
//! | the demo parses to zero tickers | [`FetchError::NoTicks`] | nothing new |
//! | tickers, but no family observed anything | [`FetchError::NoRows`] | nothing new |
//! | a network fault, a timeout, a 5xx | [`FetchError::Transport`] | **the `.part` file**, which is the resume |
//! | anything else on the filesystem | [`FetchError::Store`] | nothing new |
//!
//! The one deliberate exception is resume state: a transport fault leaves `{id}.dem.part` where it is, so the
//! next run continues instead of re-downloading 300 MB. Every other failure removes what this run wrote,
//! including a partial download — after a full disk, keeping the biggest file in the store is the wrong
//! instinct.
//!
//! # What it deliberately does not do
//!
//! * **It does not write `metadata.json`.** That document is Valve's `.meta.bz2` (or the provider's reply) and
//!   belongs to `pipeline`'s metadata paths; this tool produces the artifact set. A match fetched here therefore
//!   has its demo set and no metadata document, which is why nothing here claims the match is "complete".
//! * **It does not merge into a set that is already there** — it replaces one wholesale or not at all, and only
//!   when asked to run.
//! * **It does not talk to the provider**, spend quota, or need an API key: Valve's replay host wants neither,
//!   and the salt is the only address.

use std::path::{Path, PathBuf};
use std::time::Instant;

use crate::cache::{self, Cache};
use crate::localdemo;
use crate::queries;
use crate::salts::{Salt, Sources, Salts};
use crate::valve::{self, VErr, Valve};

pub mod extract;
pub mod families;
#[cfg(test)]
mod tests;

pub use extract::Extractor;

/// Everything a run needs. Built from the environment by the binary, and field by field by the tests, which is
/// why nothing below reaches for an environment variable of its own.
pub struct Request {
    /// The match to fetch.
    pub id: u64,
    /// Where the salt comes from: the ledger and the httpcache, read the way the helper reads them.
    pub sources: Sources,
    /// The store whose layout the artifacts land in, and whose replay directory the download uses.
    pub cache: Cache,
    /// `Valve::new().allowing_replays(true)` for Valve's host; `Valve::at(url)` stands a stub in for it.
    pub valve: Valve,
    /// Keep the downloaded replay instead of deleting it, so a re-parse needs no re-download. The decompressed
    /// twin is never kept: it is 476 MB and remade in about a second.
    pub keep_replay: bool,
}

impl Request {
    /// A run against this machine's ledger, httpcache and store.
    pub fn here(id: u64, cache: Cache) -> Self {
        Self {
            id,
            sources: Sources::default_paths(),
            cache,
            valve: Valve::new().allowing_replays(true),
            keep_replay: false,
        }
    }
}

/// What one successful run cost and produced.
#[derive(Debug)]
pub struct Fetched {
    pub id: u64,
    /// Bytes that had to arrive this run: the file's size minus what was already on disk. The honest reading of
    /// a resumed download, and the file's size when the server ignored the range and sent the whole thing.
    pub downloaded: u64,
    /// Bytes already on disk when this run started. `0` for a fresh download.
    pub resumed_from: u64,
    /// What the artifacts and their index weigh: the "kept" half of the summary.
    pub kept: u64,
    /// The compressed replay that was deleted (`0` when it was kept).
    pub replay_bytes: u64,
    /// The decompressed twin that was deleted.
    pub twin_bytes: u64,
    /// Family id and rows, in artifact order.
    pub families: Vec<(String, usize)>,
    pub rows: usize,
    pub ticks: i64,
    pub first_tick: i64,
    pub last_tick: i64,
    /// Set when `localdemo`'s row cap truncated `minions`, so a short family reads as truncated rather than as a
    /// short match.
    pub minions_capped: bool,
    pub parse_ms: u128,
    pub ms: u128,
}

impl Fetched {
    /// The one line the tool exists to print: bytes downloaded, bytes kept, families and rows.
    pub fn line(&self) -> String {
        let families: Vec<String> = self
            .families
            .iter()
            .map(|(id, rows)| format!("{id} {rows}"))
            .collect();
        format!(
            "match {}: downloaded {} B ({} resumed), kept {} B, {} families / {} rows [{}], ticks {}..{}{}, \
             deleted {} B ({} replay + {} twin), {} ms",
            self.id,
            self.downloaded,
            self.resumed_from,
            self.kept,
            self.families.len(),
            self.rows,
            families.join(", "),
            self.first_tick,
            self.last_tick,
            if self.minions_capped { " (minions capped)" } else { "" },
            self.replay_bytes + self.twin_bytes,
            self.replay_bytes,
            self.twin_bytes,
            self.ms,
        )
    }
}

/// Why there is no replay salt to build a URL from. Two different facts, and the difference is what tells a
/// reader whether the ledger is wrong or the match is simply one this machine never saw.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NoSalt {
    /// No ledger row and no httpcache record for this match: nothing here ever asked Valve for it.
    NotInLedger,
    /// A row exists but carries no replay salt — the ingest fetched the document, never the demo.
    NoReplaySalt,
}

#[derive(Debug)]
pub enum FetchError {
    NoSalt {
        id: u64,
        ledger: Option<PathBuf>,
        why: NoSalt,
    },
    /// The CDN has no such file: past retention, or a salt that names nothing there.
    Expired {
        id: u64,
        cluster: u32,
        salt: u32,
    },
    /// The device is full. Its own variant because it is the one failure whose fix is outside the program.
    DiskFull {
        path: PathBuf,
        why: String,
    },
    /// The bytes are not usable: a frame that will not decode, or no demo inside it.
    Corrupt {
        stage: &'static str,
        why: String,
    },
    /// A demo that parses, with no ticker in it.
    NoTicks {
        id: u64,
        bytes: u64,
    },
    /// Tickers, but no family observed anything: not a match this reader understands.
    NoRows {
        id: u64,
        ticks: i64,
    },
    /// No answer, a timeout, a 5xx, a `416` twice: not a statement about the match, so worth retrying.
    Transport {
        id: u64,
        why: String,
    },
    /// A local filesystem failure that is not a full disk.
    Store {
        path: PathBuf,
        why: String,
    },
}

impl FetchError {
    /// The process exit code, so a script can tell "no salt" from "expired" without parsing English.
    pub fn code(&self) -> u8 {
        match self {
            FetchError::NoSalt { .. } => 2,
            FetchError::Expired { .. } => 3,
            FetchError::DiskFull { .. } => 4,
            FetchError::Corrupt { .. } => 5,
            FetchError::NoTicks { .. } => 6,
            FetchError::NoRows { .. } => 7,
            FetchError::Transport { .. } => 8,
            FetchError::Store { .. } => 9,
        }
    }

    /// Whether running the same command again could plausibly work. Only the transient one.
    pub fn retryable(&self) -> bool {
        matches!(self, FetchError::Transport { .. })
    }
}

impl std::fmt::Display for FetchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            FetchError::NoSalt { id, ledger, why } => {
                let where_ = ledger
                    .as_ref()
                    .map(|p| p.display().to_string())
                    .unwrap_or_else(|| "no ledger on this machine".to_string());
                match why {
                    NoSalt::NotInLedger => write!(
                        f,
                        "match {id} is not in the ingest ledger ({where_}): no salt, so no replay. Valve keeps \
                         replays for ~30 days after a match."
                    ),
                    NoSalt::NoReplaySalt => write!(
                        f,
                        "match {id} has a ledger row in {where_} but its `replay_salt` is null: the ingest \
                         fetched the document, never the demo, so there is no URL to ask for."
                    ),
                }
            }
            FetchError::Expired { id, cluster, salt } => write!(
                f,
                "the CDN answered 404 for match {id}: replay{cluster}.valve.net has no {id}_{salt}.dem.bz2. \
                 Past the ~30-day retention, or a replay_salt that names no file."
            ),
            FetchError::DiskFull { path, why } => write!(
                f,
                "no space left on the device holding {}: {why}. Nothing was written; free some space and run \
                 again.",
                path.display()
            ),
            FetchError::Corrupt { stage, why } => {
                write!(f, "the replay is unreadable at {stage}: {why}")
            }
            FetchError::NoTicks { id, bytes } => write!(
                f,
                "match {id}: the demo ({bytes} B) parsed to zero tickers — not a replay of this game, or \
                 truncated."
            ),
            FetchError::NoRows { id, ticks } => write!(
                f,
                "match {id}: {ticks} tickers parsed but no family observed anything — not a match this reader \
                 understands."
            ),
            FetchError::Transport { id, why } => write!(f, "match {id}: {why}"),
            FetchError::Store { path, why } => write!(f, "{}: {why}", path.display()),
        }
    }
}

impl std::error::Error for FetchError {}

/// A replay on disk, ready to decompress.
pub struct Download {
    /// The file as Valve served it: a zstd frame under a `.dem` name.
    pub path: PathBuf,
    /// Its size.
    pub bytes: u64,
    /// What was already in the `.part` file when this run asked: the resume point.
    pub resumed_from: u64,
}

/// A match id → its artifacts on disk, or an error that names what happened and a store that has not changed.
pub async fn fetch(request: Request) -> Result<Fetched, FetchError> {
    let Request {
        id,
        sources,
        cache,
        valve,
        keep_replay,
    } = request;
    let started = Instant::now();

    // 1. The salt, before anything is asked for.
    let salt = resolve_salt(id, &sources)?;

    // A `.dem.dec` left behind by a run that was killed mid-parse: it is always a temporary of this match and it
    // is remade from the replay in about a second, so 324 MB of it (measured) is a thing to delete, not to keep.
    let stale_twin = cache
        .replay_paths(id)
        .1
        .with_file_name(format!("{id}.dem.dec"));
    let _ = std::fs::remove_file(&stale_twin);

    // 2. The replay. `download` owns the resume rules and, for a failed download, the cleanup.
    let download = download(id, &salt, &cache, &valve).await?;

    // 3. Everything after a successful download, so a failure can put the store back the way it was. The
    //    decompressed twin is the parse's to remove on every path out of it, which is why it is not handled
    //    here: a twin left behind after a failed parse is 476 MB of nothing.
    let twin = download.path.with_file_name(format!("{id}.dem.dec"));
    let extracted = match extract_all(id, &download.path, &twin).await {
        Ok(extracted) => extracted,
        Err(e) => {
            clean_up(&download.path, keep_replay, &e);
            return Err(e);
        }
    };

    // 4. The commit: a staging directory, then the moves, the index last. A failure here removes the staging
    //    directory and leaves whatever set was already in the store alone.
    let committed = match write_artifacts(&cache, id, &extracted.families, &extracted.names) {
        Ok(committed) => committed,
        Err(e) => {
            clean_up(&download.path, keep_replay, &e);
            return Err(e);
        }
    };

    // 5. The replay and its twin have done their job.
    let replay_bytes = if keep_replay {
        0
    } else {
        let size = std::fs::metadata(&download.path)
            .map(|m| m.len())
            .unwrap_or(download.bytes);
        match std::fs::remove_file(&download.path) {
            Ok(()) => size,
            Err(e) => {
                eprintln!("[replay-fetch] leaving {}: {e}", download.path.display());
                0
            }
        }
    };

    Ok(Fetched {
        id,
        downloaded: download.bytes.saturating_sub(download.resumed_from),
        resumed_from: download.resumed_from,
        kept: committed.kept,
        replay_bytes,
        twin_bytes: extracted.twin_bytes,
        families: committed
            .families
            .iter()
            .map(|w| (w.id.to_string(), w.rows))
            .collect(),
        rows: committed.families.iter().map(|w| w.rows).sum(),
        ticks: extracted.ticks,
        first_tick: extracted.first_tick,
        last_tick: extracted.last_tick,
        minions_capped: extracted.minions_capped,
        parse_ms: extracted.parse_ms,
        ms: started.elapsed().as_millis(),
    })
}

/// The salt, or the reason there is none. Reads the ledger and the httpcache through `salts`, which is the one
/// place that knows where both live and how their rows merge.
pub fn resolve_salt(id: u64, sources: &Sources) -> Result<Salt, FetchError> {
    match Salts::new(sources.clone()).salt_for(id) {
        None => Err(FetchError::NoSalt {
            id,
            ledger: sources.ledger.clone(),
            why: NoSalt::NotInLedger,
        }),
        Some(salt) if !salt.has_replay() => Err(FetchError::NoSalt {
            id,
            ledger: sources.ledger.clone(),
            why: NoSalt::NoReplaySalt,
        }),
        Some(salt) => Ok(salt),
    }
}

/// The download half, split out so a test can exercise `Range` resume against a stub without a 300 MB demo, and
/// so the flow reads as five steps instead of one long one.
pub async fn download(
    id: u64,
    salt: &Salt,
    cache: &Cache,
    valve: &Valve,
) -> Result<Download, FetchError> {
    let (part, done) = cache.replay_paths(id);
    // What is already on disk, either name: a `.part` is a download that stopped, a `.dem` is one that finished.
    // `ensure_replay` treats both as progress, and the summary must not report a file that was already whole as
    // bytes this run downloaded — measured the misreport on a re-run and fixed it here.
    let already = std::fs::metadata(&done)
        .map(|m| m.len())
        .or_else(|_| std::fs::metadata(&part).map(|m| m.len()))
        .unwrap_or(0);
    match valve.ensure_replay(id, salt, &part, &done).await {
        Ok(bytes) => Ok(Download {
            path: done,
            bytes,
            resumed_from: already.min(bytes),
        }),
        Err(e) => Err(download_error(id, salt, e, &part)),
    }
}

/// A download failure, classified, with the cleanup each one wants.
fn download_error(id: u64, salt: &Salt, e: VErr, part: &Path) -> FetchError {
    match e {
        // The part is the resume: a bad minute must not cost 300 MB.
        VErr::Transport(why) => FetchError::Transport { id, why },
        VErr::Busy => FetchError::Transport {
            id,
            why: "another replay is downloading in this process".to_string(),
        },
        VErr::NotFound => {
            let _ = std::fs::remove_file(part);
            FetchError::Expired {
                id,
                cluster: salt.cluster,
                salt: salt.replay_salt.unwrap_or(0),
            }
        }
        VErr::Full(why) => {
            // Free the space the retry needs; a partial 300 MB file is the problem, not the progress.
            let _ = std::fs::remove_file(part);
            FetchError::DiskFull {
                path: part.to_path_buf(),
                why,
            }
        }
        VErr::Corrupt(why) => {
            let _ = std::fs::remove_file(part);
            FetchError::Corrupt {
                stage: "the container Valve served",
                why,
            }
        }
        VErr::Refused(why) => FetchError::Transport {
            id,
            why: why.to_string(),
        },
        VErr::NotEnabled => FetchError::Transport {
            id,
            why: "replay downloads are off for this `Valve` (see `allowing_replays`)".to_string(),
        },
    }
}

/// One family, as the parse produced it: the extractor that made it, its rows, and its bytes.
struct Family {
    extractor: &'static dyn Extractor,
    rows: usize,
    bytes: Vec<u8>,
}

/// Everything the parse produced, before any of it touches the store.
struct Extracted {
    families: Vec<Family>,
    /// The replay's own twelve names: `localdemo::Sink::names`, carried here so the index can publish them. It is the
    /// same list a local parse publishes, because it comes from the same table.
    names: Vec<localdemo::PlayerName>,
    ticks: i64,
    first_tick: i64,
    last_tick: i64,
    /// Bytes of the decompressed twin this run made and deleted.
    twin_bytes: u64,
    minions_capped: bool,
    parse_ms: u128,
}

/// Decompress, parse, extract — on a blocking thread, because it is seconds of CPU and 476 MB of disk, and
/// because every way out of here has to remove the twin.
async fn extract_all(id: u64, replay: &Path, twin: &Path) -> Result<Extracted, FetchError> {
    let (replay, twin, at) = (replay.to_path_buf(), twin.to_path_buf(), twin.to_path_buf());
    match tokio::task::spawn_blocking(move || extract_blocking(id, &replay, &twin)).await {
        Ok(result) => result,
        Err(e) => Err(FetchError::Store {
            path: at,
            why: format!("the parse task did not finish: {e}"),
        }),
    }
}

fn extract_blocking(id: u64, replay: &Path, twin: &Path) -> Result<Extracted, FetchError> {
    let decoded = valve::decode_replay(replay, twin).map_err(|e| match e {
        VErr::Full(why) => FetchError::DiskFull {
            path: twin.to_path_buf(),
            why,
        },
        VErr::Corrupt(why) => FetchError::Corrupt {
            stage: "the decompressed body",
            why,
        },
        VErr::Transport(why) => FetchError::Store {
            path: twin.to_path_buf(),
            why,
        },
        other => FetchError::Corrupt {
            stage: "the decompressed body",
            why: other.to_string(),
        },
    })?;
    let shown = decoded.path.display().to_string();

    // A parser crash is one match's problem: caught, so this reports `Corrupt` instead of dying three hundred
    // frames into `boon`.
    let started = Instant::now();
    let outcome =
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| localdemo::parse(&decoded.path)));
    let parse_ms = started.elapsed().as_millis();

    // The twin is 310 MB in and 476 MB out, and it is remade in about a second: it goes now, whatever the parse
    // decided, so nothing below has to remember to do it.
    let twin_bytes = if decoded.temp {
        let bytes = decoded.bytes;
        if let Err(e) = std::fs::remove_file(&decoded.path) {
            eprintln!("[replay-fetch] leaving {shown}: {e}");
        }
        bytes
    } else {
        0
    };

    let sink = match outcome {
        Ok(Ok(sink)) => sink,
        Ok(Err(e)) => {
            return Err(FetchError::Corrupt {
                stage: "the parse",
                why: format!("{shown}: {e}"),
            })
        }
        Err(_) => {
            return Err(FetchError::Corrupt {
                stage: "the parse",
                why: format!("the parser panicked on {shown}"),
            })
        }
    };

    // Every family in the registry, each asked for its own table. `extract.rs` documents why this loop is the
    // only place families are enumerated.
    let mut families: Vec<Family> = Vec::new();
    for extractor in families::REGISTRY.iter().copied() {
        let why = |e: anyhow::Error| FetchError::Corrupt {
            stage: "the extraction",
            why: format!("{}: {e}", extractor.id()),
        };
        let table = extractor.table(&sink).map_err(why)?;
        let rows = table.rows();
        let bytes = extractor.artifact(&table).map_err(why)?;
        families.push(Family {
            extractor,
            rows,
            bytes,
        });
    }

    let rows: usize = families.iter().map(|f| f.rows).sum();
    check_parse(id, sink.ticks, rows, decoded.bytes)?;

    Ok(Extracted {
        families,
        names: sink.names(),
        ticks: sink.ticks,
        first_tick: sink.first_tick,
        last_tick: sink.last_tick,
        twin_bytes,
        minions_capped: sink.minion_rows_capped,
        parse_ms,
    })
}

/// Whether a parse is a match at all. Two failures worth naming: no ticker (nothing was decoded) and no
/// observation in any family (decoded, but not this game's entities). Both used to reach the page as a set of
/// empty artifacts, which it draws as an empty map.
fn check_parse(id: u64, ticks: i64, rows: usize, bytes: u64) -> Result<(), FetchError> {
    if ticks == 0 {
        return Err(FetchError::NoTicks { id, bytes });
    }
    if rows == 0 {
        return Err(FetchError::NoRows { id, ticks });
    }
    Ok(())
}

/// What one artifact cost, for the summary and the index.
struct Written {
    id: &'static str,
    rows: usize,
}

/// What the store now holds: the families it lists, and what they and their two documents weigh.
struct Committed {
    families: Vec<Written>,
    kept: u64,
}

/// Stage every artifact and document beside the target, then commit them with renames.
///
/// The staging directory is inside the stamp directory so every rename is on one filesystem, and the order at
/// the end is deliberate: `demo/` first, then `index.json` — the index's presence is what says the set is
/// complete, so it goes last, and a run that dies between the two leaves artifacts with no index, which every
/// reader here treats as "not done" rather than as a match to draw.
fn write_artifacts(
    cache: &Cache,
    id: u64,
    families: &[Family],
    names: &[localdemo::PlayerName],
) -> Result<Committed, FetchError> {
    let staged = cache.stamp_dir(id).join(format!(".staged-{}", std::process::id()));
    match stage(cache, id, families, names, &staged) {
        Ok(committed) => Ok(committed),
        Err(e) => {
            // Nothing has been moved into place yet: the store is exactly as it was, minus a directory nobody
            // reads.
            let _ = std::fs::remove_dir_all(&staged);
            Err(e)
        }
    }
}

fn stage(
    cache: &Cache,
    id: u64,
    families: &[Family],
    names: &[localdemo::PlayerName],
    staged: &Path,
) -> Result<Committed, FetchError> {
    let staged_demo = staged.join("demo");
    std::fs::create_dir_all(&staged_demo).map_err(|e| io_err(&staged_demo, e))?;

    let mut written: Vec<Written> = Vec::new();
    let mut index_families: Vec<serde_json::Value> = Vec::new();
    let mut kept: u64 = 0;
    for (idx, family) in families.iter().enumerate() {
        let path = staged_demo.join(format!("{idx}.parquet"));
        std::fs::write(&path, &family.bytes).map_err(|e| io_err(&path, e))?;
        let extractor = family.extractor;
        index_families.push(serde_json::json!({
            "id": extractor.id(),
            "s": extractor.s(),
            "est": extractor.est(),
            "artifact": format!("/match/{id}/demo/{idx}.parquet"),
            "bytes": family.bytes.len(),
        }));
        kept += family.bytes.len() as u64;
        written.push(Written {
            id: extractor.id(),
            rows: family.rows,
        });
    }

    // The index the page reads: the document `pipeline::write_demo_set` writes for a parse, so a set fetched here
    // and a set written by that path differ in nothing but the absence of `job_id`.
    let mut index = serde_json::json!({
        "v": 2,
        "q": queries::STAMP,
        "mid": id,
        "cell": queries::CELL,
        "off": queries::ORIGIN,
        "radius": queries::RADIUS,
        // the frame the rows are in (`world + this pair`), so a reader never has to carry its own copy of it: `off` is
        // the translation the SQL applies and differs from this by WORLD_HALF
        "shift": localdemo::frame(),
        "fetched_at": cache::now(),
        "families": index_families,
    });
    // The names the replay carries, in the same place and for the same reason a local parse puts them there: twelve
    // strings that never repeat, read beside the artifacts and not out of them. Absent when the table named nobody.
    if !names.is_empty() {
        if let Some(map) = index.as_object_mut() {
            map.insert("players".into(), serde_json::json!(names));
        }
    }
    let staged_index = staged.join("index.json");
    let index_bytes = serde_json::to_vec(&index).map_err(|e| FetchError::Store {
        path: staged_index.clone(),
        why: e.to_string(),
    })?;
    std::fs::write(&staged_index, &index_bytes).map_err(|e| io_err(&staged_index, e))?;
    kept += index_bytes.len() as u64;

    // The producer record, in the match directory beside `metadata.source`. `server.rs` reports it as
    // `demo_source`, so a reader can tell a parse from a job without guessing.
    let record = serde_json::json!({
        "source": "replay-fetch",
        "families": families.len(),
        "rows": written.iter().map(|w| w.rows).sum::<usize>(),
        "at": cache::now(),
    });
    let staged_record = staged.join("demo.source.json");
    let record_bytes = serde_json::to_vec(&record).map_err(|e| FetchError::Store {
        path: staged_record.clone(),
        why: e.to_string(),
    })?;
    std::fs::write(&staged_record, &record_bytes).map_err(|e| io_err(&staged_record, e))?;
    kept += record_bytes.len() as u64;

    // The commit. An existing set is replaced wholesale: artifacts from two runs under one index are a set no
    // reader can attribute. It is *replaced*, not deleted-then-written: the old directory is moved aside first
    // and removed only once the new one is in place, so the one-syscall-wide gap where `demo/` does not exist
    // still leaves the previous artifacts recoverable beside it as `.replaced-*`.
    let demo_dir = cache.demo_dir(id);
    let replaced = demo_dir.with_file_name(format!(".replaced-{}", std::process::id()));
    let had_demo = demo_dir.exists();
    if had_demo {
        std::fs::rename(&demo_dir, &replaced).map_err(|e| io_err(&demo_dir, e))?;
    }
    if let Err(e) = std::fs::rename(&staged_demo, &demo_dir) {
        // Put the old set back where it was: a failed commit must not lose the set it was replacing.
        if had_demo {
            let _ = std::fs::rename(&replaced, &demo_dir);
        }
        return Err(io_err(&demo_dir, e));
    }
    let _ = std::fs::remove_dir_all(&replaced);
    let index_at = cache.index_path(id);
    std::fs::rename(&staged_index, &index_at).map_err(|e| io_err(&index_at, e))?;
    let record_at = cache.demo_source_path(id);
    std::fs::rename(&staged_record, &record_at).map_err(|e| io_err(&record_at, e))?;
    let _ = std::fs::remove_dir(staged);
    Ok(Committed {
        families: written,
        kept,
    })
}

/// Remove what this run wrote after a failure, so a failed run leaves the store as it was.
///
/// The twin is already gone (`extract_blocking` removes it before it can fail), the `.part` file is `download`'s
/// decision, and the staging directory is removed where it is made. What is left to do here is the replay
/// itself: 310 MB of a match whose artifacts do not exist.
fn clean_up(replay: &Path, keep_replay: bool, failure: &FetchError) {
    // A full disk is the one case where keeping the biggest file is the wrong instinct, so it overrides
    // `--keep-replay`.
    let remove = matches!(failure, FetchError::DiskFull { .. }) || !keep_replay;
    if remove {
        if let Err(e) = std::fs::remove_file(replay) {
            if e.kind() != std::io::ErrorKind::NotFound {
                eprintln!("[replay-fetch] leaving {}: {e}", replay.display());
            }
        }
    }
}

fn io_err(path: &Path, e: std::io::Error) -> FetchError {
    if valve::disk_full(&e) {
        FetchError::DiskFull {
            path: path.to_path_buf(),
            why: e.to_string(),
        }
    } else {
        FetchError::Store {
            path: path.to_path_buf(),
            why: e.to_string(),
        }
    }
}
