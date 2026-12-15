//! `replay-fetch <match id>` — a match id to extracted artifacts, in one command.
//!
//! ```text
//! cargo run --release --bin replay-fetch -- 154432237
//! cargo run --release --bin replay-fetch -- 154432237 --keep-replay
//! cargo run --release --bin replay-fetch -- 154432237 --store /mnt/data/poststats
//! ```
//!
//! A `[[bin]]` entry in `Cargo.toml` is not needed: `src/bin/<name>.rs` is a binary target by itself, and this one
//! links the same library the helper does, so the salt reader, the URL shape, the download with its `Range`
//! resume, the decompressor and the parser are the *same* code that serves the page — not a copy that can drift.
//!
//! What lands where:
//!
//! ```text
//! <store>/matches/<id>/dm3/demo/{0..5}.parquet    the artifacts, in registry order
//! <store>/matches/<id>/dm3/index.json             the index the page reads
//! <store>/matches/<id>/demo.source.json           "replay-fetch" produced them, and when
//! ```
//!
//! The replay is downloaded into `<store>/replays/` (or `$POSTSTATS_REPLAY_DIR`), decompressed beside it, and both
//! are deleted once the artifacts are written — unless `--keep-replay`, or the deletion fails, in which case that
//! is said out loud rather than swallowed.
//!
//! Exit codes: `0` done, `2` no salt, `3` expired (404), `4` disk full, `5` unreadable replay, `6` zero tickers,
//! `7` nothing observed, `8` transport, `9` filesystem, `64` bad usage.

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use poststats_local::cache::Cache;
use poststats_local::fetch_replay::{self, FetchError, Request};
use poststats_local::salts::Sources;
use poststats_local::valve::Valve;

const USAGE: &str = "\
usage: replay-fetch <match id> [--store DIR] [--ledger FILE] [--keep-replay]

  <match id>       the match to fetch, e.g. 154432237
  --store DIR      the data directory (default: $POSTSTATS_LOCAL_DIR, else the helper's XDG location)
  --ledger FILE    the ingest ledger to read salts from (default: the first one found)
  --keep-replay    keep the downloaded replay after the parse (the decompressed twin always goes)
  --help           this text
";

struct Args {
    id: u64,
    store: Option<PathBuf>,
    ledger: Option<PathBuf>,
    keep_replay: bool,
}

/// Hand-rolled rather than a clap dependency: four arguments, and this crate's dependency list is a list of things
/// a Windows build has to compile.
fn parse_args(mut argv: impl Iterator<Item = String>) -> Result<Option<Args>, String> {
    let mut id: Option<u64> = None;
    let mut store = None;
    let mut ledger = None;
    let mut keep_replay = false;
    while let Some(arg) = argv.next() {
        match arg.as_str() {
            "--help" | "-h" => return Ok(None),
            "--keep-replay" => keep_replay = true,
            "--store" => {
                let value = argv.next().ok_or("--store needs a directory")?;
                store = Some(PathBuf::from(value));
            }
            "--ledger" => {
                let value = argv.next().ok_or("--ledger needs a file")?;
                ledger = Some(PathBuf::from(value));
            }
            other if other.starts_with('-') => return Err(format!("unknown flag `{other}`")),
            other => {
                if id.is_some() {
                    return Err(format!("one match id at a time; got `{other}` as well"));
                }
                id = Some(
                    other
                        .parse::<u64>()
                        .map_err(|_| format!("`{other}` is not a match id"))?,
                );
            }
        }
    }
    let id = id.ok_or("a match id is required")?;
    Ok(Some(Args {
        id,
        store,
        ledger,
        keep_replay,
    }))
}

#[tokio::main]
async fn main() -> ExitCode {
    let args = match parse_args(std::env::args().skip(1)) {
        Ok(Some(args)) => args,
        Ok(None) => {
            print!("{USAGE}");
            return ExitCode::SUCCESS;
        }
        Err(why) => {
            eprintln!("replay-fetch: {why}\n\n{USAGE}");
            return ExitCode::from(64);
        }
    };

    let cache = match open_store(args.store).await {
        Ok(cache) => cache,
        Err(why) => {
            eprintln!("replay-fetch: {why}");
            return ExitCode::from(9);
        }
    };
    // The ledger can be named explicitly; everything else (the httpcache, the replay directory) is found the way
    // the helper finds it, so a fetch here and a fetch by the page cannot disagree about where things are.
    let mut sources = Sources::default_paths();
    if args.ledger.is_some() {
        sources.ledger = args.ledger;
    }

    let request = Request {
        id: args.id,
        sources,
        cache,
        // `allowing_replays` because this *is* the download: the helper's flag guards the page's own path.
        valve: Valve::new().allowing_replays(true),
        keep_replay: args.keep_replay,
    };

    match fetch_replay::fetch(request).await {
        Ok(fetched) => {
            println!("{}", fetched.line());
            ExitCode::SUCCESS
        }
        Err(e) => {
            report(&e);
            ExitCode::from(e.code())
        }
    }
}

/// The store, from `--store` when it is given and from the environment otherwise.
///
/// Without `--store` this is `Cache::open()`, the helper's own constructor: it reads `POSTSTATS_LOCAL_DIR` and the
/// platform's data directory, and creates `matches/` and the replay directory. With `--store` it builds the same
/// struct and creates the same directories, so a missing replay directory is a message at the start rather than a
/// surprise after a 300 MB download.
async fn open_store(store: Option<PathBuf>) -> Result<Cache, String> {
    match store {
        None => Cache::open().await.map_err(|e| format!("opening the store: {e}")),
        Some(root) => {
            make_dirs(&root)?;
            Ok(Cache {
                root,
                stamp: poststats_local::queries::STAMP.to_string(),
            })
        }
    }
}

fn make_dirs(root: &Path) -> Result<(), String> {
    for dir in [root.join("matches"), poststats_local::cache::replay_dir_for(root)] {
        std::fs::create_dir_all(&dir).map_err(|e| format!("creating {}: {e}", dir.display()))?;
    }
    Ok(())
}

/// One paragraph, and the thing to do about it. The error types say what happened; this says what a person can do,
/// because "the CDN has no such file" is not actionable on its own.
fn report(e: &FetchError) {
    eprintln!("replay-fetch: {e}");
    match e {
        FetchError::NoSalt { .. } => eprintln!(
            "  the salt is the only address Valve's host takes, and it is not on this machine. Playing the match \
             with the client's *Download replay* button puts it in Steam's httpcache, which is also read."
        ),
        FetchError::Expired { .. } => eprintln!("  replays are kept ~30 days; older matches have no demo anywhere."),
        FetchError::DiskFull { .. } => eprintln!(
            "  free space under the store (or point `--store` / $POSTSTATS_REPLAY_DIR at another disk) and run again."
        ),
        FetchError::Corrupt { .. } => eprintln!(
            "  the bytes that arrived are not a replay and have been deleted, so running again fetches from \
             scratch rather than resuming onto them."
        ),
        FetchError::NoTicks { .. } | FetchError::NoRows { .. } => {
            eprintln!("  nothing was written for this match.")
        }
        FetchError::Transport { .. } => {
            eprintln!("  the bytes that did arrive are kept; running the same command again continues from them.")
        }
        FetchError::Store { .. } => {}
    }
}
