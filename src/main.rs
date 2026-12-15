//! 2D-POSTSTATS Local — a helper that owns a match's data, so the post-game map opens with what is
//! already on disk instead of waiting for the API to ingest the match.
//!
//! It serves three things to the hosted page over `http://127.0.0.1`:
//!   * the match's metadata document, fetched once and kept for ever;
//!   * the eight demo-route artifacts, fetched once as a job and kept for ever;
//!   * a status document and a health document, so the page can say which source answered.
//!
//! It never uploads anything and never leaves loopback. The cache is the archive.

use poststats_local::{cache::Cache, pipeline, queries, server, steam, upstream::Upstream};

const DEFAULT_PORT: u16 = 47615;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let port = std::env::var("POSTSTATS_LOCAL_PORT")
        .ok()
        .and_then(|v| v.trim().parse::<u16>().ok())
        .unwrap_or(DEFAULT_PORT);

    // `--check` answers the only question a person has after installing this: is it wired up? It reads the same
    // sources the server does and prints them, so a report can be pasted into an issue instead of guessed at.
    if std::env::args().any(|a| a == "--check" || a == "--verify") {
        // Exit code, not a Result: a script (and the Windows installer) wants "did it pass", not a Rust error.
        std::process::exit(check(port).await);
    }

    // `--warm [N] [--demos]` is the same pass the helper runs on its own, from a terminal: it fills this store with the
    // newest N matches of the account it knows, so the site's data can be filled before the game is even opened.
    // Documents come from the free sources; `--demos` also submits a provider job per match, which is the expensive
    // half and therefore never the default. It prints what it did and exits, and it is safe to run while the service is
    // running: every write is atomic and every file is rewritten in place.
    let argv: Vec<String> = std::env::args().collect();
    if let Some(at) = argv.iter().position(|a| a == "--warm" || a == "--fill") {
        let want = argv
            .get(at + 1)
            .filter(|a| a.chars().all(|c| c.is_ascii_digit()))
            .and_then(|a| a.parse::<usize>().ok())
            .unwrap_or(pipeline::WARM_COUNT);
        let demos = argv.iter().any(|a| a == "--demos");
        let app = pipeline::App::new().await?;
        let done = app.warm(want, demos).await;
        match done.account {
            Some(me) => println!("account {me} — {} rows of history", done.rows),
            None => println!("no account known yet: play a match, or open the Career page once"),
        }
        println!("  {}", done.why);
        println!(
            "  documents: {} kept, {} already here, {} not on the free sources",
            done.wrote.len(),
            done.held,
            done.skipped
        );
        if demos {
            println!(
                "  demo sets: {} fetched, {} refused",
                done.demoed.len(),
                done.demo_failed
            );
        }
        for id in &done.wrote {
            println!("  kept {id}");
        }
        return Ok(());
    }

    let app = pipeline::App::new().await?;
    // The deferred pull: a match the HUD noted is fetched at +3, +8, +15, +25 and +40 minutes after it was
    // seen, without anyone pressing anything.
    app.start_pulls();
    // And the warm pass: the newest matches of this account are fetched now, so the first open of any of them costs no
    // request at all. It runs after a minute at the earliest, which is long enough for a first `/seen` to name the
    // account on a machine that has never seen one.
    app.start_warm();
    println!(
        "2D-POSTSTATS Local {} — http://127.0.0.1:{port}\n  cache   {}\n  stamp   {} ({} queries), frame cell {} origin {:?} radius {}",
        env!("CARGO_PKG_VERSION"),
        app.cache.root.display(),
        queries::STAMP,
        queries::FAMILIES.len(),
        queries::CELL,
        queries::ORIGIN,
        queries::RADIUS,
    );

    let listener = tokio::net::TcpListener::bind(("127.0.0.1", port)).await?;
    axum::serve(listener, server::router(app))
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
            println!("\nstopped");
        })
        .await?;
    Ok(())
}

/// What this process can see, in the order a person needs it, and a verdict.
///
/// Every line is a fact read from the same functions the server uses — `Install::find`, `Salts::default_paths`,
/// `Cache::open`, `Upstream::new` — so the report cannot drift from the behaviour it describes. Nothing here writes
/// to the store except one empty file it deletes, and nothing leaves the machine.
async fn check(port: u16) -> i32 {
    let mut warns = 0;
    let mut fails = 0;
    println!(
        "2D-POSTSTATS Local {} — setup check\n",
        env!("CARGO_PKG_VERSION")
    );

    // 1. The store: the one thing that must work.
    match Cache::open().await {
        Ok(cache) => {
            let probe = cache.root.join(".check-write");
            let writable = tokio::fs::write(&probe, b"ok").await.is_ok()
                && tokio::fs::remove_file(&probe).await.is_ok();
            let (matches, bytes) = cache.footprint();
            println!(
                "  store      {}  [{}]",
                cache.root.display(),
                if writable { "writable" } else { "NOT WRITABLE" }
            );
            println!("             {matches} match(es), {bytes} B cached");
            if !writable {
                fails += 1;
                println!("             ! the helper cannot write here: set POSTSTATS_LOCAL_DIR to a folder you own");
            }
        }
        Err(e) => {
            fails += 1;
            println!("  store      could not open: {e}");
        }
    }

    // 2. The port. Something already answering `/health` is the normal case when the service is up, and it is a
    // pass, not a conflict: the page needs exactly one helper answering.
    let addr = format!("127.0.0.1:{port}");
    let answered = match tokio::time::timeout(
        std::time::Duration::from_millis(700),
        reqwest::get(format!("http://{addr}/health")),
    )
    .await
    {
        Ok(Ok(reply)) => reply
            .json::<serde_json::Value>()
            .await
            .ok()
            .and_then(|doc| doc.get("name").and_then(|n| n.as_str()).map(str::to_string)),
        _ => None,
    };
    match answered {
        Some(name) => println!("  port       {addr}  [answering as {name}]"),
        None => {
            let free = tokio::net::TcpListener::bind(("127.0.0.1", port)).await.is_ok();
            if free {
                println!("  port       {addr}  [free — nothing is running yet]");
            } else {
                warns += 1;
                println!("  port       {addr}  [in use by something that is not this helper]");
            }
        }
    }

    // 3. Steam, and whether the game is where a local read can find it.
    let install = steam::Install::find();
    match &install.root {
        Some(root) => println!("  steam      {}", root.display()),
        None => {
            warns += 1;
            println!("  steam      not found — set STEAM_ROOT to the folder holding steamapps/");
        }
    }
    match &install.deadlock_root {
        Some(root) => {
            let demos = install.replay_files().len();
            println!("  deadlock   {}", root.display());
            match &install.replays_dir {
                Some(dir) => println!("             replays: {}  [{demos} demo file(s) the game wrote]", dir.display()),
                None => {
                    warns += 1;
                    println!("             replays: no folder; download one in game (Replay > Download) to enable local parses");
                }
            }
        }
        None => {
            warns += 1;
            println!("  deadlock   not found in any Steam library — the map still works, from the provider");
        }
    }
    if let Some(cache) = &install.httpcache {
        println!("             httpcache: {}", cache.display());
    }

    // 4. The ingest's salt ledger, which is what makes a match readable without the provider.
    let sources = poststats_local::salts::Sources::default_paths();
    match &sources.ledger {
        Some(path) => {
            let lines = tokio::fs::read_to_string(path)
                .await
                .map(|text| text.lines().filter(|l| !l.trim().is_empty()).count())
                .unwrap_or(0);
            println!("  ingests    {lines} salt line(s) in {}", path.display());
        }
        None => {
            warns += 1;
            println!("  ingests    no salt ledger — local salt reads are off, so fresh matches cost the provider");
            println!("             (the deadlock-api-ingest tool writes it; without it everything still works)");
        }
    }
    let index = poststats_local::salts::Salts::new(sources).index();
    println!(
        "             index: {} match(es), {} with a replay salt, {} httpcache body(ies)",
        index.len(),
        index.with_replay(),
        index.bodies()
    );

    // 5. The provider, and whether a key travels with the request.
    let up = Upstream::new();
    println!(
        "  provider   {}  [key: {}]",
        up.base(),
        if up.has_key() {
            "in use"
        } else {
            "none — fresh matches get 2/h instead of 20/h"
        }
    );

    println!();
    if fails > 0 {
        println!("verdict: NOT READY — {fails} problem(s) above must be fixed");
        1
    } else if warns > 0 {
        println!("verdict: ready, with {warns} warning(s) — the map works; the warnings are what makes it fast");
        0
    } else {
        println!("verdict: ready — every source is wired up");
        0
    }
}
