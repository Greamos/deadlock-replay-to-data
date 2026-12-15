//! Parse one `.dem` into the five demo families and write them where a cache would put them.
//!
//!     cargo run --release --bin localdemo -- /tmp/demonline/144979884.dem [out]
//!
//! Prints one line per family — rows, bytes, elapsed ms — then the totals and the peak resident set, which
//! is the number that decides whether this runs at fetch time or lazily. Artifacts are written under
//! `<out>/<match>/` (default `/tmp/demonline/out`): `demo.json` beside `0.parquet` … in the same shape the
//! provider's job leaves behind.

use std::path::PathBuf;
use std::time::Instant;

use poststats_local::localdemo;

/// Peak resident set in KiB, from `/proc` — where there is no `/proc` this is `None` rather than a 0, because a
/// `0.0 MiB` printed by a Windows build reads like a measurement and is not one.
fn peak_kib() -> Option<u64> {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("VmHWM:"))
                .and_then(|l| l.split_whitespace().nth(1).map(|v| v.to_string()))
        })
        .and_then(|v| v.parse().ok())
}

fn main() -> anyhow::Result<()> {
    let mut args = std::env::args().skip(1);
    let demo = args
        .next()
        .ok_or_else(|| anyhow::anyhow!("usage: localdemo <demo.dem> [out-dir]"))?;
    let out = PathBuf::from(args.next().unwrap_or_else(|| "/tmp/demonline/out".to_string()));
    let demo = PathBuf::from(demo);
    let mid = localdemo::match_id(&demo);
    let dir = out.join(mid.to_string());

    // ASCII only: this line is the first thing a Windows console prints, and `→` is mojibake in a `cmd.exe`
    // window whose code page is 437/850.
    println!(
        "localdemo {} -> {}{}",
        demo.display(),
        dir.display(),
        if mid == 0 {
            "  (no match id in the file name)"
        } else {
            ""
        }
    );
    println!(
        "frame: cell {} origin {:?} radius {} | shift {:?}",
        poststats_local::queries::CELL,
        poststats_local::queries::ORIGIN,
        poststats_local::queries::RADIUS,
        localdemo::frame(),
    );

    let started = Instant::now();
    let (written, sink) = localdemo::write_out(&demo, mid, &dir)?;
    // The index the page reads. The cache writes this document as `index.json`; a directory outside it keeps
    // the same bytes under the name the fetch path uses, `demo.json`. The replay's own names travel in it, which is
    // how a match read from a file gets its twelve names without asking the provider for anything.
    let names = sink.names();
    let index = localdemo::demo_index(mid, &written, &names);
    let index_path = dir.join("demo.json");
    std::fs::write(&index_path, serde_json::to_vec(&index)?)?;
    let total = started.elapsed();

    println!(
        "\n{:<12} {:>3} {:>5} {:>7} {:>9} {:>8}",
        "family", "s", "est", "rows", "bytes", "ms"
    );
    let mut rows = 0usize;
    let mut bytes = 0usize;
    for w in &written {
        println!(
            "{:<12} {:>3} {:>5} {:>7} {:>9} {:>8}",
            w.id, w.s, w.est, w.rows, w.bytes, w.ms
        );
        rows += w.rows;
        bytes += w.bytes;
    }
    println!(
        "\n{:<22} {:>5} {:>7} {:>9}",
        "total", "", rows, bytes
    );
    println!("index        {}", index_path.display());
    // Twelve on a match whose `userinfo` table resolves through the board; 0 is the honest answer for a replay that
    // names nobody, and it is printed so that "the names are blank" has a number to look at.
    println!("names        {}", names.len());
    println!("ticks        {} ({}..{})", sink.ticks, sink.first_tick, sink.last_tick);
    println!(
        "observations {} ({} carried no position)",
        sink.observations, sink.without_position
    );
    println!("elapsed      {} ms", total.as_millis());
    match peak_kib() {
        Some(kib) => println!("peak rss     {:.1} MiB", kib as f64 / 1024.0),
        None => println!("peak rss     n/a on this platform (no /proc)"),
    }
    Ok(())
}
