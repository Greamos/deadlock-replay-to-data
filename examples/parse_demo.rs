//! Parse a `.dem` and report what each family produced, so a new family can be measured rather than hoped for.
//!
//!     cargo run --release --example parse_demo -- <file.dem> [out-dir]

use std::path::{Path, PathBuf};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let demo = args.next().expect("usage: parse_demo <file.dem> [out-dir]");
    let out: PathBuf = args
        .next()
        .map(PathBuf::from)
        .unwrap_or_else(|| std::env::temp_dir().join("2dps-parse"));

    let started = std::time::Instant::now();
    let (written, sink) = poststats_local::localdemo::write_out(Path::new(&demo), 0, &out)?;

    println!("parsed in {} ms", started.elapsed().as_millis());
    println!(
        "ticks {} ({}..{}), observations {}, without position {}, pvs leaves {}",
        sink.ticks, sink.first_tick, sink.last_tick, sink.observations, sink.without_position, sink.pvs_leaves
    );
    println!("minion rows capped: {}", sink.minion_rows_capped);
    println!();
    println!("{:<12} {:>10} {:>12} {:>8}", "family", "rows", "bytes", "ms");
    for w in &written {
        println!("{:<12} {:>10} {:>12} {:>8}", w.id, w.rows, w.bytes, w.ms);
    }
    println!("\nwritten to {}", out.display());
    Ok(())
}
