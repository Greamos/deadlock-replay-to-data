//! Dump a demo artifact's rows, so a coordinate can be checked against the map's frame.
//!
//! The page draws creeps, neutrals and objectives from these parquet files, and the owner reports they do not line up
//! with the map. The only way to tell a wrong frame from a wrong transform is to put a row's numbers beside another
//! source's numbers for the same match, which is what this prints.
//!
//!     cargo run --release --example dump_parquet -- <file.parquet> [rows]

use parquet::file::reader::{FileReader, SerializedFileReader};
use std::fs::File;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let path = args.next().expect("usage: dump_parquet <file.parquet> [rows]");
    let want: usize = args.next().and_then(|n| n.parse().ok()).unwrap_or(6);

    let file = File::open(&path)?;
    let reader = SerializedFileReader::new(file)?;
    let schema = reader.metadata().file_metadata().schema_descr();
    print!("columns:");
    for i in 0..schema.num_columns() {
        print!(" {}", schema.column(i).name());
    }
    println!();

    let rows = reader.get_row_iter(None)?;
    let mut shown = 0usize;
    let mut total = 0usize;
    for row in rows {
        let row = row?;
        total += 1;
        if shown < want {
            println!("{row}");
            shown += 1;
        }
    }
    println!("rows: {total}");
    Ok(())
}
