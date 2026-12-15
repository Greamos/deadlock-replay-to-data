//! Does the `result` family say what the game's own post-game screen said?
//!
//! The family exists because a replay-only match could not name a winner. So the only honest test is the document the
//! game's post-game screen produced: `match_info.winning_team` (0|1) and, where the mode has one,
//! `match_info.team_score`.
//!
//!     cargo run --release --example result_check -- <result.parquet> <metadata.json>
//!
//! Four things are compared, and each fails on its own:
//!
//! * **the winner**: the artifact's row with `win = 1` must be the document's `winning_team`. On a document with a
//!   winner and an artifact with none, that is a failure and not a "not known" — the replay had the answer;
//! * **the sides**: exactly two rows, teams 0 and 1, and no third team and no duplicate — the same contract `board`
//!   has with `player_slot`;
//! * **the scores**: the document publishes `team_score` only for street brawl, where it is rounds won. When it is
//!   present it must match the artifact's per-side `score`; when it is empty (every normal match) there is nothing to
//!   check and this says so instead of pretending;
//! * **the last second**: `t` must be inside the document's own `duration_s`, because a row stamped past the end of the
//!   match is a row read off the wrong entity.
//!
//! Exits 1 if anything disagrees.

use std::fs::File;
use std::io::Read;

use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::record::RowAccessor;
use serde_json::Value;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let artifact = args
        .next()
        .ok_or("usage: result_check <result.parquet> <metadata.json>")?;
    let document = args
        .next()
        .ok_or("usage: result_check <result.parquet> <metadata.json>")?;

    // ---- the artifact, read by column NAME: a reordering has to fail here rather than compare a score with a team ----
    let reader = SerializedFileReader::new(File::open(&artifact)?)?;
    let descr = reader.metadata().file_metadata().schema_descr();
    let columns: Vec<String> = (0..descr.num_columns())
        .map(|i| descr.column(i).name().to_string())
        .collect();
    let want = ["t", "team", "score", "win"];
    if columns != want {
        return Err(format!("columns are {columns:?}, not {want:?}").into());
    }

    /// One row, as the artifact states it.
    struct Row {
        t: i64,
        team: i64,
        score: i64,
        win: i64,
    }
    let mut rows: Vec<Row> = Vec::new();
    for row in reader.get_row_iter(None)? {
        let row = row?;
        rows.push(Row {
            t: row.get_long(0)?,
            team: row.get_long(1)?,
            score: row.get_long(2)?,
            win: row.get_long(3)?,
        });
    }

    // ---- the document ----
    let mut text = String::new();
    File::open(&document)?.read_to_string(&mut text)?;
    let doc: Value = serde_json::from_str(&text)?;
    let info = &doc["match_info"];
    let winning_team = info["winning_team"].as_i64();
    let duration = info["duration_s"].as_i64().unwrap_or(0);
    let team_score: Vec<i64> = info["team_score"]
        .as_array()
        .map(|a| a.iter().filter_map(|v| v.as_i64()).collect())
        .unwrap_or_default();

    println!("document : mid {}", info["match_id"]);
    println!("           winning_team {winning_team:?}, duration_s {duration}, team_score {team_score:?}");
    println!("artifact : {} row(s)", rows.len());
    for row in &rows {
        println!(
            "           t {:>5}  team {}  score {:>3}  win {}",
            row.t, row.team, row.score, row.win
        );
    }

    let mut faults: Vec<String> = Vec::new();

    // exactly the two sides, once each
    let mut teams: Vec<i64> = rows.iter().map(|r| r.team).collect();
    teams.sort_unstable();
    if teams != vec![0, 1] {
        faults.push(format!("teams are {teams:?}, not [0, 1]: two rows, one per side"));
    }
    let wins: Vec<&Row> = rows.iter().filter(|r| r.win == 1).collect();
    match (winning_team, wins.len()) {
        (Some(doc_side), 1) => {
            if wins[0].team != doc_side {
                faults.push(format!(
                    "artifact says team {} won, the document says {doc_side}",
                    wins[0].team
                ));
            }
        }
        (Some(doc_side), n) => faults.push(format!(
            "{n} rows carry win = 1, and the document names {doc_side}"
        )),
        // An abandoned recording is the one case where "no winner" is the right answer: the document says so too, with
        // no field at all. `team_score` empty is not that case — a normal match has a winner and no score.
        (None, n) => println!("note     : the document names no winner (match_outcome only), {n} artifact rows win"),
    }

    // the score, only where the mode publishes one
    if team_score.is_empty() {
        println!("score    : not published for this mode (team_score is empty), so the artifact's own m_iScore stands unverified");
    } else {
        for (side, doc_score) in team_score.iter().enumerate() {
            if let Some(row) = rows.iter().find(|r| r.team == side as i64) {
                match (side, doc_score) {
                    (_, d) if row.score != *d => {
                        faults.push(format!("team {side}: artifact {0}, document {d}", row.score))
                    }
                    _ => {}
                }
            } else {
                faults.push(format!("the document scores team {side}, the artifact has no row for it"));
            }
        }
    }

    // the last second, inside the match
    for row in &rows {
        if row.t > duration {
            faults.push(format!(
                "team {}: t {} is past the document's duration_s {duration}",
                row.team, row.t
            ));
        }
    }

    if faults.is_empty() {
        println!("\nOK: the result family agrees with the document where the document has an answer");
        Ok(())
    } else {
        for fault in &faults {
            eprintln!("FAIL {fault}");
        }
        std::process::exit(1);
    }
}
