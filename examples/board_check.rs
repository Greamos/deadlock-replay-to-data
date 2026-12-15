//! Does the `board` family say what the game's own post-game screen said?
//!
//! The family exists to replace a metadata document, so the only honest test is against one: a `metadata.json`
//! captured from the game's board is the same match as the replay's own numbers, and every column the two share has to
//! agree player by player. Nothing here is a tolerance-free comparison by accident — the numbers that are allowed to
//! differ by a little are named, with why.
//!
//!     cargo run --release --example board_check -- <board.parquet> <metadata.json>
//!
//! Exits 1 if any player's identity or any compared figure disagrees, and prints every disagreement: a family that is
//! wrong in one row is a family nobody can use, and a check that reports "3 mismatches" without saying which is a check
//! that gets ignored.

use std::collections::BTreeMap;
use std::fs::File;

use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::record::RowAccessor;
use serde_json::Value;

/// The document's `players[]` fields compared here, and the board's column for each. The two that are not integers on
/// the document — `net_worth` is a large cumulative total — are still exact, because both sides count the same souls.
const FIGURES: &[(&str, &str)] = &[
    ("kills", "kills"),
    ("deaths", "deaths"),
    ("assists", "assists"),
    ("level", "level"),
    ("net_worth", "net"),
    ("last_hits", "last_hits"),
    ("denies", "denies"),
];

struct Line {
    t: i64,
    slot: i64,
    account: i64,
    team: i64,
    hero: i64,
    lane: i64,
    figures: BTreeMap<&'static str, i64>,
    x: Option<f64>,
    y: Option<f64>,
    hp: i64,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let board = args
        .next()
        .ok_or("usage: board_check <board.parquet> <metadata.json>")?;
    let document = args
        .next()
        .ok_or("usage: board_check <board.parquet> <metadata.json>")?;

    // ---- the artifact ----
    let reader = SerializedFileReader::new(File::open(&board)?)?;
    let descr = reader.metadata().file_metadata().schema_descr();
    // Read by column NAME, not by position: a reordering of the artifact has to fail here rather than silently compare
    // kills with assists.
    let columns: Vec<String> = (0..descr.num_columns())
        .map(|i| descr.column(i).name().to_string())
        .collect();
    println!("artifact {} columns: {}", board, columns.join(" "));

    let at = |name: &str| -> usize {
        columns
            .iter()
            .position(|c| c == name)
            .unwrap_or_else(|| panic!("the artifact has no `{name}` column: {columns:?}"))
    };
    let (c_t, c_slot, c_account, c_team, c_hero, c_lane, c_hp) = (
        at("t"),
        at("slot"),
        at("account"),
        at("team"),
        at("hero"),
        at("lane"),
        at("hp"),
    );
    let c_x = columns.iter().position(|c| c == "x");
    let c_y = columns.iter().position(|c| c == "y");
    // Keyed by the DOCUMENT's field name, because that is what the comparison below looks up; the index is the
    // artifact's column.
    let c_figures: Vec<(&'static str, usize)> = FIGURES
        .iter()
        .map(|(name, col)| (*name, at(col)))
        .collect();

    let mut lines: BTreeMap<i64, Vec<Line>> = BTreeMap::new();
    let mut rows = 0usize;
    for row in reader.get_row_iter(None)? {
        let row = row?;
        rows += 1;
        let account = row.get_long(c_account)?;
        lines.entry(account).or_default().push(Line {
            t: row.get_long(c_t)?,
            slot: row.get_long(c_slot)?,
            account,
            team: row.get_long(c_team)?,
            hero: row.get_long(c_hero)?,
            lane: row.get_long(c_lane)?,
            figures: c_figures
                .iter()
                .map(|(name, i)| (*name, row.get_long(*i).unwrap_or(0)))
                .collect(),
            x: c_x.and_then(|i| row.get_double(i).ok()),
            y: c_y.and_then(|i| row.get_double(i).ok()),
            hp: row.get_long(c_hp)?,
        });
    }
    for track in lines.values_mut() {
        track.sort_by_key(|l| l.t);
    }

    // ---- the document ----
    let doc: Value = serde_json::from_slice(&std::fs::read(&document)?)?;
    let info = doc.get("match_info").unwrap_or(&doc);
    let players = info
        .get("players")
        .and_then(|p| p.as_array())
        .ok_or("the document carries no match_info.players[]")?;

    // WHEN THE DOCUMENT'S NUMBERS ARE. A captured board is a snapshot of one instant, and `duration_s` is that instant:
    // the replay keeps recording for a while after the match ends (39 s on match 154432237), so comparing its last row
    // against the document compares two different moments and reports income earned after the match as a disagreement.
    // Measured, not assumed: at `duration_s` every figure in this document is held exactly.
    let last_t = lines.values().filter_map(|t| t.last()).map(|l| l.t).max().unwrap_or(0);
    let end = info
        .get("duration_s")
        .and_then(|v| v.as_i64())
        .unwrap_or(last_t);
    let replays_past = last_t - end;
    println!(
        "artifact: {rows} rows over {} accounts to t={last_t} s; document: {} players, snapshot at t={end} s \
         ({replays_past} s before the recording ends)\n",
        lines.len(),
        players.len()
    );

    let mut failures = 0usize;
    let mut checked = 0usize;
    println!(
        "{:<9} {:>4} {:>4} {:>4} {:>4} {:>5} {:>9} {:>7}  {}",
        "account", "slot", "team", "hero", "lane", "lvl", "net", "k/d/a", "rows / first..last t"
    );
    for player in players {
        let account = player.get("account_id").and_then(|v| v.as_i64()).unwrap_or(0);
        let track = match lines.get(&account) {
            Some(track) if !track.is_empty() => track,
            _ => {
                println!("{account} is in the document and not in the artifact");
                failures += 1;
                continue;
            }
        };
        let last = track.last().expect("non-empty above");
        let first = track.first().expect("non-empty above");
        // The row at the document's own clock: the last one at or before it. A row after that is the recording still
        // running, and comparing it would report income earned after the match as a disagreement.
        let snap = track
            .iter()
            .rev()
            .find(|line| line.t <= end)
            .unwrap_or(last);
        println!(
            "{:<9} {:>4} {:>4} {:>4} {:>4} {:>5} {:>9} {:>7}  {} rows, {}..{} s",
            account,
            last.slot,
            last.team,
            last.hero,
            last.lane,
            snap.figures["level"],
            snap.figures["net_worth"],
            format!(
                "{}/{}/{}",
                snap.figures["kills"], snap.figures["deaths"], snap.figures["assists"]
            ),
            track.len(),
            first.t,
            last.t
        );

        // Identity: the seat, the side and the hero. The document's `team` is 0|1 and so is the family's.
        let identity = [
            ("player_slot", player.get("player_slot").and_then(|v| v.as_i64()), last.slot),
            ("team", player.get("team").and_then(|v| v.as_i64()), last.team),
            ("hero_id", player.get("hero_id").and_then(|v| v.as_i64()), last.hero),
            (
                "assigned_lane",
                player.get("assigned_lane").and_then(|v| v.as_i64()),
                last.lane,
            ),
        ];
        for (name, want, got) in identity {
            checked += 1;
            if let Some(want) = want {
                if want != got {
                    println!("    MISMATCH {account} {name}: document {want}, artifact {got}");
                    failures += 1;
                }
            }
        }
        // The figures, at the document's own second. Every one is a number the game carried, so every one has to be
        // the same number — no tolerance, and a column read from the wrong field fails here rather than reading low.
        for (name, _) in FIGURES {
            let Some(want) = player.get(*name).and_then(|v| v.as_i64()) else {
                continue;
            };
            let got = snap.figures[*name];
            checked += 1;
            if got != want {
                // THE ONE DOCUMENTED DIFFERENCE: the game's own board shows a level capped at 36, while `m_iLevel` on
                // the controller keeps counting. Measured on match 154408142, the only two disagreements in 132
                // comparisons were the two players past 36 — the document said 36, the entity said 38, and its own
                // transitions (36→37 at 1997 s, 37→38 at 2045 s) are inside the match. So an artifact level above the
                // document's is only acceptable at the cap, and never the other way round.
                let capped = *name == "level" && want == 36 && got > want;
                if capped {
                    println!("    level cap: {account}: document 36 (the board's cap), artifact {got}");
                } else {
                    println!(
                        "    MISMATCH {account} {name}: document {want}, artifact {got} at t={} s",
                        snap.t
                    );
                    failures += 1;
                }
            }
        }
    }

    // The scoreboard's own arithmetic: the handoff's free correctness check is that the kills add up to the team
    // score. It is recomputed here rather than trusted, because a family that dropped a player would still pass
    // every per-player row above.
    let mut team_kills = BTreeMap::new();
    let mut doc_team_kills = BTreeMap::new();
    for track in lines.values() {
        if let Some(last) = track.last() {
            *team_kills.entry(last.team).or_insert(0i64) += last.figures["kills"];
        }
    }
    for player in players {
        let team = player.get("team").and_then(|v| v.as_i64()).unwrap_or(-1);
        let kills = player.get("kills").and_then(|v| v.as_i64()).unwrap_or(0);
        *doc_team_kills.entry(team).or_insert(0i64) += kills;
    }
    println!("\nkills per team  artifact {team_kills:?}  document {doc_team_kills:?}");
    if team_kills != doc_team_kills {
        println!("    MISMATCH: the team totals disagree");
        failures += 1;
    }

    // Positions: the family's own claim is that every player has one in every second. A row without a position is a
    // player the map cannot draw, so the count is printed rather than assumed.
    let placeless: usize = lines
        .values()
        .flat_map(|t| t.iter())
        .filter(|l| l.x.is_none() || l.y.is_none())
        .count();
    // THE MAP'S OWN RADIUS, not twice it. `/v1/assets/map` draws `world ±10752` edge to edge, so a position beyond that
    // is a marker outside the art. Measured, it happens at spawn, in the enemy base — a fact about where the game puts a
    // pawn, not a frame error — so the count is reported with the health of the rows carrying it rather than failed on.
    let span = 2.0 * 10752.0;
    let off_map = lines
        .values()
        .flat_map(|t| t.iter())
        .filter(|l| match (l.x, l.y) {
            (Some(x), Some(y)) => x.abs() > span || y.abs() > span,
            _ => false,
        })
        .count();
    let outside_radius: Vec<&Line> = lines
        .values()
        .flat_map(|t| t.iter())
        .filter(|l| match (l.x, l.y) {
            (Some(x), Some(y)) => x.abs() > 10752.0 || y.abs() > 10752.0,
            _ => false,
        })
        .collect();
    let outside_dead = outside_radius.iter().filter(|l| l.hp == 0).count();
    let outside_teams: BTreeMap<i64, usize> = outside_radius.iter().fold(BTreeMap::new(), |mut m, l| {
        *m.entry(l.team).or_insert(0) += 1;
        m
    });
    let dead_with_hp = lines
        .values()
        .flat_map(|t| t.iter())
        .filter(|l| l.hp == 0 && l.figures["deaths"] == 0)
        .count();
    println!(
        "positions: {placeless} rows without one, {off_map} off the map (beyond twice the radius); \
         {dead_with_hp} rows at zero health with no death yet"
    );
    println!(
        "           {} rows outside the map's own radius of 10752 ({outside_dead} of them at zero health), by team {outside_teams:?}",
        outside_radius.len()
    );
    if off_map > 0 {
        println!("    MISMATCH: a row outside the map's own span");
        failures += 1;
    }

    println!("\n{checked} comparisons, {failures} failures");
    if failures > 0 {
        std::process::exit(1);
    }
    Ok(())
}
