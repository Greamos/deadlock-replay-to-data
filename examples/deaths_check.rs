//! Does the `deaths` family say what the game's own post-game screen said?
//!
//! The family exists to restore the kill feed — who killed whom, at what second — so the only honest test is the
//! document's own `match_info.players[].death_details[]`, which is the game's record of every death in the match: 85
//! entries on match 154432237, one per death, each with `game_time_s` and `killer_player_slot`.
//!
//!     cargo run --release --example deaths_check -- <deaths.parquet> <metadata.json>
//!
//! Three things are compared, and each one fails on its own:
//!
//! * **the census**, per player: the artifact's count of rows where he is the victim, where he is the killer, and how
//!   many times he is named an assister, against the document's `deaths`, `kills` and `assists`. A family that lost a
//!   death, invented one, or credited it to the wrong player fails here even if every timestamp is right;
//! * **the deaths**, one by one: the document's own `(victim, game_time_s, killer_player_slot)` against the artifact's
//!   rows, matched per victim within `DT` seconds;
//! * **the assisters' own arithmetic**, which no document field states directly: an assister is never the victim, never
//!   the killer, and always on the killer's team.
//!
//! Exits 1 if anything disagrees, and prints every disagreement: a feed that is wrong in one row is a feed nobody can
//! use.

use std::collections::BTreeMap;
use std::fs::File;

use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::record::RowAccessor;
use serde_json::Value;

/// How far a death's second may wander from the document's.
///
/// The artifact stamps a death at `tick / 64`; the document stamps it on its own clock, which truncates a float second.
/// Measured on match 154432237: 83 of the 85 agree to the second and 2 are one second earlier in the document (714 vs
/// 715, 1303 vs 1304). So one second of slack, never two — and the worst |dt| is printed either way, because a
/// tolerance that quietly widens is a tolerance that hides a shift.
const DT: i64 = 1;

struct Death {
    t: i64,
    victim: i64,
    killer: i64,
    assist: Vec<i64>,
    headshot: Option<i64>,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let deaths_path = args
        .next()
        .ok_or("usage: deaths_check <deaths.parquet> <metadata.json>")?;
    let document = args
        .next()
        .ok_or("usage: deaths_check <deaths.parquet> <metadata.json>")?;

    // ---- the artifact ----
    let reader = SerializedFileReader::new(File::open(&deaths_path)?)?;
    let descr = reader.metadata().file_metadata().schema_descr();
    // Read by column NAME, not by position: a reordering has to fail here rather than silently compare a killer with a
    // victim.
    let columns: Vec<String> = (0..descr.num_columns())
        .map(|i| descr.column(i).name().to_string())
        .collect();
    println!("artifact {} columns: {}", deaths_path, columns.join(" "));
    let at = |name: &str| -> usize {
        columns
            .iter()
            .position(|c| c == name)
            .unwrap_or_else(|| panic!("the artifact has no `{name}` column: {columns:?}"))
    };
    let (c_t, c_victim, c_killer) = (at("t"), at("victim"), at("killer"));
    let c_assist: Vec<usize> = (1..=5)
        .map(|i| format!("a{i}"))
        .filter(|name| columns.iter().any(|c| c == name))
        .map(|name| at(&name))
        .collect();
    let c_headshot = columns.iter().position(|c| c == "headshot");

    let mut by_victim: BTreeMap<i64, Vec<Death>> = BTreeMap::new();
    let mut rows = 0usize;
    for row in reader.get_row_iter(None)? {
        let row = row?;
        rows += 1;
        let victim = row.get_long(c_victim)?;
        by_victim.entry(victim).or_default().push(Death {
            t: row.get_long(c_t)?,
            victim,
            killer: row.get_long(c_killer)?,
            // A slot of 0 is "the game named nobody", so the assisters are the non-zero ones.
            assist: c_assist
                .iter()
                .filter_map(|i| row.get_long(*i).ok())
                .filter(|slot| *slot != 0)
                .collect(),
            headshot: c_headshot.and_then(|i| row.get_long(i).ok()),
        });
    }
    for track in by_victim.values_mut() {
        track.sort_by_key(|d| d.t);
    }

    // ---- the document ----
    let doc: Value = serde_json::from_slice(&std::fs::read(&document)?)?;
    let info = doc.get("match_info").unwrap_or(&doc);
    let players = info
        .get("players")
        .and_then(|p| p.as_array())
        .ok_or("the document carries no match_info.players[]")?;

    // The document's own deaths, flat: (victim slot, second, killer slot). Its `death_details[]` is per player, and the
    // victim is the player it hangs off.
    let mut wanted: Vec<(i64, i64, i64)> = Vec::new();
    let mut doc_deaths: BTreeMap<i64, i64> = BTreeMap::new();
    let mut doc_details: BTreeMap<i64, i64> = BTreeMap::new();
    let mut doc_kills: BTreeMap<i64, i64> = BTreeMap::new();
    let mut doc_assists: BTreeMap<i64, i64> = BTreeMap::new();
    let mut teams: BTreeMap<i64, i64> = BTreeMap::new();
    for player in players {
        let slot = player.get("player_slot").and_then(|v| v.as_i64()).unwrap_or(-1);
        teams.insert(slot, player.get("team").and_then(|v| v.as_i64()).unwrap_or(-1));
        doc_deaths.insert(slot, player.get("deaths").and_then(|v| v.as_i64()).unwrap_or(0));
        doc_kills.insert(slot, player.get("kills").and_then(|v| v.as_i64()).unwrap_or(0));
        doc_assists.insert(slot, player.get("assists").and_then(|v| v.as_i64()).unwrap_or(0));
        let details = player
            .get("death_details")
            .and_then(|d| d.as_array())
            .cloned()
            .unwrap_or_default();
        doc_details.insert(slot, details.len() as i64);
        for detail in details {
            let t = detail.get("game_time_s").and_then(|v| v.as_i64()).unwrap_or(0);
            let killer = detail
                .get("killer_player_slot")
                .and_then(|v| v.as_i64())
                .unwrap_or(0);
            wanted.push((slot, t, killer));
        }
    }
    wanted.sort();
    let end = info.get("duration_s").and_then(|v| v.as_i64()).unwrap_or(0);

    println!(
        "artifact: {rows} rows over {} victims; document: {} death_details[] entries over {} players, \
         match clock {end} s\n",
        by_victim.len(),
        wanted.len(),
        players.len()
    );

    let mut failures = 0usize;
    let mut checked = 0usize;

    // ---- the census: three figures per player, from the rows themselves ----
    println!(
        "{:<5} {:>4} {:>5} {:>5} {:>4} {:>5} {:>5} {:>5} {:>5}",
        "slot", "team", "rows", "deaths", "det", "kills", "doc_k", "asst", "doc_a"
    );
    for (slot, doc) in &doc_deaths {
        let rows_here = by_victim.get(slot).map(|v| v.len()).unwrap_or(0) as i64;
        let kills = by_victim
            .values()
            .flat_map(|v| v.iter())
            .filter(|d| d.killer == *slot)
            .count() as i64;
        let assists = by_victim
            .values()
            .flat_map(|v| v.iter())
            .filter(|d| d.assist.contains(slot))
            .count() as i64;
        println!(
            "{slot:<5} {:>4} {:>5} {:>5} {:>4} {:>5} {:>5} {:>5} {:>5}",
            teams.get(slot).copied().unwrap_or(-1),
            rows_here,
            doc,
            doc_details.get(slot).copied().unwrap_or(0),
            kills,
            doc_kills.get(slot).copied().unwrap_or(0),
            assists,
            doc_assists.get(slot).copied().unwrap_or(0),
        );
        for (name, have, want) in [
            ("deaths", rows_here, *doc),
            ("kills", kills, doc_kills.get(slot).copied().unwrap_or(0)),
            ("assists", assists, doc_assists.get(slot).copied().unwrap_or(0)),
        ] {
            checked += 1;
            if have != want {
                println!("    MISMATCH slot {slot} {name}: document {want}, artifact {have}");
                failures += 1;
            }
        }
        // The document disagreeing with itself is a fact about the document, not about this family, so it is reported
        // and not failed: `deaths` and the length of `death_details[]` are two of its own counters.
        let details = doc_details.get(slot).copied().unwrap_or(0);
        if details != *doc {
            println!("    note: slot {slot}: the document says {doc} deaths and lists {details} of them");
        }
    }

    // ---- the deaths, one by one ----
    let mut worst_dt = 0i64;
    let mut missing = 0usize;
    let mut used: BTreeMap<i64, Vec<bool>> = BTreeMap::new();
    for (slot, track) in &by_victim {
        used.insert(*slot, vec![false; track.len()]);
    }
    for (victim, t, killer) in &wanted {
        let Some(track) = by_victim.get(victim) else {
            println!("    MISSING victim {victim} at {t} s: no row in the artifact");
            missing += 1;
            failures += 1;
            continue;
        };
        let marks = used.get_mut(victim).expect("inserted above");
        let pick = track
            .iter()
            .enumerate()
            .filter(|(i, d)| !marks[*i] && (d.t - t).abs() <= DT)
            .min_by_key(|(_, d)| (d.t - t).abs())
            .map(|(i, d)| (i, d));
        let Some((i, row)) = pick else {
            println!("    MISSING victim {victim} at {t} s: the artifact's nearest row is {}", track.iter().map(|d| d.t.to_string()).collect::<Vec<_>>().join("/"));
            missing += 1;
            failures += 1;
            continue;
        };
        marks[i] = true;
        worst_dt = worst_dt.max((row.t - t).abs());
        checked += 1;
        if row.killer != *killer {
            println!(
                "    MISMATCH victim {victim} at {t} s: document says killed by {killer}, artifact says {}",
                row.killer
            );
            failures += 1;
        }
    }
    // A row the document never mentions is a death this family invented, which is worse than one it lost.
    let mut invented = 0usize;
    for (victim, track) in &by_victim {
        let marks = used.get(victim).expect("inserted above");
        for (i, row) in track.iter().enumerate() {
            if !marks[i] {
                invented += 1;
                println!(
                    "    NOT IN THE DOCUMENT victim {victim} at {} s, killed by {}",
                    row.t, row.killer
                );
            }
        }
    }
    if invented > 0 {
        failures += invented;
    }

    // ---- the team totals: the feed's own arithmetic, recomputed rather than trusted ----
    let mut team_kills: BTreeMap<i64, i64> = BTreeMap::new();
    let mut doc_team_kills: BTreeMap<i64, i64> = BTreeMap::new();
    for track in by_victim.values() {
        for row in track {
            if let Some(team) = teams.get(&row.killer) {
                *team_kills.entry(*team).or_insert(0) += 1;
            }
        }
    }
    for (slot, kills) in &doc_kills {
        if let Some(team) = teams.get(slot) {
            *doc_team_kills.entry(*team).or_insert(0) += kills;
        }
    }
    println!("\nkills per team  artifact {team_kills:?}  document {doc_team_kills:?}");
    checked += 1;
    if team_kills != doc_team_kills {
        println!("    MISMATCH: the team totals disagree");
        failures += 1;
    }

    // ---- the assisters, which no document field states directly ----
    // An assister is a player who was credited for the kill without being it: never the victim, never the killer, and
    // always on the killer's team. The document's `assists` per player is the count this has to match, and the census
    // above compared it; what is left is the shape of the list.
    let mut same_side_violations = 0usize;
    let mut self_violations = 0usize;
    let mut unknown_killer_assists = 0usize;
    for track in by_victim.values() {
        for row in track {
            for slot in &row.assist {
                if *slot == row.victim || *slot == row.killer {
                    self_violations += 1;
                    println!(
                        "    ASSIST IS A PARTICIPANT: victim {} killer {} assister {slot} at {} s",
                        row.victim, row.killer, row.t
                    );
                }
                match (teams.get(&row.killer), teams.get(slot)) {
                    (Some(k), Some(a)) if k == a => {}
                    (Some(k), Some(a)) => {
                        same_side_violations += 1;
                        println!(
                            "    ASSIST OFF THE KILLER'S SIDE: killer {} (team {k}) assister {slot} (team {a}) at {} s",
                            row.killer, row.t
                        );
                    }
                    _ => unknown_killer_assists += 1,
                }
            }
        }
    }
    let assist_total: usize = by_victim
        .values()
        .flat_map(|v| v.iter())
        .map(|d| d.assist.len())
        .sum();
    println!(
        "assists: {assist_total} assist slots, {self_violations} naming the victim or the killer, \
         {same_side_violations} off the killer's side, {unknown_killer_assists} with a killer or assister the \
         document does not name"
    );
    if self_violations + same_side_violations > 0 {
        failures += self_violations + same_side_violations;
    }

    // The one column no document field checks: `headshot`. Printed as a census so a reader can see it is populated
    // rather than all-zero because the message that carries it went missing.
    let headshots = by_victim
        .values()
        .flat_map(|v| v.iter())
        .filter(|d| d.headshot == Some(1))
        .count();
    let known = by_victim
        .values()
        .flat_map(|v| v.iter())
        .filter(|d| d.headshot.is_some())
        .count();
    println!("headshot: {headshots} of {known} rows (of {rows}); the other {} carry no flag", rows - known);

    println!("\n{checked} comparisons, {failures} failures, worst |dt| {worst_dt} s ({missing} missing, {invented} not in the document)");
    if failures > 0 {
        std::process::exit(1);
    }
    Ok(())
}
