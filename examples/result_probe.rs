//! Where a replay keeps the winner and the team score, asked of a real file rather than remembered.
//!
//! The page has no `result` family, so a replay-only match prints "no winner in the record" and the CAREER strip reads
//! the match as a loss. Before a column is written, four things have to come off the file:
//!
//!   * **which class carries the score at all** — `CCitadelTeam` is the class the `fow` family already reads, but the
//!     score may live on a game-rules entity, and its class name is not something to guess. So the demo's own class
//!     table is printed first (`parse_class_info`), and every class matching rules/team/score is the filter;
//!   * **the exact field spellings**, because a wrong name resolves to `None` and reads as a column of zeroes;
//!   * **whether each one moves** during the match, so a present-but-constant field is known to be constant before the
//!     page draws it;
//!   * **whether the game-over message** (`CCitadelUserMessageGameOver`, type 346) names the winner, which would make
//!     the winner one event rather than a series.
//!
//!     cargo run --release --example result_probe -- <file.dem>
//!
//! Prints, in order: the class names the demo declares that look like a team/rules/score class, every field name on
//! those entities (from the file, not from this list), a per-field census over the whole match, the last state the
//! file carried, and every type-346 message decoded.

use std::collections::{BTreeMap, HashSet};

use boon::{Context, Entity, FieldValue, Parser};
use prost::Message as _;

const TICK_RATE: i64 = 64;

/// Which classes are worth dumping, by substring, lowercased on both sides. Deliberately generous: the point of the
/// run is to find which of them exist.
const INTERESTING: &[&str] = &["rules", "team", "score", "gameover"];

fn interesting(class: &str) -> bool {
    let lower = class.to_ascii_lowercase();
    INTERESTING.iter().any(|needle| lower.contains(needle))
}

/// A value as a number, for the min/max columns; `NAN` for anything that is not one (a string, a vector, a handle).
fn bits(v: &FieldValue) -> f64 {
    match v {
        FieldValue::Bool(b) => *b as i64 as f64,
        FieldValue::I32(i) => *i as f64,
        FieldValue::I64(i) => *i as f64,
        FieldValue::U32(u) => *u as f64,
        FieldValue::U64(u) => *u as f64,
        FieldValue::F32(f) => *f as f64,
        _ => f64::NAN,
    }
}

/// `{value:?}` cut short: a 124-slot fog vector printed in full is a screen of numbers nobody reads.
fn brief(value: &str) -> String {
    if value.len() <= 60 {
        value.to_string()
    } else {
        format!("{}… ({} chars)", &value[..60], value.len())
    }
}

/// Every field the entity carries at this tick, by the name the file spells it with.
fn fields(ctx: &Context, entity: &Entity) -> Option<BTreeMap<String, String>> {
    let serializer = ctx.serializers().get(&entity.class_name)?;
    let mut out = BTreeMap::new();
    for (key, value) in &entity.fields {
        let name = serializer
            .field_name_for_key(*key)
            .unwrap_or_else(|| format!("<key {key}>"));
        out.insert(name, format!("{value:?}"));
    }
    Some(out)
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let path = std::env::args().nth(1).expect("usage: result_probe <file.dem>");
    let parser = Parser::from_file(std::path::Path::new(&path))?;
    parser.verify()?;

    // ---- 1. the demo's own class table ----
    let classes = parser.parse_class_info()?;
    println!("---- classes the demo declares that look like rules/team/score ----");
    let mut names: Vec<String> = Vec::new();
    for entry in classes.classes() {
        if interesting(&entry.network_name) {
            println!(
                "  {:<44} class_id {:<6} table {}",
                entry.network_name.as_ref(),
                entry.class_id,
                entry.table_name
            );
            names.push(entry.network_name.to_string());
        }
    }
    println!("---- {} class(es) selected, of {} declared ----\n", names.len(), classes.len());

    // Everything selected goes into the filter: a class left out of it decodes to nothing at all, which would read as
    // "the field is absent" rather than "the class was not watched".
    let filter: HashSet<&str> = names.iter().map(|s| s.as_str()).collect();
    // The last tick, from the demo's own trailer: a first run of this probe called `fields()` on every team entity on
    // every tick to have a "last state", which formatted the 124-slot fog ring 127 662 times and turned a 40-second
    // probe into one that never finished. The dump and the census are sampled; only the final two seconds are extra.
    let total_ticks = parser.file_info()?.playback_ticks.unwrap_or(0) as i64;
    println!("last tick {total_ticks} ({} s)\n", total_ticks / TICK_RATE);

    // ---- 2/3/4. one pass: first dump, census, last state, the score series, the game-over message ----
    // Per-second series of the two fields a family would carry, printed only where one of them changed: the whole
    // match is then a few dozen lines and the shape (does the score go down? when is the winner set?) is visible.
    let mut dumped: HashSet<String> = HashSet::new();
    let mut series: Vec<(i64, Option<i64>, Option<i64>, Option<i64>)> = Vec::new();
    let mut last_row: Option<(i64, Option<i64>, Option<i64>, Option<i64>)> = None;
    let mut sides: BTreeMap<i64, (String, i64, i64)> = BTreeMap::new();
    let mut present: BTreeMap<(String, String), i64> = BTreeMap::new();
    let mut seen: BTreeMap<(String, String), HashSet<String>> = BTreeMap::new();
    let mut range: BTreeMap<(String, String), (f64, f64)> = BTreeMap::new();
    let mut last: BTreeMap<String, BTreeMap<String, String>> = BTreeMap::new();
    let mut counts: BTreeMap<String, i64> = BTreeMap::new();
    let mut game_over: Vec<(i32, Option<i32>, Option<bool>)> = Vec::new();
    let events: HashSet<u32> = [346].into_iter().collect();

    parser.run_to_end_with_event_types_filtered(&filter, &events, |ctx, evs| {
        let tick = ctx.tick() as i64;
        // Sampled once a minute, plus the last two seconds: the dump, the census and the final state all come off
        // those ticks, and nothing is lost that the census does not already say.
        let sampled = tick % (TICK_RATE * 60) == 0 || tick >= total_ticks - 2 * TICK_RATE;
        for entity in ctx.entities().iter().map(|(_, e)| e).filter(|_| sampled) {
            let class = entity.class_name.to_string();
            let Some(dump) = fields(ctx, entity) else {
                continue;
            };
            *counts.entry(class.clone()).or_default() += 1;
            if dumped.insert(class.clone()) {
                println!("---- every field on {class} (tick {tick}, entity {}) ----", entity.index);
                for (name, value) in &dump {
                    println!("  {name:<52} {}", brief(value));
                }
                println!("---- end of the field list ----\n");
            }
            // Once a minute: the fields the file actually carries, with how many distinct values each took. A score
            // that never moves is a score this family must not claim to follow.
            if tick % (TICK_RATE * 60) == 0 {
                let serializer = ctx
                    .serializers()
                    .get(&entity.class_name)
                    .expect("the dump above proved it exists");
                for name in dump.keys() {
                    let Some(key) = serializer.resolve_field_key(name) else {
                        continue;
                    };
                    let Some(value) = entity.field_value(Some(key)) else {
                        continue;
                    };
                    let at = (class.clone(), name.clone());
                    *present.entry(at.clone()).or_default() += 1;
                    seen.entry(at.clone()).or_default().insert(format!("{value:?}"));
                    let b = bits(value);
                    if b.is_finite() {
                        let r = range.entry(at).or_insert((b, b));
                        r.0 = r.0.min(b);
                        r.1 = r.1.max(b);
                    }
                }
            }
            last.insert(class, dump);
        }

        // Once a second: the two candidate fields, so the series shows what moves and when.
        if tick % TICK_RATE == 0 {
            let mut winning: Option<i64> = None;
            for entity in ctx.entities().iter().map(|(_, e)| e) {
                match entity.class_name.as_ref() {
                    "CCitadelGameRulesProxy" => {
                        let Some(serializer) = ctx.serializers().get(&entity.class_name) else {
                            continue;
                        };
                        let key = serializer.resolve_field_key("m_pGameRules.m_iWinningTeam");
                        winning = key
                            .and_then(|k| match entity.field_value(Some(k)) {
                                Some(FieldValue::I32(v)) => Some(*v as i64),
                                Some(v) => bits(v).is_finite().then(|| bits(v) as i64),
                                None => None,
                            });
                    }
                    "CCitadelTeam" => {
                        let Some(serializer) = ctx.serializers().get(&entity.class_name) else {
                            continue;
                        };
                        let num = serializer.resolve_field_key("m_iTeamNum").and_then(|k| {
                            entity.field_value(Some(k)).map(|v| bits(v) as i64)
                        });
                        let score = serializer.resolve_field_key("m_iScore").and_then(|k| {
                            entity.field_value(Some(k)).map(|v| bits(v) as i64)
                        });
                        let name = serializer
                            .resolve_field_key("m_szTeamname")
                            .and_then(|k| match entity.field_value(Some(k)) {
                                Some(FieldValue::String(b)) => {
                                    Some(String::from_utf8_lossy(b).to_string())
                                }
                                _ => None,
                            })
                            .unwrap_or_default();
                        if let (Some(num), Some(score)) = (num, score) {
                            let at = sides.entry(num).or_insert((name, score, 0));
                            at.1 = score;
                            at.2 += 1;
                        }
                    }
                    _ => {}
                }
            }
            let row = (
                tick / TICK_RATE,
                winning,
                sides.get(&2).map(|s| s.1),
                sides.get(&3).map(|s| s.1),
            );
            let changed = match &last_row {
                Some(previous) => previous.1 != row.1 || previous.2 != row.2 || previous.3 != row.3,
                None => true,
            };
            if changed {
                series.push(row);
                last_row = Some(row);
            }
        }
        for event in evs {
            if event.msg_type != 346 {
                continue;
            }
            match boon_proto::proto::CCitadelUserMessageGameOver::decode(event.payload.as_slice()) {
                Ok(msg) => game_over.push((event.tick, msg.winning_team, msg.just_a_test)),
                Err(_) => game_over.push((event.tick, None, None)),
            }
        }
    })?;

    // ---- the census ----
    println!("---- census over those classes, sampled once a minute ----");
    println!(
        "{:<34} {:<44} {:>8} {:>7} {:>12}  {}",
        "class", "field", "samples", "values", "min", "max"
    );
    for ((class, field), n) in &present {
        let at = (class.clone(), field.clone());
        let d = seen.get(&at).map(|s| s.len()).unwrap_or(0);
        let r = range.get(&at).copied().unwrap_or((f64::NAN, f64::NAN));
        println!(
            "{class:<34} {field:<44} {n:>8} {d:>7} {:>12.0}  {:.0}",
            if r.0.is_finite() { r.0 } else { f64::NAN },
            r.1
        );
    }

    println!("\n---- entities seen, and how many samples each ----");
    for (class, n) in &counts {
        println!("  {class:<44} {n} samples");
    }

    println!("\n---- the last state the file carried, per class ----");
    for (class, dump) in &last {
        println!("  {class}");
        for (name, value) in dump {
            println!("    {name:<48} {}", brief(value));
        }
    }

    println!("\n---- the sides, as m_iTeamNum spells them ----");
    for (num, (name, score, samples)) in &sides {
        println!("  raw team {num:<3} {name:<20} last m_iScore {score:<5} {samples} samples");
    }

    println!("\n---- m_iWinningTeam and both sides' m_iScore, every change, at 1 Hz ----");
    println!("  {:>6}  {:>14}  {:>8}  {:>8}", "t", "m_iWinningTeam", "team 2", "team 3");
    for (second, winning, two, three) in &series {
        println!(
            "  {second:>6}  {:>14}  {:>8}  {:>8}",
            winning.map(|w| w.to_string()).unwrap_or_else(|| "-".into()),
            two.map(|s| s.to_string()).unwrap_or_else(|| "-".into()),
            three.map(|s| s.to_string()).unwrap_or_else(|| "-".into())
        );
    }
    let drops = series
        .windows(2)
        .filter(|w| match (w[0].2, w[1].2) {
            (Some(a), Some(b)) => b < a,
            _ => false,
        })
        .count()
        + series
            .windows(2)
            .filter(|w| match (w[0].3, w[1].3) {
                (Some(a), Some(b)) => b < a,
                _ => false,
            })
            .count();
    println!("  series changes {} , steps where a score fell {drops}", series.len());

    println!("\n---- CCitadelUserMessageGameOver (type 346) ----");
    if game_over.is_empty() {
        println!("  none in this replay");
    }
    for (tick, winning, test) in &game_over {
        println!(
            "  tick {tick:<8} t={}s winning_team {winning:?} just_a_test {test:?}",
            *tick as i64 / TICK_RATE
        );
    }
    Ok(())
}
