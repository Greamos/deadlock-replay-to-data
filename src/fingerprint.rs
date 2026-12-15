//! Which match a history tile names, when the game will not say.
//!
//! The tiles on the Career page carry no id and no handler: their click is native C++, so there is no event to wrap
//! and no argument to read (`docs/HANDOFF_CLICK.md` §3). Their *text* does the job instead, and this module turns that
//! text into a match id.
//!
//! Measured on this machine, 2026-12-14, against the owner's own page and the provider's copy of his history:
//!
//! | tile says                | match 153628800 says            |
//! |--------------------------|---------------------------------|
//! | `Calico` `52:36`         | hero 17, `duration_s 3156`      |
//! | `12/13/2026 2:48 PM`     | `start_time` 1797169708 = 14:48 |
//! | `59k`                    | `net_worth 59977`               |
//!
//! The souls figure is `floor(net_worth / 1000)` printed with a `k` — verified on five tiles that would have been
//! rounded up otherwise (59977 reads `59k`, not `60k`). So `(duration, souls)` over the account's own history is a
//! fingerprint: 271 of the provider's 272 rows are unique under it, and it resolved 15 of the 16 tiles on the owner's
//! screen. The date is kept as context and never parsed into an instant here — that would need this machine's zone and
//! DST, and the pair does not need it.
//!
//! Two sources, and the difference matters:
//!
//! * this machine's own cache — exact, three matches wide per page and nineteen deep today;
//! * the provider's `match-history` — one request for hundreds of rows, and the only source that can name a tile for a
//!   match nobody has opened yet.
//!
//! The cache is consulted first so a match that is already local is named by local bytes, and the history fills in
//! everything else. Nothing here opens a socket: the caller decides when the history is fetched.

use serde_json::Value;
use std::collections::HashMap;
use std::path::Path;

/// One tile, as the pak read it off the game's own page.
#[derive(Clone, Debug, Default)]
pub struct Spot {
    /// `m:ss`, exactly as the tile prints it.
    pub dur: String,
    /// Whole thousands of souls, as the tile prints them (`59k` -> 59).
    pub souls: u64,
    /// `M/D/YYYY h:mm AM` — context, and never parsed here.
    pub when: String,
    /// `Win`, `Loss`, `Not Scored`, … — context.
    pub result: String,
    /// The row's index inside its container, for the log line.
    pub row: u32,
    /// Which detection said the pointer was there: `hover-style`, `overlay` or `cursor`.
    pub how: String,
    /// Epoch seconds when the pak said so.
    pub at: u64,
}

impl Spot {
    /// Whether this names a match at all: a mini tile carries a portrait and no numbers.
    pub fn usable(&self) -> bool {
        !self.dur.is_empty() && self.souls > 0
    }

    /// `52:36` -> 3156. `None` when the text is not that shape.
    pub fn seconds(&self) -> Option<u64> {
        let (m, s) = self.dur.split_once(':')?;
        let m: u64 = m.trim().parse().ok()?;
        let s: u64 = s.trim().parse().ok()?;
        if s > 59 {
            return None;
        }
        Some(m * 60 + s)
    }

    /// What a person reading the log sees.
    pub fn describe(&self) -> String {
        format!(
            "row {} {} {}k {} {} ({})",
            self.row,
            if self.dur.is_empty() { "?" } else { &self.dur },
            self.souls,
            if self.when.is_empty() { "?" } else { &self.when },
            self.result,
            self.how
        )
    }
}

/// What a spot resolves to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Hit {
    One(u64),
    /// More than one match prints the same numbers. Named rather than guessed at: the caller offers them.
    Many(Vec<u64>),
    None,
}

/// `(duration, souls) -> id`, over every match this machine can name.
///
/// Two spellings of the same duration are indexed — the tile's `m:ss` and the seconds — because one source gives
/// seconds and the other is compared against the tile's text; `seconds()` converts the tile, so the pair is created
/// from the numbers and only ever looked up from the numbers.
#[derive(Default)]
pub struct Table {
    pair: HashMap<(u64, u64), Vec<u64>>,
    dur: HashMap<u64, Vec<u64>>,
    pub rows: usize,
}

impl Table {
    pub fn add(&mut self, id: u64, seconds: u64, souls: u64) {
        if seconds == 0 {
            return;
        }
        self.rows += 1;
        let pair = self.pair.entry((seconds, souls)).or_default();
        if !pair.contains(&id) {
            pair.push(id);
        }
        let dur = self.dur.entry(seconds).or_default();
        if !dur.contains(&id) {
            dur.push(id);
        }
    }

    /// The match this tile names, or none.
    ///
    /// The pair first: an exact duration *and* an exact souls figure. Only when two matches print the same pair is
    /// the duration alone considered, and only when *it* names one match. A duration shared by several matches is
    /// reported as several, because opening the wrong one is the fault this whole module exists to remove.
    pub fn resolve(&self, spot: &Spot) -> Hit {
        let Some(seconds) = spot.seconds() else {
            return Hit::None;
        };
        if let Some(ids) = self.pair.get(&(seconds, spot.souls)) {
            return match ids.len() {
                0 => Hit::None,
                1 => Hit::One(ids[0]),
                _ => Hit::Many(ids.clone()),
            };
        }
        match self.dur.get(&seconds) {
            Some(ids) if ids.len() == 1 => Hit::One(ids[0]),
            Some(ids) if ids.len() > 1 => Hit::Many(ids.clone()),
            _ => Hit::None,
        }
    }
}

/// Build the table from the cached matches and the provider's copy of the history.
///
/// `me` is the account whose souls the tile prints. Without it the cache cannot contribute: `net_worth` is per player,
/// and the wrong player's figure is worse than no figure. The history is not affected — every row of it is that
/// account's own.
pub fn table(root: &Path, history: &[Value], me: Option<u64>) -> Table {
    let mut out = Table::default();
    if let Some(me) = me {
        let dir = root.join("matches");
        if let Ok(entries) = std::fs::read_dir(&dir) {
            for entry in entries.flatten() {
                let Ok(name) = entry.file_name().into_string() else {
                    continue;
                };
                let Ok(id) = name.parse::<u64>() else {
                    continue;
                };
                let Ok(text) = std::fs::read_to_string(entry.path().join("metadata.json")) else {
                    continue;
                };
                let Ok(doc) = serde_json::from_str::<Value>(&text) else {
                    continue;
                };
                let info = doc.get("match_info").unwrap_or(&doc);
                let seconds = info.get("duration_s").and_then(Value::as_u64).unwrap_or(0);
                let souls = info
                    .get("players")
                    .and_then(Value::as_array)
                    .and_then(|players| {
                        players
                            .iter()
                            .find(|p| p.get("account_id").and_then(Value::as_u64) == Some(me))
                    })
                    .and_then(|row| row.get("net_worth"))
                    .and_then(Value::as_u64)
                    .unwrap_or(0)
                    / 1000;
                if seconds > 0 && souls > 0 {
                    out.add(id, seconds, souls);
                }
            }
        }
    }
    for row in history {
        let Some(id) = row.get("match_id").and_then(Value::as_u64) else {
            continue;
        };
        let seconds = row
            .get("match_duration_s")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let souls = row.get("net_worth").and_then(Value::as_u64).unwrap_or(0) / 1000;
        out.add(id, seconds, souls);
    }
    out
}

/// The account id from a `steamid64`, or the id itself when it already is one.
///
/// The pak sends `Game.GetLocalPlayerInfo().player_steam_id`; Deadlock accounts are SteamID64 minus the individual
/// account base, which is what the provider's `account_id` fields hold.
pub fn account_from_steam(raw: u64) -> u64 {
    const BASE: u64 = 76_561_197_960_265_728;
    if raw > BASE {
        raw - BASE
    } else {
        raw
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spot(dur: &str, souls: u64) -> Spot {
        Spot {
            dur: dur.into(),
            souls,
            ..Default::default()
        }
    }

    #[test]
    fn the_pair_names_one_match() {
        let mut t = Table::default();
        t.add(111, 3156, 59);
        t.add(222, 3156, 78);
        assert_eq!(t.resolve(&spot("52:36", 59)), Hit::One(111));
        assert_eq!(t.resolve(&spot("52:36", 78)), Hit::One(222));
    }

    #[test]
    fn the_souls_figure_is_floor_of_thousands() {
        // 59977 reads `59k` on the tile, and the cache stores 59977 — not 60k. The pair is what names it.
        let row = serde_json::json!({ "match_id": 1, "match_duration_s": 3156, "net_worth": 59977 });
        let t = table(Path::new("/nonexistent"), &[row], None);
        assert_eq!(t.resolve(&spot("52:36", 59)), Hit::One(1));
        // A figure that is not on the tile falls through to the duration, which still names this one match. That is the
        // point of the fallback, and of the pair: the pair decides when two matches share a duration.
        assert_eq!(t.resolve(&spot("52:36", 60)), Hit::One(1));
    }

    #[test]
    fn a_duration_alone_is_only_used_when_it_is_alone() {
        let mut t = Table::default();
        t.add(111, 3156, 59);
        assert_eq!(t.resolve(&spot("52:36", 999)), Hit::One(111));
        t.add(222, 3156, 61);
        assert_eq!(t.resolve(&spot("52:36", 999)), Hit::Many(vec![111, 222]));
    }

    #[test]
    fn a_mini_tile_resolves_to_nothing() {
        let mut t = Table::default();
        t.add(111, 3156, 59);
        assert!(!Spot::default().usable());
        assert_eq!(t.resolve(&Spot::default()), Hit::None);
    }

    #[test]
    fn a_steam_id_becomes_an_account_id() {
        assert_eq!(account_from_steam(76_561_197_960_265_728 + 417_558_716), 417_558_716);
        assert_eq!(account_from_steam(417_558_716), 417_558_716);
    }
}
