//! `deaths`: the kill feed, one row per hero death, from `player_death` and `k_EUserMsg_HeroKilled`.
//!
//! The scoreboard family carries `kills`, `deaths` and `assists` per player per second, and none of them says **who**
//! killed whom — which is why the page, on a match with no metadata document, answers 0/0 to `kdaAt` and draws no death
//! pings. This family is that missing sentence: 85 rows on match 154432237, one per death, with the victim, the killer
//! and up to five assisters as `player_slot`s and the second it happened at.
//!
//! # Two messages report the same death, and they are not equal
//!
//! Match 154432237 emits legacy `player_death` and `k_EUserMsg_HeroKilled` (319) **85 times each, on the same 85
//! ticks**, so both are decoded and both write the same row — keyed by tick and victim, one row per death, and the
//! columns take their source from [`Death`](crate::localdemo)'s own table:
//!
//! * `victim`, `killer`: the legacy event first. Both agree with the document on 85 of 85, but the legacy message names
//!   a `CPlayerSlot` while `HeroKilled` names an entity index, and its `entindex_attacker` is **not always an entity** —
//!   2 of the 85 carry 2851 and 3072, an inflictor id in an entity field. `entindex_scorer` is the credited killer and is
//!   right on all 85.
//! * `a1`..`a5`: `HeroKilled` first. Its assist list sums to the document's own `players[].assists` **12 of 12, 139
//!   assists**; the legacy list comes up 7 short (8 of 12, 132).
//! * `headshot`: `player_death` only, because `HeroKilled` has no such field. Optional, so a replay without the legacy
//!   stream reads "not known" rather than "no".
//!
//! What neither message carries is why the columns stop at ten: the document's `death_pos`/`killer_pos` (the legacy
//! event *has* `victim_x/y/z` and they are 0 on all 85), `time_to_kill_s`, `death_duration_s`, a weapon id that names
//! `HeroKilled`'s ability, and the killers' names — this writer has no string column.
//!
//! Readers: `examples/deaths_check.rs` compares the artifact with the game's own `death_details[]`.

use crate::fetch_replay::extract::Extractor;

pub struct Deaths;

impl Extractor for Deaths {
    fn id(&self) -> &'static str {
        "deaths"
    }

    /// A death is an event at a second, like a purchase.
    fn s(&self) -> i64 {
        1
    }

    /// Measured: 85 rows on match 154432237 (one every 23 s of a 1955 s match). A ceiling, like the other local
    /// families — a 90-minute match at twice that rate is still under it.
    fn est(&self) -> i64 {
        400
    }
}
