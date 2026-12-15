//! `heroDamage`: who hurt whom, through what, in 5 s buckets.
//!
//! The family the local parse writes and this registry had not learned about — the same gap `fow` was in for a day, and
//! the reason `docs/HANDOFF_MAP_FRAMES_AND_SHARE.md` says a family added to `tables()` but not here is written by
//! `localdemo` and **not** by `replay-fetch`. Registered so a fetched replay carries it too.
//!
//! `s` is 5 because the bucket is 5 s: `k_EUserMsg_Damage` fires 62 048 times in a 33-minute match, and an event table
//! would be a quarter of the page's whole row ceiling for one match to recover a number every reader sums anyway.
//! `est` is the measured 8 921 rows rounded up — a ceiling, not a promise.

use crate::fetch_replay::extract::Extractor;

pub struct HeroDamage;

impl Extractor for HeroDamage {
    fn id(&self) -> &'static str {
        "heroDamage"
    }

    fn s(&self) -> i64 {
        5
    }

    fn est(&self) -> i64 {
        12_000
    }
}
