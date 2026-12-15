//! `fow`: the game's own minimap feed — what each side could see of the other, sampled every second.
//!
//! `CCitadelTeam.m_vecFOWEntities` is a 124-slot ring per team holding entity index, class, a 0-255 quantised position,
//! health percent, lane and `m_bVisibleOnMap`. That is the list the game draws its minimap from, so a fog-of-war layer
//! built from it is the game's own answer and not a field of view computed from positions. The quantised decode
//! (`world = q * 21504/255 - 10752`) was verified exact on players and every objective class; the frame is the page's
//! `SHIFT`, so a ring lands where the troopers land.
//!
//! Sampled every **1 s**: every tick is 248 entries (124 slots x 2 teams), 15 872 a second of match and 31.6 M rows for
//! one replay, which is a family nobody can read and a page that cannot hold it. At 1 s only sightings that carry a
//! position survive and each (second, observing team, enemy hero) is one row, so match 154432237 is 9 752 rows — and
//! the page repaints this layer once per `DEMO_S.fow` seconds, which is 1. A row is a sighting, not a hero: the same
//! hero appears again when the ring moves it, and `vis` says whether it was actually visible or merely last-seen.

use crate::fetch_replay::extract::Extractor;

pub struct Fow;

impl Extractor for Fow {
    fn id(&self) -> &'static str {
        "fow"
    }

    fn s(&self) -> i64 {
        1
    }

    /// Measured: 9 752 rows on match 154432237 at 1 s. A ceiling, like the other local families, and deliberately the
    /// same number as the page's `DEMO_MAX_ROWS` for this family — the guard that drops an artifact and the guard the
    /// index advertises are then one number.
    fn est(&self) -> i64 {
        20_000
    }
}
