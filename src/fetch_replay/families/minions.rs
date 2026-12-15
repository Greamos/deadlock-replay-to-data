//! `minions`: the troopers themselves, one row per entity per second — the family the provider cannot produce.
//!
//! Its `creeps` query is `count(*)` with `avg(x)`/`avg(y)` grouped by side, so a wave arrives as one centroid per
//! lane per 30 s. The replay has the minions: every `CNPC_Trooper` is an entity with its own position, re-sent
//! every packet. Decimated to 1 Hz on purpose (a trooper is re-sent 64 times a second, and the page draws at
//! most 60 frames), so this family is ~100 000 rows for an hour-long match rather than 6 million.
//!
//! It is the one family with no SQL counterpart, which is why it states its own `s` and `est` instead of being
//! looked up in `queries::FAMILIES`.

use crate::fetch_replay::extract::Extractor;

pub struct Minions;

impl Extractor for Minions {
    fn id(&self) -> &'static str {
        "minions"
    }

    /// One second: the decimation is the family's definition, not a rendering choice.
    fn s(&self) -> i64 {
        1
    }

    /// A ceiling rather than a count, like `creepCells`' `est`. Measured on match 153628800: 6 166 574 trooper
    /// observations over 3 156 s with ~30 minions alive per tick, i.e. ~96 000 rows at 1 Hz. Rounded up, and the
    /// `localdemo` cap (400 000 rows) is what keeps a stuck spawner from eating the machine.
    fn est(&self) -> i64 {
        100_000
    }
}
