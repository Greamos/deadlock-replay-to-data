//! `ziplines`: who owned each lane node, and when it changed hands — the change log the page's "Zip ownership" switch
//! has never had a local source for.
//!
//! `rg -i zipline companion/src` was 0 matches before this file. The page has had the painter, the legend row, the
//! `DEMO_LOCAL` entry and the cap for it (`js/page.js:2135`, 250 000 rows) while the companion wrote nothing, so the
//! switch had nothing to draw. The replay is where the layer comes from: every zipline node is an entity with a lane, a
//! position, a `capturable` flag, and an owner that **moves** during the match.
//!
//! # Measured on match 154432237
//!
//! 334 nodes, 3 985 changes recorded by the crate's [`boon::ziplines::ZiplineHistory`], of which 2 888 name a side and
//! 1 097 name neither. The artifact keeps every change that carries a position, so a row is: when it changed, which
//! node, who owns it now, its lane, where it is.
//!
//! # Rows are changes, not a series
//!
//! A row appears when a node is first observed and again whenever its owner flips — so the page holds the latest row per
//! `node` up to the playhead and paints who owns what. Writing the state every second instead would be 334 × 1 994 ≈
//! 666 000 rows, three times the page's own ceiling for the family, to say the same thing.
//!
//! # The three traps, each of which cost time
//!
//! * **`m_iTeamNum` is raw.** 2 and 3 are the sides, 4 is `NEUTRAL` and anything else is unknown; the page's frame is
//!   0|1|2. The lab's first probe wrote the raw 3 through and drew Sapphire as a third team.
//! * **`node` is the full entity handle**, not the entity index in it. An index is reused during a match, and a reused
//!   index joins two different nodes into one ownership run.
//! * **A node with no position is left out**, not written at (0, 0): that is the middle of the map, and a zipline there
//!   would be a lie a reader could not tell from a measurement.
//!
//! Readers: the page's zipline painter (ownership runs, amber / sapphire / neutral), which is the consumer this family
//! was measured for.

use crate::fetch_replay::extract::Extractor;

pub struct Ziplines;

impl Extractor for Ziplines {
    fn id(&self) -> &'static str {
        "ziplines"
    }

    /// A change is an event at a second, like a purchase or a death: `t` is `tick / 64`, and the family's cadence is
    /// "when something happened" rather than a sample rate.
    fn s(&self) -> i64 {
        1
    }

    /// Measured: 3 985 rows on match 154432237 (334 nodes, 3 651 ownership flips, ~12 changes a node). 8 000 is a
    /// ceiling for a match whose lanes changed hands twice as often, not an expectation — and it is well under the
    /// page's own 250 000-row cap for this family.
    fn est(&self) -> i64 {
        8_000
    }
}
