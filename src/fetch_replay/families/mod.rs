//! The registered families, in the order their artifacts are numbered.
//!
//! **Adding a family is one file and one line.** Write `families/<name>.rs`:
//!
//! ```ignore
//! use crate::fetch_replay::extract::Extractor;
//!
//! pub struct Wards;
//!
//! impl Extractor for Wards {
//!     fn id(&self) -> &'static str { "wards" }
//! }
//! ```
//!
//! …add `wards => Wards,` to the block below, and give `localdemo`'s `Sink` the counter it reads. Nothing in
//! `mod.rs` changes: the write, the index entry, the summary line and the row count all come from `REGISTRY`.
//!
//! # The order is the contract
//!
//! An artifact's file name is its **position here** (`demo/{n}.parquet`), and `localdemo::Sink::tables()` is
//! the pass that produced them, so the order below is `tables()`' order and must stay that way: the provider's
//! five in `queries::FAMILIES` order (`creeps`, `creepsBoss`, `neutrals`, `objectives`, `creepCells`), then
//! the local-only families in the order they were added (`minions`, `board`, `items`, `fow`, `deaths`, `result`,
//! `ziplines`). A reordering renumbers every artifact — a page holding an old index would decode minions as creeps.
//! Bump `queries::STAMP` if that ever has to happen.

use crate::fetch_replay::extract::Extractor;

/// A family: its module and its type, so one line registers it. Emits the `mod`/`pub use` alongside the entry,
/// because Rust needs those spelled out and a registration you can forget half of is not a registration.
macro_rules! families {
    ($($module:ident => $type:ident,)*) => {
        $(
            mod $module;
            pub use $module::$type;
        )*

        /// Every family this build writes, in artifact order. The flow iterates this and nothing else.
        pub static REGISTRY: &[&'static dyn Extractor] = &[
            $(&$type,)*
        ];
    };
}

families! {
    creeps => Creeps,
    creeps_boss => CreepsBoss,
    neutrals => Neutrals,
    objectives => Objectives,
    creep_cells => CreepCells,
    minions => Minions,
    board => Board,
    items => Items,
    fow => Fow,
    deaths => Deaths,
    result => MatchResult,
    damage => HeroDamage,
    ziplines => Ziplines,
}
