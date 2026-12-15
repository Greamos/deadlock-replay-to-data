//! The family seam: one `Extractor` per artifact, and one registration list.
//!
//! A *family* here is one table of the demo contract (`creeps`, `creepsBoss`, `neutrals`, `objectives`,
//! `creepCells` — `queries::FAMILIES`' five the page draws — plus `minions`, which is local-only). An
//! `Extractor` is the thing that turns a replay that has already been parsed into one of those artifacts.
//!
//! # Why a trait and not six calls in the flow
//!
//! `mod.rs` writes whatever `REGISTRY` lists, in registry order, and nothing else. So a new family is:
//!
//! 1. a new file `families/<name>.rs` with a unit struct and `impl Extractor for <Name>`;
//! 2. **one** line in `families/mod.rs`'s `families! { … }` block.
//!
//! That is the whole change. The flow, the index document, the one-line summary, the staging and commit of the
//! artifact directory, and the row counting are all driven off the registry, so there is no fifth place to
//! forget. `families!` also emits the `mod`/`pub use`, which is why the registration is one line and not three.
//!
//! The accumulator has to exist before the seam does anything: an extractor reads the *one* pass
//! `localdemo` makes over the ticks (`localdemo::Sink`), so a family of a new entity class also needs a
//! counter in `localdemo.rs`. That is a deliberate division — `localdemo` owns the meaning of a replay's
//! entities (which class, which packet, which field keys), and this module owns turning that into files.
//!
//! # What an extractor may not do
//!
//! Count. `Sink` decided what an observation *is* (the packet's `updated_indices()`, `LeftPvs` rows included)
//! and how it is bucketed; an extractor that re-derived any of that would be a second, disagreeing answer.
//! The default `table`/`artifact` methods are therefore the only implementation most families ever need.

use anyhow::Result;

use crate::localdemo::{self, Sink, Table};
use crate::queries;

/// One artifact: a family id, the bucket width the index advertises for it, and a table built from a parse.
pub trait Extractor: Sync {
    /// The family id, as `queries::FAMILIES` and the page's `DEMO_DRAW` spell it, and as the index's `id`.
    fn id(&self) -> &'static str;

    /// Bucket width in seconds, for the index's `s`. Read from the query family of the same id, so the number
    /// has one home; a family with no SQL counterpart overrides this.
    fn s(&self) -> i64 {
        family(self.id()).map(|f| f.s).unwrap_or(0)
    }

    /// Expected rows, for the index's `est` — the same lookup and the same reason.
    fn est(&self) -> i64 {
        family(self.id()).map(|f| f.est).unwrap_or(0)
    }

    /// This family's table, from the replay that has already been parsed.
    ///
    /// The default is right for every family `localdemo::Sink` accumulates; the error is for a registration
    /// whose accumulator was never written, which must be a loud failure and not an empty artifact.
    fn table(&self, sink: &Sink) -> Result<Table> {
        sink.table(self.id()).ok_or_else(|| {
            anyhow::anyhow!(
                "`{}` is registered as a family but localdemo accumulates no such counter",
                self.id()
            )
        })
    }

    /// The artifact: parquet bytes for the table, in the provider's schema.
    fn artifact(&self, table: &Table) -> Result<Vec<u8>> {
        localdemo::parquet_bytes(table)
    }
}

/// The query family an id names, when the SQL set has one. `minions` does not: it is the family the provider
/// cannot produce, so it carries its own `s`/`est` in `families/minions.rs` rather than being invented here.
fn family(id: &str) -> Option<&'static queries::Family> {
    queries::FAMILIES.iter().find(|f| f.id == id)
}

/// The extractor registered for an id, if one is. Used by the tests and by nothing in the flow — the flow
/// iterates the registry, so a family the registry does not list is a family nothing writes.
pub fn by_id(id: &str) -> Option<&'static dyn Extractor> {
    super::families::REGISTRY.iter().copied().find(|e| e.id() == id)
}
