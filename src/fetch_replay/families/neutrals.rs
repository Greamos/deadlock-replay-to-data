//! `neutrals`: `CNPC_TrooperNeutral` per 60 s bucket, grouped by camp cell rather than by side — a neutral
//! camp belongs to the map, not to a team. A street-brawl replay has no such entity class and this family then
//! legitimately holds zero rows.

use crate::fetch_replay::extract::Extractor;

pub struct Neutrals;

impl Extractor for Neutrals {
    fn id(&self) -> &'static str {
        "neutrals"
    }
}
