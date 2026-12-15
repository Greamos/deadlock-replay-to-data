//! `creeps`: one row per side per 30 s bucket, the count and the average position of every `CNPC_Trooper`
//! observation in it. The provider's family, unchanged — the map's lane heatmap.

use crate::fetch_replay::extract::Extractor;

pub struct Creeps;

impl Extractor for Creeps {
    fn id(&self) -> &'static str {
        "creeps"
    }
}
