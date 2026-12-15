//! `creepCells`: the same trooper observations as `creeps`, kept per coarse cell (`queries::CELL_COARSE`) per
//! side instead of collapsed into one centroid. Strictly more than the centroid and nothing guessed — a lane is
//! derived from these rows by the geometry the page already builds from the map asset.

use crate::fetch_replay::extract::Extractor;

pub struct CreepCells;

impl Extractor for CreepCells {
    fn id(&self) -> &'static str {
        "creepCells"
    }
}
