//! `creepsBoss`: the same shape as `creeps`, over `CNPC_TrooperBoss` — the mid-boss troopers a lane sends
//! instead of a normal wave.

use crate::fetch_replay::extract::Extractor;

pub struct CreepsBoss;

impl Extractor for CreepsBoss {
    fn id(&self) -> &'static str {
        "creepsBoss"
    }
}
