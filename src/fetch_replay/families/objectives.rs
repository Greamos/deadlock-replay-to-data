//! `objectives`: the four structure classes (`CNPC_Boss_Tier2`, `CNPC_Boss_Tier3`, `CNPC_BarrackBoss`,
//! `CNPC_MidBoss`) per 60 s bucket, with the `kind` that says which of the four a row counts.

use crate::fetch_replay::extract::Extractor;

pub struct Objectives;

impl Extractor for Objectives {
    fn id(&self) -> &'static str {
        "objectives"
    }
}
