//! A `.dem` on disk → the same five families the provider's demo job returns.
//!
//! The helper used to be a *client* of a demo job: it submitted SQL plans, waited, and downloaded
//! parquet. This module is the other half — it reads the replay the user already has and writes the same
//! artifacts locally, so a match can be drawn without a job, a quota window, or a network at all.
//!
//! # Datasets → families
//!
//! `boon-deadlock` 0.20.0's Rust API has no dataset layer (the `troopers`/`objectives`/`neutrals` frames
//! belong to the Python bindings). What it has is the stream those frames are computed from:
//! `Parser::run_to_end_filtered`, one callback per decoded tick, with the entities that tick carried. So
//! every family here is an aggregate over **packet observations** of one entity class, which is exactly
//! what the provider's SQL aggregates: `count(*)` over a table with one row per entity per packet.
//!
//! | `queries.rs` table    | this module           | family       | bucket |
//! |-----------------------|-----------------------|--------------|--------|
//! | `CNPC_Trooper`        | `CNPC_Trooper`        | `creeps`     | 30 s   |
//! | `CNPC_Trooper`        | `CNPC_Trooper`        | `creepCells` | 30 s   |
//! | `CNPC_TrooperBoss`    | `CNPC_TrooperBoss`    | `creepsBoss` | 30 s   |
//! | `CNPC_TrooperNeutral` | `CNPC_TrooperNeutral` | `neutrals`   | 60 s   |
//! | `CNPC_Boss_Tier2` …   | the same four classes | `objectives` | 60 s   |
//!
//! # The one API decision this module exists to make
//!
//! `EntityContainer::iter()` is **not** the provider's table. It yields everything the container holds,
//! including entities that have left the packet stream (marked `active == false`) and entities decoded
//! once and never re-sent. Counting that way over match 144979883 (measured on this machine) gives
//! 8,648,751 trooper observations where the provider's artifact has 1,078,468, and for `objectives` it is
//! 25× too many on the walkers, because a static structure is re-sent rarely and held constantly.
//! `EntityContainer::updated_indices()` is the list of entities the *current packet* created or updated,
//! and counting only those reproduces the provider's `n` to the digit on every family of both checkable
//! matches here. There is no predicate over `iter()` that has the provider's meaning; the packet list is
//! the meaning.
//!
//! # What we compute ourselves, because the crate gives values and not a plan
//!
//! * the bucket, `floor(tick / 64 / s)`, from `Context::tick()` — the crate deals in **ticks**, 64 per
//!   second, so nothing is converted to seconds and the bucket matches the SQL's arithmetic exactly
//!   (integer `tick / 64 / s` is `floor` for the ticks a replay has);
//! * the side, `m_iTeamNum` 2|3 → 0|1 and everything else → 2, which is `queries.rs::team_sql`;
//! * the map frame: `boon::world_position` is `cell * 512 + offset - 32768`
//!   (`boon::position::WORLD_HALF`), while the frame `queries.rs::ORIGIN` was measured against is
//!   `cell * 512 + offset`. `SHIFT` folds that 32768 into the origin, so
//!   `world + SHIFT == cell * 512 + offset + ORIGIN`, which is the number the provider's SQL produced.
//!   Checked as algebra in this module's tests and as a maximum |Δ| of 0.0000 world units over every
//!   bucket of `tests/localdemo_vs_provider.rs`;
//! * the coarse cell `round(x / 2048)` and the camp key `round(x / 256)`, per row, from the row's own
//!   position — not from the group's centroid;
//! * the centroid: a sum divided once at the end, over the observations that had a position. The
//!   provider's `avg` skips nulls, and so does this: a group whose observations carried no position keeps
//!   its `n` and gets a null `x`/`y`, which is what the provider writes too (38 such rows in `creeps` of
//!   match 144979883, holding 635 observations between them).
//!
//! # What this module deliberately does not do
//!
//! * `players`, `kills` and `damage` are not produced: they are not entity families in the sense above
//!   (`kills`/`damage` are game events whose team join the demo does not carry directly), and an index
//!   that claims a family the page then finds empty is worse than an index that does not list it.
//! * a class the replay does not carry yields a family with zero rows. A street-brawl replay has no
//!   `CNPC_TrooperNeutral` entities; the honest artifact for that is an empty one, never rows invented to
//!   look like another match's.

use anyhow::{Context as _, Result};
use boon::ziplines::{ZiplineChangeKind, ZiplineHistory};
use boon::Parser;
use boon::FieldValue;
use parquet::basic::Compression;
use parquet::data_type::{ByteArray, ByteArrayType, DoubleType, Int64Type};
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use crate::queries;

/// The provider's ticks are the demo's ticks: 64 per second, the rate every measured row ran at.
const TICK_RATE: i64 = 64;

/// Half Deadlock's 128-cell world grid, in Hammer units — `boon::position::WORLD_HALF`, repeated because
/// `SHIFT` has to explain itself without a `use` path.
const WORLD_HALF: f64 = 32768.0;

/// `boon` reports `cell * 512 + offset - WORLD_HALF`; `queries.rs::ORIGIN` maps `cell * 512 + offset` into
/// the map frame. One constant, so a row's `x` is `world_x + SHIFT[0]` and nothing is corrected twice.
const SHIFT: [f64; 2] = [
    queries::ORIGIN[0] + WORLD_HALF,
    queries::ORIGIN[1] + WORLD_HALF,
];

const TROOPER: &str = "CNPC_Trooper";
const TROOPER_BOSS: &str = "CNPC_TrooperBoss";
const TROOPER_NEUTRAL: &str = "CNPC_TrooperNeutral";
/// The two classes the `board` family reads: the controller carries the whole scoreboard, and its hero pawn carries
/// the position. Named apart from [`classes`] on purpose — they feed no aggregate, and `slot()` answering `None` for
/// them is what keeps a class the family counters do not bucket out of them.
const CONTROLLER: &str = "CCitadelPlayerController";
const HERO_PAWN: &str = "CCitadelPlayerPawn";
/// The team entity carries `m_vecFOWEntities`: the game's own minimap feed, which is per team and not per player.
/// Its `m_iScore` and the game rules' `m_iWinningTeam` are the two halves of the `result` family.
const TEAM: &str = "CCitadelTeam";
/// The game rules entity: `m_pGameRules.m_iWinningTeam` is where a finished match says who won. Its field names carry
/// the `m_pGameRules.` prefix the way the board's carry `m_PlayerDataGlobal.` — see [`RulesKeys`].
const GAME_RULES: &str = "CCitadelGameRulesProxy";

/// A SteamID is a Deadlock account id plus this, which is the same subtraction the pak does.
const STEAM_BASE: i64 = 76561197960265728;
/// `queries.rs::FAMILIES`' `objectives` parts, in the order their `kind` is assigned there. Kinds 0 and 1
/// are proven against the provider's artifacts by coordinate and by count; kinds 2 and 3 have not been
/// observed on this machine (neither replay here carries `CNPC_BarrackBoss` or `CNPC_MidBoss`), so they keep
/// the mapping `queries.rs` pins and stay marked unverified rather than renumbered.
const OBJECTIVE_CLASSES: &[(&str, i64)] = &[
    ("CNPC_Boss_Tier2", 0),
    ("CNPC_Boss_Tier3", 1),
    ("CNPC_BarrackBoss", 2),
    ("CNPC_MidBoss", 3),
];

/// One pass materialises exactly these: three trooper classes and the four objective ones.
fn classes() -> Vec<&'static str> {
    let mut v = vec![TROOPER, TROOPER_BOSS, TROOPER_NEUTRAL];
    v.extend(OBJECTIVE_CLASSES.iter().map(|(c, _)| *c));
    v
}

/// Which slot a class fills in the fixed-size key cache: 0 trooper, 1 boss, 2 neutral, 3.. objective.
fn slot(class: &str) -> Option<usize> {
    match class {
        TROOPER => Some(0),
        TROOPER_BOSS => Some(1),
        TROOPER_NEUTRAL => Some(2),
        _ => OBJECTIVE_CLASSES
            .iter()
            .position(|(c, _)| *c == class)
            .map(|i| 3 + i),
    }
}

/// Field keys resolved once per class from the serializer the replay carries. `None` means the class does
/// not publish that field, which is a different fact from the field being zero.
struct Keys {
    team: Option<u64>,
    cell: [Option<u64>; 2],
    vec: [Option<u64>; 2],
}

impl Keys {
    fn resolve(serializer: &boon::Serializer) -> Self {
        // The body component sits under the skeleton instance's origin on every class measured here; the
        // flat path is what other serializers publish. Tried in that order.
        let at = |axis: &str| {
            serializer
                .resolve_field_key(&format!("CBodyComponent.m_skeletonInstance.m_vecOrigin.{axis}"))
                .or_else(|| serializer.resolve_field_key(&format!("CBodyComponent.{axis}")))
        };
        Self {
            team: serializer.resolve_field_key("m_iTeamNum"),
            cell: [at("m_cellX"), at("m_cellY")],
            vec: [at("m_vecX"), at("m_vecY")],
        }
    }

    /// The entity's position in the map frame, or `None` when this entity was never sent one — the case
    /// that produces the provider's null `x`/`y` rows.
    fn position(&self, entity: &boon::Entity) -> Option<(f64, f64)> {
        let (cell_x, vec_x) = (self.cell[0]?, self.vec[0]?);
        let (cell_y, vec_y) = (self.cell[1]?, self.vec[1]?);
        // The keys resolving is not the entity carrying them: `get_i64`/`get_f32` answer 0 for a field an
        // entity never received, and the provider's table has NULL in that column instead of zero. Presence
        // is the test, and it is the difference between 86 and 124 rows of `creeps` on match 144979883.
        for key in [cell_x, cell_y, vec_x, vec_y] {
            entity.field_value(Some(key))?;
        }
        // `world_position` takes one array per axis; z is aggregated by nothing here, so it stays
        // unresolved rather than being read and thrown away.
        let world = boon::world_position(
            entity,
            [Some(cell_x), Some(cell_y), None],
            [Some(vec_x), Some(vec_y), None],
        );
        let (x, y) = (world[0] as f64 + SHIFT[0], world[1] as f64 + SHIFT[1]);
        if x.is_finite() && y.is_finite() {
            Some((x, y))
        } else {
            None
        }
    }
}

/// One team's sighting of an enemy hero on its own minimap, from `CCitadelTeam.m_vecFOWEntities` — the row of the
/// `fow` family. `x`/`y` are decoded from the game's own 0-255 quantisation; `vis` is `m_bVisibleOnMap` as 0/1, so a
/// row that is only a last-seen position is distinguishable from one the recording client could actually see.
#[derive(Clone, Copy)]
struct Fow {
    team: i64,
    hero: i64,
    x: f64,
    y: f64,
    vis: i64,
}

/// One purchase or sale, from `k_EUserMsg_ItemPurchaseNotification`: the row of the `items` family.
///
/// The message carries the **player slot** directly (`userid` is a `CPlayerSlot`, not an entity index), the ability or
/// item id, and a `sell` flag — so a build is one row per event with its own purchase time, which is the thing the
/// provider's document gives and a scoreboard cannot. There is **no price field**: a price would have to be joined from
/// `CurrencyChanged`, and this family does not claim one.
struct Item {
    t: i64,
    /// The message's `userid` — a `CPlayerSlot`, which is **not** a match slot: it is assigned when a player connects,
    /// so it is a permutation of the twelve seats and has to be resolved through the `userinfo` string table.
    user: i64,
    item: i64,
    sell: i64,
    quickbuy: i64,
}

/// What the `userinfo` string table says about one `CPlayerSlot`: the account that slot's purchases and deaths belong
/// to, and the name the player was using in this match. Both come out of one `CMsgPlayerInfo`, so they are one value
/// rather than two maps keyed the same way — a second map is a second chance for the pairing to disagree with itself.
struct Userinfo {
    account: i64,
    /// `personaname` exactly as the file carries it. Not title-cased, not trimmed to a word, not de-duplicated: it is
    /// the player's own string, and the page shows it as given.
    name: String,
}

/// One player as the **replay** names them, published in the index document beside the artifacts.
///
/// `slot` is the same `player_slot` the board family draws — `m_unLobbyPlayerSlot`, 1..12 — so a reader joins this to
/// the roster on the number it already has; `account` is the board's own account column, for a reader that holds an
/// account id and no seat. Two keys because the page has both and picking one would make the other a lookup.
#[derive(Clone, Debug, serde::Serialize)]
pub struct PlayerName {
    pub slot: i64,
    pub account: i64,
    pub name: String,
}

/// How many assisters a death row can carry: five, because that is how many slots `player_death` has
/// (`assister1controller` … `assister5controller`). The measured maximum over **both** streams on match 154432237 was
/// four, so the fifth column is the message's own capacity rather than a guess.
const ASSISTS: usize = 5;

/// The assist columns, in the order [`DEATH`] declares them: the two lists have to agree, and a name is what
/// `Table::i64` looks a column up by.
const ASSIST_COLUMNS: [&str; ASSISTS] = ["a1", "a2", "a3", "a4", "a5"];

/// Which message a death came from. They do not carry the same fields, and the column-by-column choice between them
/// is not a preference: it is the table on [`Death`].
#[derive(Clone, Copy, PartialEq)]
enum DeathSource {
    /// `player_death`, the legacy Source-1 key-based event. Names the victim, the killer and the assisters as
    /// `CPlayerSlot`s, and carries `headshot`.
    PlayerDeath,
    /// `k_EUserMsg_HeroKilled` (319). Names hero **pawns** by entity index, and carries no `headshot`.
    HeroKilled,
}

/// One death, from the two messages that report it: the row of the `deaths` family.
///
/// Match 154432237 emits both — legacy `player_death` and `k_EUserMsg_HeroKilled` (319) — **85 times each, on the
/// same 85 ticks**, so every row here is written twice and the columns take whichever message was measured correct
/// for them:
///
/// | column | source | why that one |
/// |---|---|---|
/// | `victim`, `killer` | `player_death` first, `HeroKilled` as the fallback | both reproduce the document on 85 of 85, but the legacy message names a `CPlayerSlot` while `HeroKilled` names an entity index — and its `entindex_attacker` is **not always an entity**: 2 of the 85 carry 2851 and 3072, an inflictor id in an entity field. `entindex_scorer` is the credited killer and is right on all 85 |
/// | `a1`..`a5` | `HeroKilled` first, `player_death` as the fallback | `HeroKilled`'s list adds up to the document's own `players[].assists` **12 of 12 (139 assists)**; the legacy list comes up 7 short (8 of 12, 132), which is the same 7 deaths where the two lists disagree at all |
/// | `headshot` | `player_death` only | `HeroKilled` has no such field. 5 of the 85 deaths are headshots |
///
/// `killer` is 0 when the event named nobody this replay resolves to a seat — a tower or the environment — and never a
/// thirteenth player. Read a row with `killer = 0` as "no player was credited", which is the same thing the document
/// would have to say with a null.
struct Death {
    /// The second the death message was sent at: `tick / 64`, the same arithmetic every bucket here uses.
    t: i64,
    /// `player_slot` of the victim, 1..=12 — the document's own numbering, so a row lands on the card the document's
    /// `death_details[]` entry does.
    victim: i64,
    /// `player_slot` of the killer, or 0 (see above).
    killer: i64,
    /// The assisters' `player_slot`s in the order the game listed them, 0 for a slot the game did not fill.
    assist: [i64; ASSISTS],
    /// The legacy event's own `headshot` flag: `Some(1)` or `Some(0)` when `player_death` reported this death,
    /// `None` when only `HeroKilled` did — so a replay without the legacy stream reads "not known to be one" rather
    /// than a 0 that claims "no".
    headshot: Option<i64>,
}

/// One minion's sample for one second: the row of the `minions` family.
#[derive(Clone, Copy, Default)]
struct Minion {
    team: i64,
    x: Option<f64>,
    y: Option<f64>,
}

/// One player's scoreboard line for one second: the row of the `board` family.
///
/// Every number here was read off `CCitadelPlayerController` at that tick, so the row is what the game itself knew —
/// not an aggregate, not an interpolation. `account`, `team`, `hero` and `lane` do not move for a match, but they are
/// carried on every row on purpose: a reader that had to find the first row of a player before it could name him
/// would fail on a truncated artifact, and eight bytes a row is the cheaper mistake.
#[derive(Clone, Copy, Default)]
struct Board {
    account: i64,
    team: i64,
    hero: i64,
    lane: i64,
    level: i64,
    hp: i64,
    hp_max: i64,
    regen: f64,
    respawn: f64,
    alive: i64,
    gold: i64,
    net: i64,
    ap: i64,
    kills: i64,
    deaths: i64,
    assists: i64,
    streak: i64,
    last_hits: i64,
    denies: i64,
    npc_kills: i64,
    hero_dmg: i64,
    obj_dmg: i64,
    hero_heal: i64,
    self_heal: i64,
    x: Option<f64>,
    y: Option<f64>,
}

/// The controller's scoreboard keys, resolved once per class.
///
/// **Every one of these is under the dotted field name `m_PlayerDataGlobal.`** — the prefix is part of the field's name
/// on the wire and not a nested struct, so `resolve_field_key("m_iGold")` answers `None` while
/// `resolve_field_key("m_PlayerDataGlobal.m_iGold")` answers the value. The names were read off a real replay with
/// `inventory`'s `board_probe`, which lists every field the file actually carries; two of them are not the names the
/// obvious guess would give, and both are marked below.
struct BoardKeys {
    steam: Option<u64>,
    slot: Option<u64>,
    team: Option<u64>,
    /// `m_nAssignedLane` is the lane the player is *in* and `m_nOriginalLaneAssignment` the one they were given; the
    /// second is the one the provider's document publishes as `assigned_lane`, so it is read first and the other is
    /// only the fallback.
    lane: [Option<u64>; 2],
    pawn: [Option<u64>; 2],
    hero: Option<u64>,
    level: Option<u64>,
    hp: Option<u64>,
    hp_max: Option<u64>,
    regen: Option<u64>,
    respawn: Option<u64>,
    alive: Option<u64>,
    gold: Option<u64>,
    net: Option<u64>,
    ap: Option<u64>,
    kills: Option<u64>,
    /// `m_iDeaths`, **not** `m_iPlayerDeaths`: the kills and assists fields are named for the player, the deaths one
    /// is not, and a guess here reads 0 for every player for the whole match.
    deaths: Option<u64>,
    assists: Option<u64>,
    streak: Option<u64>,
    last_hits: Option<u64>,
    denies: Option<u64>,
    npc_kills: Option<u64>,
    hero_dmg: Option<u64>,
    obj_dmg: Option<u64>,
    hero_heal: Option<u64>,
    self_heal: Option<u64>,
}

impl BoardKeys {
    fn resolve(serializer: &boon::Serializer) -> Self {
        // `m_PlayerDataGlobal` is a field NAME, not a struct: one prefix, spelled once.
        let at = |name: &str| serializer.resolve_field_key(&format!("m_PlayerDataGlobal.{name}"));
        Self {
            steam: serializer.resolve_field_key("m_steamID"),
            slot: serializer.resolve_field_key("m_unLobbyPlayerSlot"),
            team: serializer.resolve_field_key("m_iTeamNum"),
            lane: [
                serializer.resolve_field_key("m_nOriginalLaneAssignment"),
                serializer.resolve_field_key("m_nAssignedLane"),
            ],
            pawn: [
                serializer.resolve_field_key("m_hHeroPawn"),
                serializer.resolve_field_key("m_hPawn"),
            ],
            hero: at("m_nHeroID"),
            level: at("m_iLevel"),
            hp: at("m_iHealth"),
            hp_max: at("m_iHealthMax"),
            regen: at("m_flHealthRegen"),
            respawn: at("m_flRespawnTime"),
            alive: at("m_bAlive"),
            gold: at("m_iGold"),
            net: at("m_iGoldNetWorth"),
            ap: at("m_iAPNetWorth"),
            kills: at("m_iPlayerKills"),
            deaths: at("m_iDeaths"),
            assists: at("m_iPlayerAssists"),
            streak: at("m_iKillStreak"),
            last_hits: at("m_iLastHits"),
            denies: at("m_iDenies"),
            npc_kills: at("m_iNPCKills"),
            hero_dmg: at("m_iHeroDamage"),
            obj_dmg: at("m_iObjectiveDamage"),
            hero_heal: at("m_iHeroHealing"),
            self_heal: at("m_iSelfHealing"),
        }
    }
}

/// One side's line: the row of the `result` family.
///
/// Read from `CCitadelTeam.m_iScore` once a second **off the container**, for the reason `board_sample` gives: a team
/// entity is re-sent when one of its fields changes and held in between, so `updated_indices()` answers with the second
/// a score moved and with nothing for the seconds either side of it. `win` is deliberately *not* stored here: it is
/// [`Sink::winner`] applied once when the table is built, so the winner has one home and two rows cannot disagree
/// about which side won.
struct Outcome {
    /// The last second this side's numbers were read at — `tick / 64`, the same arithmetic every bucket here uses.
    t: i64,
    /// 0|1, the document's own frame.
    team: i64,
    /// `m_iScore`: measured Amber 51 / Sapphire 34 at the final second of match 154432237, and never once falling over
    /// the 85 changes the pair took (`Sink::result_score_fell` is 0 on that match).
    score: i64,
}

/// The result's field name, resolved once from the game rules entity's serializer.
///
/// **`m_pGameRules.` is a field name prefix, not a nested struct** — the same trap `m_PlayerDataGlobal.` sets for the
/// board: `resolve_field_key("m_iWinningTeam")` answers `None` while `m_pGameRules.m_iWinningTeam` answers the value.
/// Read off a real replay with `examples/result_probe`, which prints the class table the demo declares (the rules
/// entity is `CCitadelGameRulesProxy`, class id 664 of 897) and every field on it, then the winner's own series.
struct RulesKeys {
    /// `-1` while the match runs, then the winning side **in the wire's own numbering** (2 Amber, 3 Sapphire) — not
    /// the document's 0|1, and the mapping is [`Sink::result_sample`]'s. Measured: it moves exactly once in a match, at
    /// 1955 s of 1994, and the message below names the same side one second earlier.
    winning: Option<u64>,
}

impl RulesKeys {
    fn resolve(serializer: &boon::Serializer) -> Self {
        Self {
            winning: serializer.resolve_field_key("m_pGameRules.m_iWinningTeam"),
        }
    }
}

/// `CCitadelTeam`'s own two: which side an entity is, and its score.
///
/// Measured on match 154432237, five team entities are in the container — `0 Unassigned`, `1 Spectator`,
/// `2 Amber`, `3 Sapphire`, `4 NEUTRAL`, 1 994 samples each — so `m_iTeamNum` is **raw** and 0 and 1 are entities and
/// not sides. Writing them through as teams would put two rows of zeroes on a two-sided result.
struct TeamKeys {
    team: Option<u64>,
    score: Option<u64>,
}

impl TeamKeys {
    fn resolve(serializer: &boon::Serializer) -> Self {
        Self {
            team: serializer.resolve_field_key("m_iTeamNum"),
            score: serializer.resolve_field_key("m_iScore"),
        }
    }
}

/// One ownership change on one zipline node: the row of the `ziplines` family.
///
/// A row appears when a node is first observed and again whenever its owner flips, so the page holds the latest row per
/// node up to the playhead and draws who owns which lane, when. `node` is the crate's **full entity handle** (serial
/// and index packed together), not the entity index: an index is reused within a match, and a reused index would join
/// two different nodes into one run of ownership.
struct Zipline {
    t: i64,
    node: i64,
    /// 0|1 for the two sides, 2 for a node nobody owns — the page's frame, from the wire's raw 2 / 3 / anything else.
    team: i64,
    /// `m_iPrimaryLane`, or -1 for a node the game gave no lane.
    lane: i64,
    x: f64,
    y: f64,
}

/// One group of the aggregate. `n` is the provider's `count(*)`; `m` is how many of those observations had
/// a position, which is the divisor `avg` uses.
#[derive(Clone, Copy, Default)]
pub struct Acc {
    pub n: i64,
    m: i64,
    sx: f64,
    sy: f64,
}

impl Acc {
    fn add(&mut self, at: Option<(f64, f64)>) {
        self.n += 1;
        if let Some((x, y)) = at {
            self.m += 1;
            self.sx += x;
            self.sy += y;
        }
    }
    fn centre(&self) -> Option<(f64, f64)> {
        if self.m == 0 {
            None
        } else {
            Some((self.sx / self.m as f64, self.sy / self.m as f64))
        }
    }
}

/// Everything one pass accumulates, keyed so iteration order is the SQL's `ORDER BY` terms. A `None` in a
/// cell/camp key is the provider's `NULL` group: observations that had no position.
#[derive(Default)]
pub struct Sink {
    /// The optional `--raw` dump: every observation, in chunked files. `None` for every ordinary parse.
    pub raw: Option<RawDump>,
    creeps: BTreeMap<(i64, i64), Acc>,
    creeps_boss: BTreeMap<(i64, i64), Acc>,
    neutrals: BTreeMap<(i64, Option<i64>), Acc>,
    objectives: BTreeMap<(i64, i64, i64), Acc>,
    creep_cells: BTreeMap<(i64, i64, Option<i64>, Option<i64>), Acc>,
    /// `(second, entity idx)` -> that minion's one sample for the second.
    minions: BTreeMap<(i64, i64), Minion>,
    /// `(second, player slot)` -> that player's scoreboard line for the second. Keyed by the lobby slot rather than by
    /// the entity index, because the index is a slot in the entity array and the page has to recognise its own player
    /// across a match; the lobby slot is the same number the game's board publishes as `player_slot`.
    board: BTreeMap<(i64, i64), Board>,
    /// `(second, userid, item, sell)` -> one purchase or sale. Keyed so a repeated event cannot double a row.
    items: BTreeMap<(i64, i64, i64, i64), Item>,
    /// `(tick, victim slot)` -> one death. Keyed by the **tick** and not the second so that two heroes dying inside one
    /// second stay two rows, and by the victim so the two messages that report one death land on one row instead of two.
    deaths: BTreeMap<(i64, i64), Death>,
    /// The damage stream: `(bucket, slot, source ability, citadel type) -> (dealt, taken, events)`. `k_EUserMsg_Damage`
    /// fires 62 048 times in a 33-minute match and only 14 583 of those are hero-to-hero, so the family is a 5 s bucket
    /// and not an event log: a per-event table would be ~85 KB for the same information a reader wants (who hurt whom,
    /// with what, and how much), and 62 048 rows is a quarter of the page's whole row ceiling for one match.
    ///
    /// One event writes TWO rows' worth of information — the dealer's `dealt` and the victim's `taken` — so a row here
    /// means "this player, in this bucket, through this source", and `dealt + taken` per row is not a quantity, it is
    /// two different players' totals that happen to share a source.
    damage: BTreeMap<(i64, i64, i64, i64), (f64, f64, i64)>,
    /// Hero pawn entity index -> `player_slot`, from the controllers' own `m_hHeroPawn`/`m_hPawn`. `HeroKilled` names
    /// pawns, and a pawn index is not a seat: on match 154432237 the twelve pawns are entity indices 74, 75, 77, 78,
    /// 80, 84, 85, 86, 90, 91, 92, 95 against lobby slots 11, 9, 7, 6, 4, 1, 5, 3, 10, 2, 12, 8.
    pawn_seat: BTreeMap<i32, i64>,
    /// SteamID account -> `player_slot`, from the board. The join that turns a `CPlayerSlot` into the number the page
    /// draws; `items` and `deaths` both read this one map rather than each deriving their own.
    seat_of_account: BTreeMap<i64, i64>,
    /// `(second, observer team, hero)` -> that team's latest sighting in the second. Keyed by hero rather than by entry
    /// index because the entry list is a 124-slot ring: the same hero is a different entry on the next tick.
    fow: BTreeMap<(i64, i64, i64), Fow>,
    /// The crate's own minimap reader, built on the first tick that has the team serializer.
    minimap: Option<boon::replay_inputs::EnemyMinimap>,
    /// Side (0|1) -> that side's line, read once a second off the team entities. Two rows, or none when the replay has
    /// no team entities at all.
    result: BTreeMap<i64, Outcome>,
    /// The winning side as `m_pGameRules.m_iWinningTeam` last said it, mapped to 0|1: `None` until the match is over,
    /// and `None` for the whole of an abandoned recording. `None` is the honest answer there; 0 would claim Amber won.
    pub winner: Option<i64>,
    /// The same fact from `k_EUserMessage_GameOver` (346), which the game sends once: measured, one message at 1954 s
    /// of a 1994 s match, agreeing with the field. Two sources so that one of them being renamed by a future build is a
    /// count that climbs rather than a winner that quietly disappears.
    pub winner_from_message: Option<i64>,
    /// The two sources naming different sides. Measured 0 on match 154432237.
    pub result_disagreements: i64,
    /// Game-over messages that called themselves a test (`just_a_test`), and were therefore not believed. Measured 0.
    pub result_test_messages: i64,
    /// Samples of a team entity whose `m_iTeamNum` is not one of the two sides (`0 Unassigned`, `1 Spectator`,
    /// `4 NEUTRAL`): counted, never written as a third team.
    pub result_not_sides: i64,
    /// Steps where a side's `m_iScore` went down. Measured 0 across the 85 changes of match 154432237, which is what
    /// makes the last observed score the final score.
    pub result_score_fell: i64,
    /// The first second the game named a side — the earlier of the rules field's flip and the game-over message. This
    /// is what the rows are stamped with (see [`Sink::settle_winner`]), and the reason it is not "the last second read"
    /// is measured: the replay keeps recording after the match is over, 1 994 s of demo for a 1 955 s match, so a stamp
    /// taken at the last tick is outside the match the page draws a playhead over.
    winner_second: Option<i64>,
    /// `(tick, node handle)` -> one ownership change. Keyed by the tick as well as the node so a change log that
    /// reported one node twice in one tick cannot write two rows a page would draw at the same instant.
    ziplines: BTreeMap<(i64, i64), Zipline>,
    /// The crate's own zipline change log: nodes it placed, changes it recorded, and the changes it could not place
    /// (a node whose position the replay never carried, which is left out rather than written at (0, 0) — the middle
    /// of the map, and a lie).
    pub ziplines_nodes: i64,
    pub ziplines_changes: i64,
    pub ziplines_unplaced: i64,
    /// Changes that named neither side: `team = 2` rows, which the page paints as neutral. Measured 1 097 of 3 985.
    pub ziplines_unowned: i64,
    /// `userid` -> what the `userinfo` string table says about that slot. Read once, because a `CPlayerSlot` is what a
    /// purchase message names and a seat is what the page draws; the name from the same entry is what
    /// [`Sink::names`] publishes.
    userinfo: BTreeMap<i64, Userinfo>,
    /// Set when the cap stopped the collection, so a truncated family reads as truncated rather than as a short
    /// match.
    pub minion_rows_capped: bool,
    /// The same, for `board`.
    pub board_rows_capped: bool,
    keys: [Option<Keys>; 7],
    /// The controller's scoreboard keys and its hero pawn's position keys, resolved on the first packet that carries
    /// the class.
    board_keys: Option<BoardKeys>,
    pawn_keys: Option<Keys>,
    /// The result's two serializers, resolved the first time each entity is seen.
    rules_keys: Option<RulesKeys>,
    team_keys: Option<TeamKeys>,
    /// Controllers seen with no SteamID, and with a side that is not one of the two: the recorder, and anything else
    /// that is not a player. Reported rather than silently dropped.
    pub board_not_players: i64,
    /// `k_EUserMsg_HeroKilled` events decoded, and legacy `player_death` events parsed. Both are 85 on match
    /// 154432237; a match where one of them is 0 is a build that stopped emitting that message, which is the one thing
    /// that would quietly empty a column of this family (its `headshot`, or its assist lists).
    pub hero_killed_events: i64,
    pub player_death_events: i64,
    /// Deaths whose victim did not resolve to a seat, so no row could be written: a pawn the board never saw, or a
    /// `CPlayerSlot` the `userinfo` table does not name. Reported, never invented as a thirteenth player.
    pub deaths_unplaced: i64,
    /// Deaths where the two messages named a different killer or a different assist list. Counted rather than resolved:
    /// the columns take their documented source either way (see [`Death`]), and a count that climbs is the signal that
    /// the two messages no longer mean what they meant on the match they were measured on.
    pub deaths_disagreements: i64,
    /// Diagnostics the binary prints, so "the family is empty" reads as "the class is absent" rather than
    /// being guessed at.
    pub ticks: i64,
    pub first_tick: i64,
    pub last_tick: i64,
    pub observations: i64,
    pub without_position: i64,
    /// PVS-leave rows: an entity that left the packet before it was deleted. The provider's tables carry
    /// them as rows with no side and no position, so they are counted here rather than inferred.
    pub pvs_leaves: i64,
}

impl Sink {
    /// One tick, from the entities that tick's packet actually carried.
    fn observe(&mut self, ctx: &boon::Context) {
        let tick = ctx.tick() as i64;
        self.ticks += 1;
        if self.ticks == 1 {
            self.first_tick = tick;
        }
        self.last_tick = self.last_tick.max(tick);

        // The packet's entities, not the container's: see the module docs.
        let updated: Vec<i32> = ctx.entities().updated_indices().to_vec();
        for idx in updated {
            let Some(entity) = ctx.entities().get(idx) else {
                continue;
            };
            let Some(slot) = slot(&entity.class_name) else {
                continue;
            };
            if self.keys[slot].is_none() {
                let Some(serializer) = ctx.serializers().get(&entity.class_name) else {
                    continue;
                };
                self.keys[slot] = Some(Keys::resolve(serializer));
            }
            let keys = self.keys[slot].as_ref().expect("resolved just above");
            let at = keys.position(entity);
            self.observations += 1;
            if at.is_none() {
                self.without_position += 1;
            }
            // 2|3 are the two sides; anything else is neutral or unknown and becomes 2, as
            // `queries.rs::team_sql` decides it.
            let team = match entity.get_i64(keys.team) {
                2 => 0,
                3 => 1,
                _ => 2,
            };
            // The minions themselves, beside the aggregate: a trooper gets one row per second, not one per packet.
            if slot == 0 {
                self.minion_sample(tick, idx, team, at);
            }
            self.record(slot, tick, team, at);
            if let Some(raw) = self.raw.as_mut() {
                raw.push(tick, slot, idx, at);
            }
        }

        // A PVS-leave is a row in the provider's table too, and it carries no fields: the entity is gone
        // from the packet, so there is no side and no position to read. That is the whole of the provider's
        // `team = 2` bucket with a null `x`/`y` — 635 rows of `creeps` on match 144979883, which is exactly
        // `CNPC_Trooper`'s count of `LeftPvs` transitions, and 84/2 325 on match 144979884. Leaving them out
        // loses a side the page paints as neutral and shifts every family's totals by that amount.
        let left: Vec<usize> = ctx
            .entities()
            .entity_changes()
            .iter()
            .filter(|c| matches!(c.kind, boon::EntityChangeKind::LeftPvs))
            .filter_map(|c| slot(&c.class_name))
            .collect();
        for slot in left {
            self.record(slot, tick, 2, None);
            self.pvs_leaves += 1;
        }

        // The scoreboard, once a second, from the container rather than from this packet's list. A controller is not
        // re-sent every tick and a pawn is re-sent when it moves, so `updated_indices()` would answer with the players
        // who happened to change this tick — the container holds what every entity's last packet said, which is the
        // same view a client in that match had. That is why the twelve players come out complete (1 994 of 1 994
        // seconds each, measured) instead of gappy.
        if tick % TICK_RATE == 0 {
            self.board_sample(ctx, tick / TICK_RATE);
            self.result_sample(ctx, tick / TICK_RATE);
        }
        // THE GAME'S OWN MINIMAP FEED. `m_vecFOWEntities` is a 124-slot ring of what each team can see of the other, and
        // the crate's reader has to be given every tick to keep its last-seen history straight: `emit` only decides
        // whether this tick's state becomes rows. Every tick is 248 entries (124 slots x 2 teams) — 15 872 a second of
        // match, 31.6 M rows for one replay, and a page that cannot hold it. So rows are taken once a second, and only
        // for a sighting that carries a position: measured, that is one row per (second, observing team, enemy hero)
        // that the recording carried, 4 849 at 2 s and 9 752 at 1 s on match 154432237 (measured). The page repaints this layer
        // once per `DEMO_S.fow` seconds, so 1 s is the finest width that can show up at all.
        if self.minimap.is_none() {
            self.minimap = Some(boon::replay_inputs::EnemyMinimap::new(ctx.serializers()));
        }
        let emit = tick % TICK_RATE == 0;
        if let Some(minimap) = self.minimap.as_mut() {
            let second = tick / TICK_RATE;
            let seen: Vec<Fow> = minimap
                .update(ctx, emit)
                .iter()
                .filter_map(|o| {
                    let at = o.position?;
                    // The game's own quantisation: `world = q * 21504/255 - 10752`, verified on players and every
                    // objective class in `replay-lab/DATA_SURFACE.md`. The map frame is the page's: `+ ORIGIN + 32768`,
                    // which is `SHIFT`, so a row lands where the troopers land.
                    let span = 21504.0 / 255.0;
                    Some(Fow {
                        // the raw sides are 2 and 3; the page's frame is 0|1
                        team: match o.observer_team {
                            2 => 0,
                            3 => 1,
                            _ => return None,
                        },
                        hero: o.target_hero_id.unwrap_or(0),
                        x: at[0] as f64 * span - 10752.0 + SHIFT[0],
                        y: at[1] as f64 * span - 10752.0 + SHIFT[1],
                        vis: i64::from(o.visible_on_map.unwrap_or(false)),
                    })
                })
                .collect();
            for row in seen {
                self.fow.entry((second, row.team, row.hero)).or_insert(row);
            }
        }
    }

    /// One second of the scoreboard.    ///
    /// One row per player per second, and only the first packet of a second decides one: a second is the resolution the
    /// page draws at, and 64 rows a second would be 24 million for a match to render a motion nobody can see.
    ///
    /// The one field a later packet in the same second may still fill is the position, because a controller and its
    /// hero pawn are neither re-sent together nor every tick: the first packet of a second can arrive with a controller
    /// whose pawn has not moved yet, and "no position this second" is a different claim from "the position is the one
    /// it had". A packet that carries none never erases one that did.
    fn board_sample(&mut self, ctx: &boon::Context, second: i64) {
        /// Twelve players for an hour is 43 200 rows; the cap is four times that, and the same kind of guard the
        /// minion family has — a replay that somehow carries thousands of controllers must truncate loudly.
        const CAP: usize = 200_000;
        let mut fresh: Vec<(i64, Board)> = Vec::new();

        for (_, controller) in ctx
            .entities()
            .iter()
            .filter(|(_, e)| e.class_name.as_ref() == CONTROLLER)
        {
            let Some(serializer) = ctx.serializers().get(&controller.class_name) else {
                continue;
            };
            if self.board_keys.is_none() {
                self.board_keys = Some(BoardKeys::resolve(serializer));
            }
            let keys = self.board_keys.as_ref().expect("resolved just above");

            // Identity first: a controller with no SteamID is not a player. Measured on a real replay, the thirteenth
            // one in the container is the recording client (`DemoRecorder`, slot 13, team 1, no SteamID), and a row
            // for it would be a thirteenth player on a twelve-player board.
            let Some(steam) = keys.steam.and_then(|k| controller.get_u64(Some(k))) else {
                self.board_not_players += 1;
                continue;
            };
            if steam == 0 {
                self.board_not_players += 1;
                continue;
            }
            // The sides are 2 and 3 on the wire and 0|1 in the page's frame — the same mapping `queries.rs::team_sql`
            // and every other family here applies. A controller on neither side is the recorder or a spectator.
            let team = match controller.get_i64(keys.team) {
                2 => 0,
                3 => 1,
                _ => {
                    self.board_not_players += 1;
                    continue;
                }
            };
            let slot = match keys.slot {
                Some(k) if controller.field_value(Some(k)).is_some() => controller.get_i64(Some(k)),
                // A controller with no lobby slot cannot be placed on the board the page sorts by slot.
                _ => {
                    self.board_not_players += 1;
                    continue;
                }
            };

            // The pawn's own entity index, beside its position: `k_EUserMsg_HeroKilled` names pawns and not players, and
            // this is the one place in the pass where a pawn is joined to a seat. `or_insert` keeps the first answer —
            // twelve entries a match — and a pawn index that changes after a respawn is simply a second entry for the
            // same player rather than a moved one.
            let pawn = Self::pawn_position(&mut self.pawn_keys, ctx, controller, keys.pawn);
            if let Some((_, index)) = pawn {
                self.pawn_seat.entry(index).or_insert(slot);
            }
            // The account -> seat join `items` and `deaths` both need: a purchase names a `userid` and a kill names a
            // pawn, and the page draws neither.
            self.seat_of_account
                .entry(steam as i64 - STEAM_BASE)
                .or_insert(slot);
            let at = pawn.map(|(position, _)| position);
            let hold = |key: Option<u64>| key.map(|k| controller.get_i64(Some(k))).unwrap_or(0);
            let hold_f = |key: Option<u64>| {
                key.and_then(|k| match controller.field_value(Some(k)) {
                    Some(boon::FieldValue::F32(f)) => Some(*f as f64),
                    _ => None,
                })
                .unwrap_or(0.0)
            };
            fresh.push((
                slot,
                Board {
                    account: steam as i64 - STEAM_BASE,
                    team,
                    hero: hold(keys.hero),
                    lane: match (hold(keys.lane[0]), hold(keys.lane[1])) {
                        (0, 0) => -1,
                        (0, assigned) => assigned,
                        (original, _) => original,
                    },
                    level: hold(keys.level),
                    hp: hold(keys.hp),
                    hp_max: hold(keys.hp_max),
                    regen: hold_f(keys.regen),
                    respawn: hold_f(keys.respawn),
                    alive: i64::from(controller.get_bool(keys.alive)),
                    gold: hold(keys.gold),
                    net: hold(keys.net),
                    ap: hold(keys.ap),
                    kills: hold(keys.kills),
                    deaths: hold(keys.deaths),
                    assists: hold(keys.assists),
                    streak: hold(keys.streak),
                    last_hits: hold(keys.last_hits),
                    denies: hold(keys.denies),
                    npc_kills: hold(keys.npc_kills),
                    hero_dmg: hold(keys.hero_dmg),
                    obj_dmg: hold(keys.obj_dmg),
                    hero_heal: hold(keys.hero_heal),
                    self_heal: hold(keys.self_heal),
                    x: at.map(|p| p.0),
                    y: at.map(|p| p.1),
                },
            ));
        }

        for (slot, row) in fresh {
            if !self.board.contains_key(&(second, slot)) && self.board.len() >= CAP {
                self.board_rows_capped = true;
                return;
            }
            let held = self.board.entry((second, slot)).or_insert(row);
            if held.x.is_none() && row.x.is_some() {
                held.x = row.x;
                held.y = row.y;
            }
        }
    }

    /// The controller's hero pawn, in the map frame — or `None` when this packet carried no pawn or no position.
    ///
    /// The join is `m_hHeroPawn`, falling back to `m_hPawn` because the first can point at the spectator pawn while the
    /// hero is dead. Both are read off the entity's own fields, which is why the pawn's class is in the parse filter.
    ///
    /// An associated function and not a method so the pawn's key cache can be borrowed mutably while the controller's
    /// is borrowed immutably: two fields of one struct, which is what the borrow checker will accept.
    ///
    /// Returns the pawn's **entity index** beside its position, because `k_EUserMsg_HeroKilled` names that index and the
    /// board pass is the only place it is already in hand — resolving it a second time in the event handler would be a
    /// second handle lookup per controller per tick for a number this one has.
    fn pawn_position(
        pawn_keys: &mut Option<Keys>,
        ctx: &boon::Context,
        controller: &boon::Entity,
        handles: [Option<u64>; 2],
    ) -> Option<((f64, f64), i32)> {
        let handle = handles.iter().find_map(|k| controller.get_handle(*k))?;
        let pawn = ctx.entities().get_by_handle(handle)?;
        let serializer = ctx.serializers().get(&pawn.class_name)?;
        if pawn_keys.is_none() {
            *pawn_keys = Some(Keys::resolve(serializer));
        }
        let at = pawn_keys.as_ref().expect("resolved just above").position(pawn)?;
        Some((at, pawn.id().index))
    }

    /// One second of the result: each side's score, and whatever the game rules say about a winner.
    ///
    /// Off the **container** and not this tick's packet list, for the reason [`Sink::board_sample`] gives, and here the
    /// reason is sharp: `m_pGameRules.m_iWinningTeam` moves exactly once in a whole match — measured, -1 for 1 954
    /// seconds and then 2 at 1955 of 1994 — so a reader that looked only at `updated_indices()` would be relying on the
    /// winner's second being a tick it happened to decode. The team entities are the same case with a small score
    /// change every ~21 s.
    ///
    /// Every side is written every second it is carried, so the score on a row is the score at the last second of the
    /// recording — which is the score at the end of the match, because a match that has ended cannot score. The row's
    /// `t` is *not* that second: [`Sink::settle_winner`] restamps it, and says why.
    fn result_sample(&mut self, ctx: &boon::Context, second: i64) {
        for (_, entity) in ctx.entities().iter() {
            let Some(serializer) = ctx.serializers().get(&entity.class_name) else {
                continue;
            };
            match entity.class_name.as_ref() {
                TEAM => {
                    if self.team_keys.is_none() {
                        self.team_keys = Some(TeamKeys::resolve(serializer));
                    }
                    let keys = self.team_keys.as_ref().expect("resolved just above");
                    // The wire's 2 and 3 are the two sides; 0, 1 and 4 are the `Unassigned`, `Spectator` and
                    // `NEUTRAL` team entities, which are entities and not teams (measured: five of them).
                    let side = match entity.get_i64(keys.team) {
                        2 => 0,
                        3 => 1,
                        _ => {
                            self.result_not_sides += 1;
                            continue;
                        }
                    };
                    let score = entity.get_i64(keys.score);
                    let row = self.result.entry(side).or_insert(Outcome {
                        t: second,
                        team: side,
                        score,
                    });
                    if score < row.score {
                        self.result_score_fell += 1;
                    }
                    row.t = second;
                    row.score = score;
                }
                GAME_RULES => {
                    if self.rules_keys.is_none() {
                        self.rules_keys = Some(RulesKeys::resolve(serializer));
                    }
                    let keys = self.rules_keys.as_ref().expect("resolved just above");
                    // -1 is "not over yet"; a 0 or a 1 here would be a different numbering than the one measured, so
                    // anything that is not a side leaves the winner unknown rather than guessing a side.
                    match entity.get_i64(keys.winning) {
                        2 => self.winner = Some(0),
                        3 => self.winner = Some(1),
                        _ => {}
                    }
                    // The field is re-read every second and says the same thing after the flip, so the earliest second
                    // is the one that counts.
                    if self.winner.is_some() {
                        self.note_winner_second(second);
                    }
                }
                _ => {}
            }
        }
    }

    /// The first second either source named the winning side. The two do not agree on the second — measured, the
    /// message at 1 954 s and the rules field at 1 955 s of a 1 955 s match — and the earlier one is the one a playhead
    /// should carry the stamp from.
    fn note_winner_second(&mut self, second: i64) {
        self.winner_second = Some(self.winner_second.map_or(second, |s| s.min(second)));
    }

    /// The winner, from the two sources that carry it, and the count of the case where they disagree.
    ///
    /// `m_pGameRules.m_iWinningTeam` first: it is a field on an entity the container holds, so it is still right at the
    /// last tick even when a replay ends seconds after the game-over message. `k_EUserMessage_GameOver` (346) is the
    /// fallback and the check, and it is the only place the game *says* who won in a message — measured, one message at
    /// 1954 s naming the wire's side 2, one second before the field flips. On match 154432237 both give 0, which is the
    /// document's own `match_info.winning_team`.
    ///
    /// It also stamps the rows. A row's `t` is **when the result became true** and not the last second the side was
    /// read at, because the demo keeps recording after the match: 1 994 s of replay for a 1 955 s match, so the last
    /// read is 39 s past the end of the game the page slides a playhead across. With no winner in the record the rows
    /// keep the last second they were read at, which is the honest "the match ended without one".
    fn settle_winner(&mut self) {
        if let (Some(field), Some(message)) = (self.winner, self.winner_from_message) {
            if field != message {
                self.result_disagreements += 1;
            }
        }
        if self.winner.is_none() {
            self.winner = self.winner_from_message;
        }
        if let (Some(_), Some(second)) = (self.winner, self.winner_second) {
            for row in self.result.values_mut() {
                row.t = second;
            }
        }
    }

    /// The ziplines, from the crate's own change log — **the one second pass in this module**.
    ///
    /// It has to be a second pass: `ZiplineHistory::build` owns the reading. It seeds its geometry from the demo's
    /// signon and then replays the packet stream through its own tracker, and the tracker is private to the crate, so
    /// nothing here can feed it from the tick callback the other families use. What the
    /// pass costs is why it is acceptable: it filters to `CCitadelZipLineNode` and its eleven fields, so it decodes one
    /// class rather than the entity set `parse` needs. Measured on match 154432237: `ziplines_artifact` — the same
    /// build plus a parquet write — runs end to end in 1.45 s, and this whole parse is 5 449 ms with both new families
    /// in it.
    ///
    /// Rows are **changes**, not a series. The crate records `Observed` (first sight, or sight again after leaving
    /// PVS), `OwnerChanged`, `LeftPvs` and `Removed`; the last two carry no owner, so they are dropped here. Measured:
    /// 334 nodes, 3 985 changes — of which 2 888 name a side and 1 097 name neither, which are written as `team = 2`
    /// rather than dropped, because a node going neutral is a thing the page draws.
    fn load_ziplines(&mut self, parser: &Parser) -> Result<()> {
        let history = ZiplineHistory::build(parser).context("reading the ziplines")?;
        self.ziplines_nodes = history.nodes().len() as i64;
        self.ziplines_changes = history.changes().len() as i64;

        // node handle -> (lane, x, y), in the map frame every other family's rows are in. A node with no position is
        // left out of this map and therefore out of the artifact: (0, 0) is the middle of the map, which would read as
        // a real place.
        let mut place: HashMap<u32, (i64, f64, f64)> = HashMap::new();
        for node in history.nodes() {
            let g = &node.geometry;
            let (Some(px), Some(py)) = (g.position[0], g.position[1]) else {
                continue;
            };
            place.insert(
                node.node_handle,
                (
                    g.lane.unwrap_or(-1) as i64,
                    px as f64 + SHIFT[0],
                    py as f64 + SHIFT[1],
                ),
            );
        }

        for change in history.changes() {
            if !matches!(
                change.change,
                ZiplineChangeKind::Observed | ZiplineChangeKind::OwnerChanged
            ) {
                continue;
            }
            let Some(raw) = change.team_num else { continue };
            let Some((lane, x, y)) = place.get(&change.node_handle).copied() else {
                self.ziplines_unplaced += 1;
                continue;
            };
            // The wire's raw 2 / 3 are the sides and everything else (4 = NEUTRAL, a 0 a keyframe has not filled in
            // yet) is unowned. Writing the raw 3 through unmapped is what the lab's first probe did, and it drew
            // Sapphire as a third team.
            let team = match raw {
                2 => 0,
                3 => 1,
                _ => 2,
            };
            if team == 2 {
                self.ziplines_unowned += 1;
            }
            self.ziplines
                .entry((change.tick as i64, i64::from(change.node_handle)))
                .or_insert(Zipline {
                    t: change.tick as i64 / TICK_RATE,
                    node: i64::from(change.node_handle),
                    team,
                    lane,
                    x,
                    y,
                });
        }
        Ok(())
    }

    /// One tick's user messages: the purchases and sales, which no entity carries.
    ///
    /// `k_EUserMsg_ItemPurchaseNotification` (360) is the message behind a build. The one thing this family does not
    /// have is a price, which would have to be joined from `CurrencyChanged`.
    ///
    /// **`userid` is a `CPlayerSlot`, not a seat.** Measured on match 154432237: attributing purchases by `userid + 1`
    /// put thirteen of one player's purchases on the right card and every other player's on the wrong one — a
    /// permutation, because a `CPlayerSlot` is handed out when a player connects. The seat therefore comes from the
    /// `userinfo` string table, which pairs each `userid` with a SteamID, and from the board's SteamID -> seat map.
    fn observe_events(&mut self, ctx: &boon::Context, events: &[boon::GameEvent]) {
        if self.raw.is_some() {
            let tick = ctx.tick() as i64;
            for event in events {
                if let Some(raw) = self.raw.as_mut() {
                    raw.push_event(tick, event.msg_type, &event.name);
                }
            }
        }
        use prost::Message as _;
        /// `k_EUserMsg_ItemPurchaseNotification`: an item bought or sold.
        const ITEM_PURCHASE: u32 = 360;
        /// `k_EUserMsg_AbilitiesChanged`: an ability bought, upgraded or sold. The document counts these in the same
        /// `items[]` list (229 "upgrade" entries and 188 "ability" entries on a measured match), and the page splits
        /// them by the item table's own type, so they belong in this family: one list of things that were bought.
        const ABILITIES_CHANGED: u32 = 309;
        /// `CCitadelUserMsgAbilitiesChanged.Change`: only a purchase and a sale are a line in a build. An upgrade
        /// (`EUpgraded`) and a level (`ELeveledUp`) are the same ability getting stronger, not another thing owned.
        const CHANGE_PURCHASED: i32 = 0;
        /// An upgrade is another line in the document's own `items[]` (measured: four buys of one ability id at
        /// 231, 232, 940 and 1170 s), so it is another line here rather than a silent change to a row already written.
        const CHANGE_UPGRADED: i32 = 1;
        const CHANGE_SOLD: i32 = 2;
        /// A **Source-1 legacy game event**: the packet message type every one of them arrives as, told apart by `name`.
        /// The filter has to carry this id or boon drops the whole legacy path — `player_death` is not a type of its own.
        const LEGACY_GAME_EVENT: u32 = 207;
        /// `k_EUserMsg_HeroKilled`: the same death, in the modern message. Names hero **pawns**, not players.
        const HERO_KILLED: u32 = 319;
        /// `k_EUserMsg_Damage`: one message per damage instance. `damage` is the amount, `citadel_type` the kind of
        /// damage and `ability_id` the source, all of which the family keeps; `hits` is unused because a hit is not a row.
        const DAMAGE: u32 = 300;
        /// `k_EUserMessage_GameOver` (346): the game's own announcement, `winning_team` in the wire's 2|3 numbering.
        /// Measured: exactly one in the match, at 1954 s, naming side 2 — the same side `m_pGameRules.m_iWinningTeam`
        /// flips to a second later.
        const GAME_OVER: u32 = 346;
        /// `player_death` fills `assister1controller` … `assister5controller` with this for "no assister in this slot".
        const NO_ASSISTER: i64 = 65535;

        // Before the events, not after: a death resolves its victim and killer here and now (the row is keyed by them),
        // so the `userinfo` join has to be in hand by the first event rather than by the next tick's. Both tables are
        // in the replay's signon, so the first tick that carries any event also has them.
        if self.userinfo.is_empty() {
            self.read_userinfo(ctx);
        }
        for event in events {
            let second = event.tick as i64 / TICK_RATE;
            match event.msg_type {
                ITEM_PURCHASE => {
                    let Ok(msg) = boon_proto::proto::CCitadelUserMessageItemPurchaseNotification::decode(
                        event.payload.as_slice(),
                    ) else {
                        continue;
                    };
                    let (Some(userid), Some(item)) = (msg.userid, msg.ability_id) else {
                        continue;
                    };
                    if userid < 0 || item == 0 {
                        continue;
                    }
                    self.push_item(second, userid as i64, item as i64, i64::from(msg.sell.unwrap_or(false)),
                        i64::from(msg.quickbuy.unwrap_or(false)));
                }
                ABILITIES_CHANGED => {
                    let Ok(msg) = boon_proto::proto::CCitadelUserMsgAbilitiesChanged::decode(
                        event.payload.as_slice(),
                    ) else {
                        continue;
                    };
                    let (Some(userid), Some(item)) = (msg.purchaser_player_slot, msg.ability_id) else {
                        continue;
                    };
                    let Some(change) = msg.change else { continue };
                    if userid < 0 || item == 0 {
                        continue;
                    }
                    // Every code that is a line in a build: bought, upgraded, levelled, swapped in, sold. `failure`
                    // is the one that is not an event about the build at all.
                    let owned = matches!(change, 0 | 1 | 2 | 3 | 4);
                    if owned {
                        self.push_item(second, userid as i64, item as i64, i64::from(change == CHANGE_SOLD), 0);
                    }
                }
                LEGACY_GAME_EVENT if event.name == "player_death" => {
                    // `player_death` is a key/value event, and the keys are strings: every one of them has to be parsed.
                    // Measured on match 154432237, the keys are `userid`, `userid_pawn`, `entityid`, `attacker`,
                    // `attacker_pawn`, `attackername`, `attackerehandle`, `weapon`, `headshot`, `abort`, `type`,
                    // `victim_x/y/z`, `bounty`, `dropped_gold` and `assister1..5controller`. The three position keys and
                    // both gold keys are `0` on all 85 deaths, so no column is built on them; `abort` is `false` on all
                    // 85, so what an aborted death would mean is unmeasured here and is not filtered.
                    let key = |name: &str| {
                        event
                            .keys
                            .iter()
                            .find(|(k, _)| k == name)
                            .and_then(|(_, v)| v.parse::<i64>().ok())
                    };
                    let (Some(userid), Some(attacker)) = (key("userid"), key("attacker")) else {
                        continue;
                    };
                    self.player_death_events += 1;
                    // `attacker` is a **`CPlayerSlot`**, the same namespace as `userid` — not a seat, not an entity
                    // index. Read as a seat (`attacker + 1`) it put 78 of these 85 killers on the wrong player; through
                    // `userinfo` -> account -> the board's seat map all 85 land on the document's own
                    // `killer_player_slot`.
                    let Some(victim) = self.seat_of_user(userid) else {
                        self.deaths_unplaced += 1;
                        continue;
                    };
                    let killer = self.seat_of_user(attacker).unwrap_or(0);
                    let assist: Vec<i64> = (1..=ASSISTS)
                        .filter_map(|i| key(&format!("assister{i}controller")))
                        .filter(|slot| *slot != NO_ASSISTER)
                        .filter_map(|slot| self.seat_of_user(slot))
                        .collect();
                    let headshot = i64::from(event.keys.iter().any(|(k, v)| k == "headshot" && v == "true"));
                    self.push_death(
                        event.tick as i64,
                        victim,
                        killer,
                        &assist,
                        Some(headshot),
                        DeathSource::PlayerDeath,
                    );
                }
                DAMAGE => {
                    let Ok(msg) = DamageMsg::decode(event.payload.as_slice()) else {
                        continue;
                    };
                    let dmg = f64::from(msg.damage.unwrap_or(0));
                    if dmg <= 0.0 {
                        continue;
                    }
                    let kind = i64::from(msg.citadel_type.unwrap_or(0));
                    let src = i64::from(msg.ability_id.unwrap_or(0));
                    let bucket = event.tick as i64 / TICK_RATE / DAMAGE_S;
                    /* HERO TO HERO ONLY, and that is the difference between a family and a heap of numbers.
                       `k_EUserMsg_Damage` fires 62 048 times in this match and only 14 583 of those are hero-to-hero;
                       the rest is heroes hitting troopers, camps and structures, and creeps hitting heroes. Keeping
                       both ends only when BOTH resolve to a seat is what makes `dealt` and `taken` two views of one
                       stream instead of two different totals — measured without this filter, `dealt` came out at
                       877 918 against the document's 322 912 (+172 %), and dealt did not equal taken at all, which is
                       the tell: one number was counting damage to creeps that no `taken` could ever match. */
                    let dealer = msg.entindex_attacker.and_then(|i| self.pawn_seat.get(&i).copied());
                    let victim = msg.entindex_victim.and_then(|i| self.pawn_seat.get(&i).copied());
                    let (Some(dealer), Some(victim)) = (dealer, victim) else {
                        continue;
                    };
                    let e = self.damage.entry((bucket, dealer, src, kind)).or_insert((0.0, 0.0, 0));
                    e.0 += dmg;
                    e.2 += 1;
                    let e = self.damage.entry((bucket, victim, src, kind)).or_insert((0.0, 0.0, 0));
                    e.1 += dmg;
                }
                HERO_KILLED => {
                    let Ok(msg) = boon_proto::proto::CCitadelUserMsgHeroKilled::decode(
                        event.payload.as_slice(),
                    ) else {
                        continue;
                    };
                    let Some(entity) = msg.entindex_victim else { continue };
                    self.hero_killed_events += 1;
                    // The victim is a **pawn entity index**; `m_hHeroPawn` is what joined it to a seat.
                    let Some(victim) = self.pawn_seat.get(&entity).copied() else {
                        self.deaths_unplaced += 1;
                        continue;
                    };
                    // The killer is `entindex_scorer` and **not** `entindex_attacker`: on 2 of these 85 the attacker
                    // field carries 2851 and 3072, which are not entity indices at all (an inflictor id in an entity
                    // field, with `killer_ability_id` empty on both), while the scorer names the credited player on all
                    // 85. Reading the attacker instead put those 2 kills on nobody.
                    let killer = msg
                        .entindex_scorer
                        .or(msg.entindex_attacker)
                        .and_then(|idx| self.pawn_seat.get(&idx).copied())
                        .unwrap_or(0);
                    let assist: Vec<i64> = msg
                        .entindex_assisters
                        .iter()
                        .filter_map(|idx| self.pawn_seat.get(idx).copied())
                        .take(ASSISTS)
                        .collect();
                    self.push_death(event.tick as i64, victim, killer, &assist, None, DeathSource::HeroKilled);
                }
                GAME_OVER => {
                    let Ok(msg) = boon_proto::proto::CCitadelUserMessageGameOver::decode(
                        event.payload.as_slice(),
                    ) else {
                        continue;
                    };
                    // `just_a_test` is set by a server that fired a game-over to see what happens, so it names a winner
                    // that was never one. Measured `None` (absent) on match 154432237; a replay that carries `true` is
                    // counted rather than trusted.
                    if msg.just_a_test.unwrap_or(false) {
                        self.result_test_messages += 1;
                        continue;
                    }
                    match msg.winning_team {
                        Some(2) => self.winner_from_message = Some(0),
                        Some(3) => self.winner_from_message = Some(1),
                        _ => {}
                    }
                    if self.winner_from_message.is_some() {
                        self.note_winner_second(event.tick as i64 / TICK_RATE);
                    }
                }
                _ => {}
            }
        }
    }

    /// One death, from whichever message reported it. Both write the same row, so a match that emits only one of the two
    /// still gets a death feed — and the columns keep the sources [`Death`]'s table gives them: the legacy event wins the
    /// killer and the `headshot` flag, `HeroKilled` wins the assist list, and each fills what the other left empty.
    fn push_death(
        &mut self,
        tick: i64,
        victim: i64,
        killer: i64,
        assist: &[i64],
        headshot: Option<i64>,
        source: DeathSource,
    ) {
        let row = self.deaths.entry((tick, victim)).or_insert(Death {
            t: tick / TICK_RATE,
            victim,
            killer: 0,
            assist: [0; ASSISTS],
            headshot: None,
        });
        let legacy = source == DeathSource::PlayerDeath;
        // A disagreement is only worth counting where both messages spoke: a first write is not one.
        if row.killer != 0 && killer != 0 && row.killer != killer {
            self.deaths_disagreements += 1;
        }
        let assist_differs = row
            .assist
            .iter()
            .enumerate()
            .any(|(i, slot)| *slot != assist.get(i).copied().unwrap_or(0));
        if row.assist.iter().any(|slot| *slot != 0) && assist_differs {
            self.deaths_disagreements += 1;
        }
        if legacy {
            // Never a step back to "nobody": a legacy event that named no player does not erase one `HeroKilled`
            // credited.
            if killer != 0 {
                row.killer = killer;
            }
            if headshot.is_some() {
                row.headshot = headshot;
            }
        } else {
            if row.killer == 0 {
                row.killer = killer;
            }
            // `HeroKilled`'s list is the one that adds up to the document (see [`Death`]), so it replaces the legacy
            // list and is only skipped where it has nothing to say.
            if assist_differs || row.assist.iter().all(|slot| *slot == 0) {
                row.assist = [0; ASSISTS];
                for (i, slot) in assist.iter().take(ASSISTS).enumerate() {
                    row.assist[i] = *slot;
                }
            }
        }
    }

    /// A `CPlayerSlot` -> the `player_slot` the page draws, through the two tables that know: `userinfo` names the
    /// account behind the slot, and the board names the seat that account sits in. `None` when either table is silent,
    /// which is how an unresolvable slot stays out of the artifact rather than landing on slot 0.
    fn seat_of_user(&self, userid: i64) -> Option<i64> {
        if userid < 0 {
            return None;
        }
        let account = self.userinfo.get(&userid)?.account;
        self.seat_of_account.get(&account).copied()
    }

    /// One purchase or sale, deduplicated: the same thing bought twice in one second is one line, and a repeated
    /// message for the same event is not a second purchase.
    fn push_item(&mut self, second: i64, user: i64, item: i64, sell: i64, quickbuy: i64) {
        self.items.entry((second, user, item, sell)).or_insert(Item {
            t: second,
            user,
            item,
            sell,
            quickbuy,
        });
    }

    /// `userid` -> account id, from the `userinfo` string table: each entry is a `CMsgPlayerInfo` whose `steamid` names
    /// the player that slot's purchases belong to. The account id is the SteamID minus the same base the board uses, so
    /// the two families join on one number rather than on two spellings of the same player.
    fn read_userinfo(&mut self, ctx: &boon::Context) {
        use prost::Message as _;
        let Some(table) = ctx.string_tables().find_table("userinfo") else {
            return;
        };
        for (index, entry) in table.entries().iter().enumerate() {
            let Some(data) = entry.user_data.as_deref() else {
                continue;
            };
            let Ok(info) = boon_proto::proto::CMsgPlayerInfo::decode(data) else {
                continue;
            };
            // `xuid` and `steamid` are the same SteamID under two names on this build; take either.
            let Some(steam) = info.steamid.or(info.xuid) else {
                continue;
            };
            if steam == 0 {
                continue;
            }
            let userid = info.userid.unwrap_or(index as i32) as i64;
            self.userinfo.insert(
                userid,
                Userinfo {
                    account: steam as i64 - STEAM_BASE,
                    // Exactly as carried. `CMsgPlayerInfo.name` is the player's own string: not title-cased, not cut at
                    // the first space, not replaced with a placeholder when it is empty — an empty one is published as
                    // empty and the page draws its own fallback, because a made-up name is worse than none.
                    name: info.name.unwrap_or_default(),
                },
            );
        }
    }

    /// The names the replay carries, resolved to the seat the page draws — the twelve a match has, out of the file
    /// rather than out of the provider.
    ///
    /// **Why this is not a parquet family.** A family is a column store: it carries a schema, a row group and a
    /// decoder path, and the page pays for an artifact, a `DEMO_DRAW` entry and a row ceiling to read it. These are
    /// twelve strings that never repeat, and the index document already carries the frame every row is in
    /// (`cell`/`off`/`radius`) — a name is the same kind of fact: one answer per match, read beside the artifacts and
    /// not out of them. So it goes in the index.
    ///
    /// A name is returned only when the whole join resolves: `userinfo` names the account, the board names the seat
    /// that account sat in. Anything short of that is left out, which is why the count is asserted to be 12 of 12 on a
    /// real replay rather than assumed — a silent 0 would otherwise look like a match with no players.
    pub fn names(&self) -> Vec<PlayerName> {
        let mut out: Vec<PlayerName> = self
            .userinfo
            .values()
            .filter(|u| !u.name.is_empty() && u.account != 0)
            .filter_map(|u| {
                let slot = self.seat_of_account.get(&u.account).copied()?;
                Some(PlayerName {
                    slot,
                    account: u.account,
                    name: u.name.clone(),
                })
            })
            .collect();
        // By seat, so the document reads like the board. `sort_by_key` is stable, and two entries cannot claim one
        // seat unless the file itself says so.
        out.sort_by_key(|n| n.slot);
        out.dedup_by_key(|n| n.slot);
        out
    }

    /// One minion's row for this second, or nothing when it already has one.
    ///
    /// Decimated on purpose. A trooper is re-sent every packet — 64 times a second — and the page draws at most 60
    /// frames; keeping every packet would be 6.17 million rows for a 53-minute match to render a motion nobody can
    /// see. One row per entity per second is 96 000.
    ///
    /// The cap is a guard, not a policy: a pathological replay (a long one with a stuck spawner) must fail as a
    /// truncated family that says so, not as a process that ate the machine.
    fn minion_sample(&mut self, tick: i64, idx: i32, team: i64, at: Option<(f64, f64)>) {
        const CAP: usize = 400_000;
        if self.minions.len() >= CAP {
            self.minion_rows_capped = true;
            return;
        }
        let second = tick / TICK_RATE;
        let row = self
            .minions
            .entry((second, idx as i64))
            .or_insert(Minion { team, ..Minion::default() });
        row.team = team;
        // A packet that carried no position does not erase one that did: the first sighting of the second with a
        // position is the sample.
        if row.x.is_none() {
            if let Some((x, y)) = at {
                row.x = Some(x);
                row.y = Some(y);
            }
        }
    }

    /// Add one observation to the family its class feeds.
    fn record(&mut self, slot: usize, tick: i64, team: i64, at: Option<(f64, f64)>) {
        match slot {
            0 => {
                let b = tick / TICK_RATE / queries::FAMILIES[0].s;
                self.creeps.entry((b, team)).or_default().add(at);
                let span = queries::CELL_COARSE as f64;
                let cx = at.map(|(x, _)| (x / span).round() as i64);
                let cy = at.map(|(_, y)| (y / span).round() as i64);
                self.creep_cells
                    .entry((b, team, cx, cy))
                    .or_default()
                    .add(at);
            }
            1 => {
                let b = tick / TICK_RATE / queries::FAMILIES[1].s;
                self.creeps_boss.entry((b, team)).or_default().add(at);
            }
            2 => {
                let b = tick / TICK_RATE / 60;
                let camp = at.map(|(x, _)| (x / queries::CAMP_CELL as f64).round() as i64);
                self.neutrals.entry((b, camp)).or_default().add(at);
            }
            k => {
                let kind = OBJECTIVE_CLASSES[k - 3].1;
                // The declared width, not a literal: `objectives` moved from 60 s to 10 s so a structure's fall is
                // located to +/-10 s instead of +/-60 s, and the two numbers must not be able to drift apart again.
                let b = tick / TICK_RATE / queries::FAMILIES[3].s;
                self.objectives.entry((b, team, kind)).or_default().add(at);
            }
        }
    }
}

/// A column's physical shape, in the provider's own terms: `floor`, `round` and `avg` are nullable in the
/// SQL, so `b`, `cx`, `cy`, `camp`, `x` and `y` arrive `OPTIONAL` and the counted columns `REQUIRED`.
#[derive(Clone, Copy, PartialEq)]
enum Kind {
    ReqI64,
    OptI64,
    OptF64,
    /// A UTF8 string column. Only the all-fields dump has one (`--raw=all`): the families are the provider's
    /// numeric schema and stay byte-identical to it, so a new column type must not appear in them.
    ReqStr,
    OptStr,
}

struct Column {
    name: &'static str,
    kind: Kind,
    floats: Vec<f64>,
    ints: Vec<i64>,
    strs: Vec<ByteArray>,
    /// Definition levels for an optional column: 1 present, 0 null. Empty for a required one.
    def: Vec<i16>,
}

impl Column {
    fn push_f64(&mut self, value: Option<f64>) {
        match (self.kind, value) {
            (Kind::OptF64, Some(v)) => {
                self.floats.push(v);
                self.def.push(1);
            }
            (Kind::OptF64, None) => self.def.push(0),
            (Kind::ReqI64, _) => unreachable!("float into an integer column"),
            (Kind::OptI64, _) => unreachable!("float into an integer column"),
            (Kind::ReqStr, _) | (Kind::OptStr, _) => unreachable!("float into a string column"),
        }
    }
    fn push_i64(&mut self, value: Option<i64>) {
        match (self.kind, value) {
            (Kind::ReqI64, Some(v)) => self.ints.push(v),
            (Kind::ReqI64, None) => self.ints.push(0),
            (Kind::OptI64, Some(v)) => {
                self.ints.push(v);
                self.def.push(1);
            }
            (Kind::OptI64, None) => self.def.push(0),
            (Kind::OptF64, _) => unreachable!("integer into a float column"),
            (Kind::ReqStr, _) | (Kind::OptStr, _) => unreachable!("integer into a string column"),
        }
    }
    fn push_str(&mut self, value: Option<&str>) {
        match (self.kind, value) {
            // A string a row does not have is a null, not an empty one: an empty `text` would read as a value the
            // field actually held, which is the difference between "no text" and "the empty string".
            (Kind::OptStr, Some(v)) => {
                self.strs.push(ByteArray::from(v.as_bytes().to_vec()));
                self.def.push(1);
            }
            (Kind::OptStr, None) => self.def.push(0),
            (Kind::ReqStr, Some(v)) => self.strs.push(ByteArray::from(v.as_bytes().to_vec())),
            (Kind::ReqStr, None) => self.strs.push(ByteArray::from(String::new().into_bytes())),
            (Kind::ReqI64, _) | (Kind::OptI64, _) | (Kind::OptF64, _) => {
                unreachable!("string into a numeric column")
            }
        }
    }
}

/// One family's columns, in the provider's order.
///
/// `pub` because a family is now built and encoded separately (`fetch_replay`'s extractors take one table
/// each); the columns stay private so an artifact can only be produced by [`parquet_bytes`].
pub struct Table {
    cols: Vec<Column>,
}

impl Table {
    fn new(shape: &[(&'static str, Kind)]) -> Self {
        Self {
            cols: shape
                .iter()
                .map(|(name, kind)| Column {
                    name,
                    kind: *kind,
                    floats: Vec::new(),
                    ints: Vec::new(),
                    strs: Vec::new(),
                    def: Vec::new(),
                })
                .collect(),
        }
    }
    fn f64(&mut self, name: &str, value: Option<f64>) {
        if let Some(c) = self.cols.iter_mut().find(|c| c.name == name) {
            c.push_f64(value);
        }
    }
    fn i64(&mut self, name: &str, value: Option<i64>) {
        if let Some(c) = self.cols.iter_mut().find(|c| c.name == name) {
            c.push_i64(value);
        }
    }
    fn str(&mut self, name: &str, value: Option<&str>) {
        if let Some(c) = self.cols.iter_mut().find(|c| c.name == name) {
            c.push_str(value);
        }
    }
    /// How many rows this table holds. The first column decides it, because every column is pushed once per
    /// row and the first one is always the group key.
    pub fn rows(&self) -> usize {
        match self.cols.first().map(|c| c.kind) {
            Some(Kind::OptF64) => self.cols[0].floats.len(),
            Some(Kind::ReqStr) | Some(Kind::OptStr) => self.cols[0].strs.len(),
            Some(_) => self.cols[0].ints.len(),
            None => 0,
        }
    }
    #[cfg(test)]
    fn names(&self) -> Vec<String> {
        self.cols.iter().map(|c| c.name.to_string()).collect()
    }
}

const CREEP: &[(&str, Kind)] = &[
    ("b", Kind::OptF64),
    ("team", Kind::ReqI64),
    ("n", Kind::ReqI64),
    ("x", Kind::OptF64),
    ("y", Kind::OptF64),
];
const NEUTRAL: &[(&str, Kind)] = &[
    ("b", Kind::OptF64),
    ("camp", Kind::OptI64),
    ("n", Kind::ReqI64),
    ("x", Kind::OptF64),
    ("y", Kind::OptF64),
];
const OBJECTIVE: &[(&str, Kind)] = &[
    ("b", Kind::OptF64),
    ("team", Kind::ReqI64),
    ("kind", Kind::ReqI64),
    ("n", Kind::ReqI64),
    ("x", Kind::OptF64),
    ("y", Kind::OptF64),
];
/// The minion family: individual troopers, one row per entity per second.
///
/// This is the one family the provider has no equivalent for. Its `creeps` query is `count(*)` with `avg(x)`,
/// `avg(y)` grouped by side, so a wave arrives as one centroid per lane per 30 s — a heatmap, and the owner's
/// complaint about it is exactly right. The replay has the minions themselves: every `CNPC_Trooper` is an entity
/// with its own position, sent every packet. Measured on match 153628800: 6 166 574 observations over 3 156 s,
/// about 30 minions alive per tick — so at 1 Hz this family is ~96 000 rows, under a megabyte.
///
/// `idx` is the entity index, which is what makes a minion the same minion in the next second; the page can hold
/// a dot for its life and drop it when the entity stops appearing.
/// `CCitadelUserMessage_Damage`, hand-written for the seven fields this family reads.
///
/// `boon-proto` does not generate `citadel_usermessages.proto` — its `proto.rs` holds 1 173 messages and this is not one
/// of them — so the decode is local rather than borrowed. Field numbers are Valve's, read out of the crate's own
/// `.proto` at `proto/citadel_usermessages.proto`: `damage = 1`, `type = 3`, `citadel_type = 4`, `entindex_victim = 6`,
/// `entindex_attacker = 8`, `ability_id = 14`, `hits = 19`. A field added by Valve later is skipped by prost rather than
/// breaking the parse, which is why only the ones that are read are declared.
#[derive(Clone, PartialEq, ::prost::Message)]
struct DamageMsg {
    #[prost(int32, optional, tag = "1")]
    damage: Option<i32>,
    #[prost(int32, optional, tag = "3")]
    kind: Option<i32>,
    #[prost(int32, optional, tag = "4")]
    citadel_type: Option<i32>,
    #[prost(int32, optional, tag = "6")]
    entindex_victim: Option<i32>,
    #[prost(int32, optional, tag = "8")]
    entindex_attacker: Option<i32>,
    #[prost(uint32, optional, tag = "14")]
    ability_id: Option<u32>,
    #[prost(int32, optional, tag = "19")]
    hits: Option<i32>,
}

/// The damage family: a 5 s bucket per (player, source, kind) with both directions of the exchange.
const HERO_DAMAGE: &[(&str, Kind)] = &[
    ("t", Kind::ReqI64),
    ("slot", Kind::ReqI64),
    ("src", Kind::ReqI64),
    ("kind", Kind::ReqI64),
    ("dealt", Kind::OptF64),
    ("taken", Kind::OptF64),
    ("n", Kind::ReqI64),
];
const DAMAGE_S: i64 = 5;
const MINION: &[(&str, Kind)] = &[
    ("t", Kind::ReqI64),
    ("idx", Kind::ReqI64),
    ("team", Kind::ReqI64),
    ("x", Kind::OptF64),
    ("y", Kind::OptF64),
];

/// THE FULL-DATA DUMP (`--raw`): every entity observation the pass sees, in chunks.
///
/// One row per tracked entity per packet that carries it — `tick`, `class`, `idx`, `x`, `y`. On match 154432237 that is
/// 3 965 539 rows, which is why they are written in [`RAW_CHUNK`]-row files as the pass runs rather than held in one
/// table beside a parse whose peak is already 345 MiB: a `Vec` of four million rows is not something to put next to it.
///
/// WHAT THIS IS NOT, because the name invites the wrong answer: it is not every property on every entity. This is every
/// *observation the parse makes* of the classes the families read — positions included — plus the event streams the pass
/// already decodes. Every property on every entity is [`RAW_FIELDS`], which `--raw=all` adds from a second, unfiltered
/// pass; `--raw` alone stays this table because it is the one that fits in a few megabytes.
const RAW_OBS: &[(&str, Kind)] = &[
    ("tick", Kind::ReqI64),
    ("class", Kind::ReqI64),
    ("idx", Kind::ReqI64),
    ("x", Kind::OptF64),
    ("y", Kind::OptF64),
];
/// Rows per chunk file. 250 000 x 5 columns is a few megabytes of parquet, small enough to write during the pass.
const RAW_CHUNK: usize = 250_000;
/// The event stream: one row per event, `(tick, type)`. The payloads are deliberately not here — a purchase and a death
/// have no shared field — and the census in `event_types.json` is what says which types exist and how many.
const RAW_EVENTS: &[(&str, Kind)] = &[("tick", Kind::ReqI64), ("type", Kind::ReqI64)];

/// THE ALL-FIELDS DUMP (`--raw=all`): every field of every entity, one row per field per change.
///
/// No per-class schema is invented here, and that is the point. `Entity::fields` is the container's decoded state — a
/// `HashMap<u64, FieldValue>` keyed by a packed field path — and `Serializer::field_name_for_key` turns that key back
/// into the dotted name the game's own schema uses (`CBodyComponent.m_skeletonInstance.m_vecOrigin`). So the field names
/// in this table are Valve's, not a guess, and a class nobody has looked at yet reads the same as one the families use.
///
/// **One row per change, not per tick.** An entity holds roughly 120 fields and most of them did not move in a given
/// packet, so writing the whole state every tick would be a hundred times the rows for no reader's benefit: the state at
/// any tick is the last row per `(idx, field)` at or before it. Three consequences a reader has to know:
///
/// * an entity seen for the first time writes every field it carries (the first sighting has nothing to compare
///   against), whatever tick that happens to be;
/// * a slot reused by a new entity — `serial` changed — starts again from everything, rather than deltaing against the
///   previous occupant of that index;
/// * a field that returns to a value it held before writes a row for it again; this is a log of changes, not a fold.
///
/// `comp` is the component index inside a vector and `0` for a scalar; `num` is the value as a double; `text` carries
/// what is not a number — a string, or a 64-bit integer beyond 2^53, which a double would silently round. `ty` names the
/// `FieldValue` variant (`bool` is `num` 1/0) so nothing has to be inferred from a column's shape.
const RAW_FIELDS: &[(&str, Kind)] = &[
    ("tick", Kind::ReqI64),
    ("idx", Kind::ReqI64),
    ("serial", Kind::ReqI64),
    ("class", Kind::ReqStr),
    ("field", Kind::ReqStr),
    ("ty", Kind::ReqStr),
    ("comp", Kind::ReqI64),
    ("num", Kind::OptF64),
    ("text", Kind::OptStr),
];

/// Which dump `--raw` asked for.
#[derive(Clone, Copy, PartialEq)]
pub enum RawMode {
    /// `--raw`: every observation of the classes the families read, plus the event streams.
    Observations,
    /// `--raw=all`: the same, plus [`RAW_FIELDS`] — every field of every entity of every class.
    AllFields,
}

pub struct RawDump {
    dir: PathBuf,
    mode: RawMode,
    table: Table,
    /// Every event the pass was subscribed to, as `(tick, type)`. The type id is the only part of an event that is the
    /// same shape for all of them — a purchase payload and a death payload have no field in common — so the dump keeps
    /// the id here and the census of `type -> count` beside it, in `event_types.json`.
    events: Table,
    /// The all-fields stream. Empty for [`RawMode::Observations`], which never fills it.
    fields: Table,
    /// The last value written per entity slot, so a packet that re-sends what the last one did writes nothing: `slot ->
    /// (serial, key -> value)`. The serial is the entity's generation, and a change in it empties the map because the new
    /// occupant is not the old one.
    prev: HashMap<i32, (u32, HashMap<u64, FieldValue>)>,
    /// `(class id, packed key)` → the dotted name, resolved once per class field. Naming a key walks the serializer tree
    /// and builds a `String`, which is not a thing to do per row when every tick of a match gets the same answer.
    names: HashMap<(i32, u64), Option<Arc<str>>>,
    /// `class` → the field names seen on it, for `field_names.json`: the schema of the whole match, without a reader
    /// having to decode a row to find out what a class carries.
    field_census: BTreeMap<Arc<str>, std::collections::BTreeSet<Arc<str>>>,
    /// `"<name> (#<type>)" -> how many times it fired`, for the discovery half of the dump: a stranger can read this and
    /// know what the file has before decoding a single row.
    census: BTreeMap<String, u64>,
    ev_rows: usize,
    rows: usize,
    chunks: usize,
    bytes: u64,
    field_rows: usize,
    field_chunks: usize,
    field_bytes: u64,
    /// Field values this build could not name or could not place in a column. Counted rather than dropped in silence.
    unnamed: u64,
    /// A write that failed mid-pass is reported at the end rather than aborting the parse: the families are the product
    /// and the dump is an extra, so a full disk must not cost the match.
    err: Option<String>,
}

impl RawDump {
    pub fn new(dir: PathBuf, mode: RawMode) -> Result<Self> {
        std::fs::create_dir_all(&dir).with_context(|| format!("creating {}", dir.display()))?;
        Ok(Self {
            dir,
            mode,
            table: Table::new(RAW_OBS),
            events: Table::new(RAW_EVENTS),
            fields: Table::new(RAW_FIELDS),
            prev: HashMap::new(),
            names: HashMap::new(),
            field_census: BTreeMap::new(),
            census: BTreeMap::new(),
            ev_rows: 0,
            rows: 0,
            chunks: 0,
            bytes: 0,
            field_rows: 0,
            field_chunks: 0,
            field_bytes: 0,
            unnamed: 0,
            err: None,
        })
    }
    /// Whether the caller has to run the second, unfiltered pass: only `--raw=all` needs every class decoded.
    pub const fn wants_fields(&self) -> bool {
        matches!(self.mode, RawMode::AllFields)
    }
    fn push(&mut self, tick: i64, class: usize, idx: i32, at: Option<(f64, f64)>) {
        self.table.i64("tick", Some(tick));
        self.table.i64("class", Some(class as i64));
        self.table.i64("idx", Some(idx as i64));
        self.table.f64("x", at.map(|p| p.0));
        self.table.f64("y", at.map(|p| p.1));
        self.rows += 1;
        if self.rows % RAW_CHUNK == 0 {
            if let Err(e) = self.flush() {
                self.err = Some(format!("{e:#}"));
            }
        }
    }
    fn push_event(&mut self, tick: i64, msg_type: u32, name: &str) {
        self.events.i64("tick", Some(tick));
        self.events.i64("type", Some(msg_type as i64));
        *self.census.entry(format!("{name} (#{msg_type})")).or_insert(0) += 1;
        self.ev_rows += 1;
    }

    /// One tick of the **unfiltered** pass: every entity the packet touched, every field it carries.
    ///
    /// This is a second pass over the file, not the same one the families are built from, because a pass is told which
    /// classes to decode and the families' list is seven names. A dump that claimed "everything" and then showed only
    /// those seven would be the exact trap this flag exists to avoid.
    pub fn observe_all(&mut self, ctx: &boon::Context) {
        let tick = ctx.tick() as i64;
        let serializers = ctx.serializers();
        let updated: Vec<i32> = ctx.entities().updated_indices().to_vec();
        for idx in updated {
            let Some(entity) = ctx.entities().get(idx) else {
                continue;
            };
            self.push_fields(tick, entity, serializers);
        }
    }

    fn push_fields(
        &mut self,
        tick: i64,
        entity: &boon::Entity,
        serializers: &boon::SerializerContainer,
    ) {
        let idx = entity.index;
        // Taken out of the map for the duration of the walk so the rest of `self` (the table, the name cache) can be
        // touched at the same time, then put back: one hash probe per entity per tick, which is nothing beside the
        // walk itself.
        let mut seen = match self.prev.remove(&idx) {
            Some((serial, map)) if serial == entity.serial => map,
            _ => HashMap::new(),
        };
        let class: Arc<str> = Arc::clone(&entity.class_name);
        for (key, value) in &entity.fields {
            if let Some(old) = seen.get(key) {
                if same_field_value(old, value) {
                    continue;
                }
            }
            let Some(name) = self.field_name(entity.class_id, &class, *key, serializers) else {
                // A key whose path does not resolve in this build's serializers. Dropping it is the only honest
                // option, and it is counted so a dump that is missing rows says how many rather than leaving a reader
                // to notice the hole.
                self.unnamed += 1;
                continue;
            };
            self.field_census
                .entry(Arc::clone(&class))
                .or_default()
                .insert(Arc::clone(&name));
            self.push_value(tick, idx, entity.serial, &class, &name, value);
            seen.insert(*key, value.clone());
        }
        self.prev.insert(idx, (entity.serial, seen));
    }

    fn field_name(
        &mut self,
        class_id: i32,
        class: &str,
        key: u64,
        serializers: &boon::SerializerContainer,
    ) -> Option<Arc<str>> {
        if let Some(hit) = self.names.get(&(class_id, key)) {
            return hit.clone();
        }
        // `None` is cached too: a key that does not resolve will not resolve on the next tick either, and retrying it
        // once per packet per entity is how a two-second parse becomes a two-minute one.
        let name: Option<Arc<str>> = serializers
            .get(class)
            .and_then(|s| s.field_name_for_key(key))
            .map(Arc::from);
        self.names.insert((class_id, key), name.clone());
        name
    }

    fn push_value(
        &mut self,
        tick: i64,
        idx: i32,
        serial: u32,
        class: &str,
        name: &str,
        value: &FieldValue,
    ) {
        use boon::FieldValue as V;
        match value {
            V::Bool(v) => self.field_row(
                tick,
                idx,
                serial,
                class,
                name,
                "bool",
                0,
                Some(if *v { 1.0 } else { 0.0 }),
                None,
            ),
            V::I32(v) => {
                self.field_row(tick, idx, serial, class, name, "i32", 0, Some(*v as f64), None)
            }
            V::I64(v) => self.exact_int_row(tick, idx, serial, class, name, "i64", *v as i128),
            V::U32(v) => {
                self.field_row(tick, idx, serial, class, name, "u32", 0, Some(*v as f64), None)
            }
            V::U64(v) => self.exact_int_row(tick, idx, serial, class, name, "u64", *v as i128),
            V::F32(v) => {
                self.field_row(tick, idx, serial, class, name, "f32", 0, Some(*v as f64), None)
            }
            V::String(bytes) => self.field_row(
                tick,
                idx,
                serial,
                class,
                name,
                "string",
                0,
                None,
                Some(&String::from_utf8_lossy(bytes)),
            ),
            V::Vector2(v) => self.vector_rows(tick, idx, serial, class, name, "vec2", v),
            V::Vector3(v) => self.vector_rows(tick, idx, serial, class, name, "vec3", v),
            V::Vector4(v) => self.vector_rows(tick, idx, serial, class, name, "vec4", v),
            V::QAngle(v) => self.vector_rows(tick, idx, serial, class, name, "qangle", v),
            V::FloatVector(v) => self.vector_rows(tick, idx, serial, class, name, "fvec", v),
            // `FieldValue` is `#[non_exhaustive]`: a variant a later crate version adds is counted, not guessed at.
            _ => self.unnamed += 1,
        }
    }

    /// A 64-bit integer: as a double while that is exact, as text when it is not. `2^53 + 1` written through an `f64`
    /// comes back as `2^53`, and a lost Steam ID reads as a real one that belongs to somebody else.
    fn exact_int_row(
        &mut self,
        tick: i64,
        idx: i32,
        serial: u32,
        class: &str,
        name: &str,
        ty: &str,
        value: i128,
    ) {
        if value.abs() <= (1i128 << 53) {
            self.field_row(tick, idx, serial, class, name, ty, 0, Some(value as f64), None);
        } else {
            let exact = value.to_string();
            self.field_row(tick, idx, serial, class, name, ty, 0, None, Some(&exact));
        }
    }

    fn vector_rows(
        &mut self,
        tick: i64,
        idx: i32,
        serial: u32,
        class: &str,
        name: &str,
        ty: &str,
        parts: &[f32],
    ) {
        for (i, part) in parts.iter().enumerate() {
            self.field_row(
                tick,
                idx,
                serial,
                class,
                name,
                ty,
                i as i64,
                Some(*part as f64),
                None,
            );
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn field_row(
        &mut self,
        tick: i64,
        idx: i32,
        serial: u32,
        class: &str,
        name: &str,
        ty: &str,
        comp: i64,
        num: Option<f64>,
        text: Option<&str>,
    ) {
        self.fields.i64("tick", Some(tick));
        self.fields.i64("idx", Some(idx as i64));
        self.fields.i64("serial", Some(serial as i64));
        self.fields.str("class", Some(class));
        self.fields.str("field", Some(name));
        self.fields.str("ty", Some(ty));
        self.fields.i64("comp", Some(comp));
        self.fields.f64("num", num);
        self.fields.str("text", text);
        self.field_rows += 1;
        if self.field_rows % RAW_CHUNK == 0 {
            if let Err(e) = self.flush_fields() {
                self.err = Some(format!("{e:#}"));
            }
        }
    }

    /// Chunks of the all-fields stream, SNAPPY: this is the one table whose size is a problem rather than a contract,
    /// and a hundred million narrow rows of repeated strings is exactly what a codec is for.
    fn flush_fields(&mut self) -> Result<()> {
        if self.fields.rows() == 0 {
            return Ok(());
        }
        let bytes = parquet_bytes_with(&self.fields, Compression::SNAPPY)?;
        let path = self
            .dir
            .join(format!("fields-{:04}.parquet", self.field_chunks));
        std::fs::write(&path, &bytes).with_context(|| format!("writing {}", path.display()))?;
        self.field_bytes += bytes.len() as u64;
        self.field_chunks += 1;
        self.fields = Table::new(RAW_FIELDS);
        Ok(())
    }
    fn flush(&mut self) -> Result<()> {
        if self.table.rows() == 0 {
            return Ok(());
        }
        let bytes = parquet_bytes(&self.table)?;
        let path = self.dir.join(format!("observations-{:04}.parquet", self.chunks));
        std::fs::write(&path, &bytes).with_context(|| format!("writing {}", path.display()))?;
        self.bytes += bytes.len() as u64;
        self.chunks += 1;
        self.table = Table::new(RAW_OBS);
        Ok(())
    }
    pub fn finish(&mut self) -> Result<()> {
        self.flush()?;
        self.flush_fields()?;
        if self.events.rows() > 0 {
            let bytes = parquet_bytes(&self.events)?;
            let path = self.dir.join("events.parquet");
            std::fs::write(&path, &bytes).with_context(|| format!("writing {}", path.display()))?;
            self.bytes += bytes.len() as u64;
            self.events = Table::new(RAW_EVENTS);
        }
        /* THE DISCOVERY HALF. A stranger with these files should not have to know a demo's message ids to see what a
           match contains, so the census is written beside the dump: every event name, its type id and how many times it
           fired, most frequent first. Built with serde rather than formatted by hand — the first version produced
           almost-JSON with stray quotes, which is exactly the kind of thing a reader would have to guess at. */
        if !self.census.is_empty() {
            let mut pairs: Vec<(&String, &u64)> = self.census.iter().collect();
            pairs.sort_by(|a, b| b.1.cmp(a.1).then(a.0.cmp(b.0)));
            let mut types = serde_json::Map::new();
            for (k, v) in pairs {
                types.insert(k.clone(), serde_json::json!(v));
            }
            let doc = serde_json::json!({
                "note": "every event the pass was subscribed to, by name and type id; the tick-ordered stream is in events.parquet",
                "events": self.ev_rows,
                "types": types,
            });
            let path = self.dir.join("event_types.json");
            std::fs::write(&path, serde_json::to_string_pretty(&doc)?)
                .with_context(|| format!("writing {}", path.display()))?;
        }
        /* THE FIELD SCHEMA, WITHOUT A ROW OF IT DECODED. The all-fields stream is long and the classes in it are the
           ones the game has, not the ones this tool reads, so the names are published beside it: `class -> [field…]`,
           sorted. A reader can see that `CCitadelPlayerPawn` carries `m_iHealth` in this match before opening a byte
           of parquet, which is the difference between exploring the dump and guessing at it. */
        if !self.field_census.is_empty() {
            let mut classes = serde_json::Map::new();
            for (class, fields) in &self.field_census {
                classes.insert(
                    class.to_string(),
                    serde_json::json!(fields.iter().map(|f| f.to_string()).collect::<Vec<_>>()),
                );
            }
            let doc = serde_json::json!({
                "note": "every field name seen on every class, sorted; the values are in fields-*.parquet",
                "rows": self.field_rows,
                "unnamed": self.unnamed,
                "classes": classes,
            });
            let path = self.dir.join("field_names.json");
            std::fs::write(&path, serde_json::to_string_pretty(&doc)?)
                .with_context(|| format!("writing {}", path.display()))?;
        }
        match self.err.take() {
            Some(e) => Err(anyhow::anyhow!(e)),
            None => Ok(()),
        }
    }
    pub fn rows(&self) -> usize {
        self.rows
    }
    pub fn chunks(&self) -> usize {
        self.chunks
    }
    pub fn bytes(&self) -> u64 {
        self.bytes
    }
    pub fn field_rows(&self) -> usize {
        self.field_rows
    }
    pub fn field_chunks(&self) -> usize {
        self.field_chunks
    }
    pub fn field_bytes(&self) -> u64 {
        self.field_bytes
    }
    pub fn unnamed(&self) -> u64 {
        self.unnamed
    }
    pub fn field_classes(&self) -> usize {
        self.field_census.len()
    }
}

/// Is this the same value the last row for this field carried?
///
/// Not `==`: a float compares NaN-unequal to itself, so a field that holds NaN — and an uninitialised velocity in a
/// demo does — would write a row on every packet of the match. The comparisons that involve floats are by bits, which is
/// what "the packet re-sent the same number" means. The crate has this as a private `FieldValue::same_bits`, so this is
/// the same rule spelled out where the dump lives.
fn same_field_value(a: &FieldValue, b: &FieldValue) -> bool {
    use boon::FieldValue as V;
    let bits = |a: &[f32], b: &[f32]| {
        a.len() == b.len() && a.iter().zip(b).all(|(x, y)| x.to_bits() == y.to_bits())
    };
    match (a, b) {
        (V::F32(x), V::F32(y)) => x.to_bits() == y.to_bits(),
        (V::Vector2(x), V::Vector2(y)) => bits(x, y),
        (V::Vector3(x), V::Vector3(y)) | (V::QAngle(x), V::QAngle(y)) => bits(x, y),
        (V::Vector4(x), V::Vector4(y)) => bits(x, y),
        (V::FloatVector(x), V::FloatVector(y)) => bits(x, y),
        _ => a == b,
    }
}

const CELL: &[(&str, Kind)] = &[
    ("b", Kind::OptF64),
    ("team", Kind::ReqI64),
    ("cx", Kind::OptI64),
    ("cy", Kind::OptI64),
    ("n", Kind::ReqI64),
    ("x", Kind::OptF64),
    ("y", Kind::OptF64),
];

/// The fog of war, as the game itself reported it: one row per (second, observing team, enemy hero) with the icon's
/// position and whether it was actually visible. Sampled every 2 s — a match holds ~248 entries a second, which is a
/// megabyte and a half of rows nobody can read — and only where a position exists.
const FOW: &[(&str, Kind)] = &[
    ("t", Kind::ReqI64),
    ("team", Kind::ReqI64),
    ("hero", Kind::ReqI64),
    // written OPTIONAL because the writer has no required-double column; every row here carries one
    ("x", Kind::OptF64),
    ("y", Kind::OptF64),
    ("vis", Kind::ReqI64),
];

/// The build: one row per purchase, sale included, from `k_EUserMsg_ItemPurchaseNotification`.
///
/// `slot` is the document's `player_slot` (the message's `userid` + 1), `account` the player it belongs to, and `t` the
/// second it happened. `sell` and `quickbuy` are the message's own two flags, kept as 0/1 because the writer's columns
/// are numbers. There is no price column and no upgrade tree: the message does not carry either, and a family that
/// guessed them would be a family nobody could check.
const ITEM: &[(&str, Kind)] = &[
    ("t", Kind::ReqI64),
    ("slot", Kind::ReqI64),
    ("account", Kind::ReqI64),
    ("item", Kind::ReqI64),
    ("sell", Kind::ReqI64),
    ("quickbuy", Kind::ReqI64),
];

/// The deaths: one row per hero death, from the two messages that report one.
///
/// `victim` and `killer` are `player_slot`s — the same numbers the document's `players[].player_slot` and
/// `death_details[].killer_player_slot` carry, verified 85 of 85 on match 154432237 — and `a1`..`a5` are the assisters
/// in the same numbering, 0 where the game named none. `assists` counts the non-zero assisters, so a reader does not
/// have to test five columns to render "assisted by A and B". `headshot` is optional because only one of the two
/// messages says it (see [`Death`]).
///
/// **What is not here, and why.** Neither message carries the document's `death_pos`/`killer_pos`: the legacy event
/// *has* `victim_x`/`victim_y`/`victim_z` keys and they are `0` on all 85, and the board family already has every
/// player's position at 1 Hz. `bounty` and `dropped_gold` are `0` on all 85. `weapon` and `victimname` are empty
/// strings. `attackername` is a real player name but this writer has no string column (three kinds: `INT64`,
/// optional `INT64`, `DOUBLE`) and names are a separate family's problem. `killfeed_gold`, `killer_ability_id` and
/// `first_blood` are `HeroKilled`'s fields alone — the legacy event has no equivalent — and nothing in the document can
/// check them, so they are left for whoever adds a column a document can verify. `time_to_kill_s` and
/// `death_duration_s` are in neither message.
const DEATH: &[(&str, Kind)] = &[
    ("t", Kind::ReqI64),
    ("victim", Kind::ReqI64),
    ("killer", Kind::ReqI64),
    ("a1", Kind::ReqI64),
    ("a2", Kind::ReqI64),
    ("a3", Kind::ReqI64),
    ("a4", Kind::ReqI64),
    ("a5", Kind::ReqI64),
    ("assists", Kind::ReqI64),
    ("headshot", Kind::OptI64),
];

/// The board family: one player's scoreboard line per second, read off `CCitadelPlayerController`.
///
/// `t` is a **second**, not a bucket, and `slot` is `m_unLobbyPlayerSlot` — the same number the game's own post-game
/// screen publishes as `player_slot`, verified player by player against a document captured from it on match
/// 154432237. `team` is already in the document's frame (0|1), so a reader does not repeat the 2|3 → 0|1 mapping that
/// has been got wrong here once already. `x`/`y` are in the map frame every other family uses, and are optional
/// because a player whose hero pawn has not been positioned yet has no place — not a place at the origin.
const BOARD: &[(&str, Kind)] = &[
    ("t", Kind::ReqI64),
    ("slot", Kind::ReqI64),
    ("account", Kind::ReqI64),
    ("team", Kind::ReqI64),
    ("hero", Kind::ReqI64),
    ("lane", Kind::ReqI64),
    ("level", Kind::ReqI64),
    ("hp", Kind::ReqI64),
    ("hp_max", Kind::ReqI64),
    ("regen", Kind::OptF64),
    ("respawn", Kind::OptF64),
    ("alive", Kind::ReqI64),
    ("gold", Kind::ReqI64),
    ("net", Kind::ReqI64),
    ("ap", Kind::ReqI64),
    ("kills", Kind::ReqI64),
    ("deaths", Kind::ReqI64),
    ("assists", Kind::ReqI64),
    ("streak", Kind::ReqI64),
    ("last_hits", Kind::ReqI64),
    ("denies", Kind::ReqI64),
    ("npc_kills", Kind::ReqI64),
    ("hero_dmg", Kind::ReqI64),
    ("obj_dmg", Kind::ReqI64),
    ("hero_heal", Kind::ReqI64),
    ("self_heal", Kind::ReqI64),
    ("x", Kind::OptF64),
    ("y", Kind::OptF64),
];

/// The result: **one row per side, and the winner is the row whose `win` is 1.**
///
/// Why two rows and not one. A single `winner, score0, score1` row would say the same thing, but every column here would
/// then mean "side A's number" in a table whose neighbours all publish a `team` a reader joins on (`board`, `fow`, the
/// aggregate families). Two rows keep one meaning per column, keep every row joinable on `team`, and make "no winner in
/// the record" a state of the *data* — both `win` columns 0 — rather than of the schema.
///
/// Measured on match 154432237 against the game's own document: `winning_team` 0, and the replay's
/// `m_pGameRules.m_iWinningTeam` is the wire's 2 (Amber) from 1955 s of 1994, which is that 0 after the 2|3 → 0|1
/// mapping every family here applies. The scores at the final second are Amber 51, Sapphire 34 — and the document
/// carries **no** number to check them against: `match_info.team_score` is `[]` on every normal match on this machine
/// and non-empty only for street brawl (mode 4), where it is rounds won, `[3, 2]`. So `score` is the replay's own
/// `m_iScore` and this build has nothing to verify it against; what it can say is that on this match it never fell
/// (0 of 85 changes) and that its final values put the winner ahead.
const RESULT: &[(&str, Kind)] = &[
    ("t", Kind::ReqI64),
    ("team", Kind::ReqI64),
    ("score", Kind::ReqI64),
    ("win", Kind::ReqI64),
];

/// The ziplines: one row per ownership change per node — when it changed, which node, who owns it, its lane, and where
/// it is.
///
/// A change log and not a series, so the page holds the latest row per `node` up to the playhead. `team` is in the
/// page's frame (0 Amber, 1 Sapphire, 2 unowned) — the wire says 2 / 3 / 4 and writing the 3 through unmapped is a trap
/// this project has already fallen into once; `node` is the full entity handle so a recycled index cannot join two
/// nodes; `x`/`y` are in the same map frame as every other artifact (`shift` in the index). The doubles are OPTIONAL
/// because the writer's three kinds have no required double, not because a row is ever missing one: a node with no
/// position is not written at all.
const ZIPLINE: &[(&str, Kind)] = &[
    ("t", Kind::ReqI64),
    ("node", Kind::ReqI64),
    ("team", Kind::ReqI64),
    ("lane", Kind::ReqI64),
    ("x", Kind::OptF64),
    ("y", Kind::OptF64),
];

impl Sink {
    /// One family's table, built alone.
    ///
    /// This is the per-family seam `fetch_replay`'s extractors sit on: building all six to encode one costs the
    /// rows of the other five every time, and `minions` alone is ~100 000 rows. `None` for an id this pass does
    /// not accumulate — the honest answer for a family that does not exist rather than an empty one.
    pub fn table(&self, id: &str) -> Option<Table> {
        Some(match id {
            "creeps" => self.creeps_table(),
            "creepsBoss" => self.creeps_boss_table(),
            "neutrals" => self.neutrals_table(),
            "objectives" => self.objectives_table(),
            "creepCells" => self.creep_cells_table(),
            "minions" => self.minions_table(),
            "board" => self.board_table(),
            "items" => self.items_table(),
            "fow" => self.fow_table(),
            "deaths" => self.deaths_table(),
            "result" => self.result_table(),
            "ziplines" => self.ziplines_table(),
            "heroDamage" => self.damage_table(),
            _ => return None,
        })
    }

    fn creeps_table(&self) -> Table {
        let mut t = Table::new(CREEP);
        for ((b, team), acc) in &self.creeps {
            let c = acc.centre();
            t.f64("b", Some(*b as f64));
            t.i64("team", Some(*team));
            t.i64("n", Some(acc.n));
            t.f64("x", c.map(|v| v.0));
            t.f64("y", c.map(|v| v.1));
        }
        t
    }

    fn creeps_boss_table(&self) -> Table {
        let mut t = Table::new(CREEP);
        for ((b, team), acc) in &self.creeps_boss {
            let c = acc.centre();
            t.f64("b", Some(*b as f64));
            t.i64("team", Some(*team));
            t.i64("n", Some(acc.n));
            t.f64("x", c.map(|v| v.0));
            t.f64("y", c.map(|v| v.1));
        }
        t
    }

    fn neutrals_table(&self) -> Table {
        let mut t = Table::new(NEUTRAL);
        for ((b, camp), acc) in &self.neutrals {
            let c = acc.centre();
            t.f64("b", Some(*b as f64));
            t.i64("camp", *camp);
            t.i64("n", Some(acc.n));
            t.f64("x", c.map(|v| v.0));
            t.f64("y", c.map(|v| v.1));
        }
        t
    }

    fn objectives_table(&self) -> Table {
        let mut t = Table::new(OBJECTIVE);
        for ((b, team, kind), acc) in &self.objectives {
            let c = acc.centre();
            t.f64("b", Some(*b as f64));
            t.i64("team", Some(*team));
            t.i64("kind", Some(*kind));
            t.i64("n", Some(acc.n));
            t.f64("x", c.map(|v| v.0));
            t.f64("y", c.map(|v| v.1));
        }
        t
    }

    fn creep_cells_table(&self) -> Table {
        let mut t = Table::new(CELL);
        for ((b, team, cx, cy), acc) in &self.creep_cells {
            let c = acc.centre();
            t.f64("b", Some(*b as f64));
            t.i64("team", Some(*team));
            t.i64("cx", *cx);
            t.i64("cy", *cy);
            t.i64("n", Some(acc.n));
            t.f64("x", c.map(|v| v.0));
            t.f64("y", c.map(|v| v.1));
        }
        t
    }

    fn minions_table(&self) -> Table {
        let mut t = Table::new(MINION);
        for ((second, idx), row) in &self.minions {
            t.i64("t", Some(*second));
            t.i64("idx", Some(*idx));
            t.i64("team", Some(row.team));
            t.f64("x", row.x);
            t.f64("y", row.y);
        }
        t
    }

    fn board_table(&self) -> Table {
        let mut t = Table::new(BOARD);
        for ((second, slot), row) in &self.board {
            t.i64("t", Some(*second));
            t.i64("slot", Some(*slot));
            t.i64("account", Some(row.account));
            t.i64("team", Some(row.team));
            t.i64("hero", Some(row.hero));
            t.i64("lane", Some(row.lane));
            t.i64("level", Some(row.level));
            t.i64("hp", Some(row.hp));
            t.i64("hp_max", Some(row.hp_max));
            t.f64("regen", Some(row.regen));
            t.f64("respawn", Some(row.respawn));
            t.i64("alive", Some(row.alive));
            t.i64("gold", Some(row.gold));
            t.i64("net", Some(row.net));
            t.i64("ap", Some(row.ap));
            t.i64("kills", Some(row.kills));
            t.i64("deaths", Some(row.deaths));
            t.i64("assists", Some(row.assists));
            t.i64("streak", Some(row.streak));
            t.i64("last_hits", Some(row.last_hits));
            t.i64("denies", Some(row.denies));
            t.i64("npc_kills", Some(row.npc_kills));
            t.i64("hero_dmg", Some(row.hero_dmg));
            t.i64("obj_dmg", Some(row.obj_dmg));
            t.i64("hero_heal", Some(row.hero_heal));
            t.i64("self_heal", Some(row.self_heal));
            t.f64("x", row.x);
            t.f64("y", row.y);
        }
        t
    }

    fn fow_table(&self) -> Table {
        let mut t = Table::new(FOW);
        for ((second, _, _), row) in &self.fow {
            t.i64("t", Some(*second));
            t.i64("team", Some(row.team));
            t.i64("hero", Some(row.hero));
            t.f64("x", Some(row.x));
            t.f64("y", Some(row.y));
            t.i64("vis", Some(row.vis));
        }
        t
    }

    /// The build. The seat and the account are **resolved here**, not in the message: a purchase names a `userid`, the
    /// `userinfo` table turns that into a SteamID, and the board's own seat -> SteamID map turns the SteamID into the
    /// `player_slot` the page draws. A purchase whose user names nobody in either table keeps seat 0 and account 0 —
    /// visible as unidentified, never invented as a thirteenth player.
    ///
    /// The seat -> SteamID map is `Sink::seat_of_account`, which `board_sample` fills as it reads the controllers. It
    /// used to be derived here by walking every board row; one map, filled by the pass that knows, is the same join
    /// without a 23 928-row scan and without a second place for the pairing to disagree with itself.
    fn items_table(&self) -> Table {
        let mut t = Table::new(ITEM);
        for row in self.items.values() {
            let account = self.userinfo.get(&row.user).map(|u| u.account).unwrap_or(0);
            let slot = self.seat_of_account.get(&account).copied().unwrap_or(0);
            t.i64("t", Some(row.t));
            t.i64("slot", Some(slot));
            t.i64("account", Some(account));
            t.i64("item", Some(row.item));
            t.i64("sell", Some(row.sell));
            t.i64("quickbuy", Some(row.quickbuy));
        }
        t
    }

    /// The deaths, one row per death: what the two messages said, with no board column joined in.
    fn deaths_table(&self) -> Table {
        let mut t = Table::new(DEATH);
        for row in self.deaths.values() {
            t.i64("t", Some(row.t));
            t.i64("victim", Some(row.victim));
            t.i64("killer", Some(row.killer));
            for (i, name) in ASSIST_COLUMNS.iter().enumerate() {
                t.i64(name, Some(row.assist[i]));
            }
            t.i64(
                "assists",
                Some(row.assist.iter().filter(|slot| **slot != 0).count() as i64),
            );
            t.i64("headshot", row.headshot);
        }
        t
    }

    /// The result, one row per side: the score at the last second the side was carried, and whether it won. `win` is
    /// the join between the two halves of the family and it is made here and nowhere else — a row with no winner in the
    /// record carries 0 on both sides, which a page reads as "no result" and never as "the other side won".
    fn result_table(&self) -> Table {
        let mut t = Table::new(RESULT);
        for row in self.result.values() {
            t.i64("t", Some(row.t));
            t.i64("team", Some(row.team));
            t.i64("score", Some(row.score));
            t.i64("win", Some(i64::from(self.winner == Some(row.team))));
        }
        t
    }

    /// The ziplines, one row per ownership change per node: `t` in seconds, the full node handle, the owner in the
    /// page's frame, the primary lane, and the node's position in the map frame every other family is in.
    fn ziplines_table(&self) -> Table {
        let mut t = Table::new(ZIPLINE);
        for row in self.ziplines.values() {
            t.i64("t", Some(row.t));
            t.i64("node", Some(row.node));
            t.i64("team", Some(row.team));
            t.i64("lane", Some(row.lane));
            t.f64("x", Some(row.x));
            t.f64("y", Some(row.y));
        }
        t
    }

    /// The five families as tables, plus `minions`, in `queries::FAMILIES` order: the index pairs artifacts by
    /// position, so the order is part of the contract. Composed from the single-family builders above, so a
    /// family's columns are written in exactly one place.
    fn damage_table(&self) -> Table {
        let mut t = Table::new(HERO_DAMAGE);
        for ((b, slot, src, kind), (dealt, taken, n)) in &self.damage {
            t.i64("t", Some(b * DAMAGE_S));
            t.i64("slot", Some(*slot));
            t.i64("src", Some(*src));
            t.i64("kind", Some(*kind));
            t.f64("dealt", Some(*dealt));
            t.f64("taken", Some(*taken));
            t.i64("n", Some(*n));
        }
        t
    }
    fn tables(&self) -> Vec<(&'static str, Table)> {
        vec![
            ("creeps", self.creeps_table()),
            ("creepsBoss", self.creeps_boss_table()),
            ("neutrals", self.neutrals_table()),
            ("objectives", self.objectives_table()),
            ("creepCells", self.creep_cells_table()),
            // Appended rather than inserted: the five above are the provider's families in its order, and an
            // artifact's number is derived from its position here. A local-only family goes after them.
            ("minions", self.minions_table()),
            ("board", self.board_table()),
            ("items", self.items_table()),
            ("fow", self.fow_table()),
            ("deaths", self.deaths_table()),
            ("result", self.result_table()),
            ("ziplines", self.ziplines_table()),
            ("heroDamage", self.damage_table()),
        ]
    }
}

/// Encode one table as a parquet file with the provider's schema: `DOUBLE`/`INT64` physical types, the
/// nullable columns `OPTIONAL` with definition levels, one row group, uncompressed — which is what the
/// provider's writer produced (`parquet-rs version 60.2.0`, `UNCOMPRESSED`, `ARROW:schema` in the file
/// metadata). Only the `ARROW:schema` key is not reproduced: it is arrow-rs's own schema echo, it carries
/// nothing a reader needs, and reproducing it would mean depending on arrow for a key nothing reads.
///
/// Public because a caller that wants one family (`fetch_replay`'s extractors) should not have to go through
/// [`families`] and get five it did not ask for.
pub fn parquet_bytes(table: &Table) -> Result<Vec<u8>> {
    parquet_bytes_with(table, Compression::UNCOMPRESSED)
}

/// [`parquet_bytes`] with an explicit compression codec.
///
/// The families are always written UNCOMPRESSED, because their bytes are pinned to the provider's own artifacts and a
/// codec change would break that comparison for no reader's benefit. The all-fields dump is the one table whose size is
/// a problem rather than a contract — a hundred million narrow rows of mostly-repeated strings and small numbers — so it
/// is written SNAPPY, and the file's own metadata says so.
pub fn parquet_bytes_with(table: &Table, compression: Compression) -> Result<Vec<u8>> {
    let mut message = String::from("message demo {\n");
    for c in &table.cols {
        // `BINARY name (UTF8)`, not bare `BINARY`: the annotation is what makes a reader hand back a string instead of
        // bytes, and a dump nobody can read without a cast is a dump half the audience gives up on. The annotation goes
        // AFTER the name — the message parser reads `type name (annotation);` and rejects `type (annotation) name;`.
        let line = match c.kind {
            Kind::OptF64 => format!("OPTIONAL DOUBLE {}", c.name),
            Kind::OptI64 => format!("OPTIONAL INT64 {}", c.name),
            Kind::ReqI64 => format!("REQUIRED INT64 {}", c.name),
            Kind::ReqStr => format!("REQUIRED BINARY {} (UTF8)", c.name),
            Kind::OptStr => format!("OPTIONAL BINARY {} (UTF8)", c.name),
        };
        message.push_str(&format!("  {line};\n"));
    }
    message.push('}');

    let schema = Arc::new(parse_message_type(&message).context("parsing the parquet schema")?);
    let props = Arc::new(
        WriterProperties::builder()
            .set_compression(compression)
            .build(),
    );
    let mut out: Vec<u8> = Vec::new();
    {
        let mut writer = SerializedFileWriter::new(&mut out, schema, props)?;
        // One row group even when it holds no rows: an empty family is a parquet file with a schema and an
        // empty group, which is what the provider's own empty artifacts are, not a file without one.
        {
            let mut group = writer.next_row_group()?;
            let mut i = 0usize;
            while let Some(mut col) = group.next_column()? {
                let c = &table.cols[i];
                match c.kind {
                    Kind::OptF64 => {
                        col.typed::<DoubleType>()
                            .write_batch(&c.floats, Some(&c.def), None)?;
                    }
                    Kind::OptI64 => {
                        col.typed::<Int64Type>()
                            .write_batch(&c.ints, Some(&c.def), None)?;
                    }
                    Kind::ReqI64 => {
                        col.typed::<Int64Type>().write_batch(&c.ints, None, None)?;
                    }
                    Kind::OptStr => {
                        col.typed::<ByteArrayType>()
                            .write_batch(&c.strs, Some(&c.def), None)?;
                    }
                    Kind::ReqStr => {
                        col.typed::<ByteArrayType>()
                            .write_batch(&c.strs, None, None)?;
                    }
                }
                col.close()?;
                i += 1;
            }
            group.close()?;
        }
        writer.close()?;
    }
    Ok(out)
}

/// The `s`/`est` of a family that has no SQL behind it, so an index this module writes names a real bucket width for
/// the families only a replay can produce. `minions` measured 68 085 rows on match 154432237 and the board 23 928 on
/// that match and 25 236 on the next, which is why the ceilings are what they are.
pub fn local_s_est(id: &str) -> Option<(i64, i64)> {
    match id {
        "minions" => Some((1, 100_000)),
        "board" => Some((1, 25_000)),
        // One row per purchase: 191 in match 154432237, and a twelve-player match cannot plausibly exceed a few thousand.
        "items" => Some((1, 4_000)),
        // One row per (second, observing team, enemy hero) that carried a position: 2 994 possible at 1 s (12 pairs x
        // 1 994 s is the structural maximum; most samples carry fewer). The ceiling is the page's own cap for this
        // family (`DEMO_MAX_ROWS`, raised to 20 000 for it), so the index and the reader agree on the same guard.
        "fow" => Some((1, 20_000)),
        // One row per hero death, and a death is an event at a second: 85 in match 154432237, one every 23 s. 400 is a
        // ceiling for a very long match, not an expectation.
        "deaths" => Some((1, 400)),
        // `s` is 0 because this family has **no time axis**: two rows are two sides, not two seconds, and a reader that
        // bucketed them would be reading a series that does not exist. The page's index reader is the guard — it adopts
        // a family's `s` only `if (Number(f.s) > 0)` (`js/page.js:2345`) — so 0 says "no cadence" where 1 would lie.
        // `est` is 2 because two sides is the row count by construction, not a ceiling.
        "result" => Some((0, 2)),
        // Changes, not a series: 3 985 measured on match 154432237 (334 nodes, 3 651 ownership flips), keyed by the
        // second each one happened at. 8 000 is a ceiling for a match whose lanes changed hands twice as often.
        "ziplines" => Some((1, 8_000)),
        "heroDamage" => Some((DAMAGE_S, 12_000)),
        _ => None,
    }
}

/// Read the replay once and return the five artifacts, in `queries::FAMILIES` order, each a parquet file
/// with the provider's schema. The caller gets bytes and decides where they live.
pub fn families(demo_path: &Path) -> Result<Vec<(String, Vec<u8>)>> {
    Ok(families_and_names(demo_path)?.0)
}

/// [`families`] plus the names the replay carries, from **one** pass. A caller that writes the index wants both, and a
/// second pass over a 310 MB replay to read twelve strings is not a trade worth making.
pub fn families_and_names(demo_path: &Path) -> Result<(Vec<(String, Vec<u8>)>, Vec<PlayerName>)> {
    let sink = parse(demo_path)?;
    let mut out = Vec::new();
    for (id, table) in sink.tables() {
        out.push((id.to_string(), parquet_bytes(&table)?));
    }
    Ok((out, sink.names()))
}

/// One pass over the replay. Separated from `families` so a caller that wants row counts and timings (the
/// binary, the acceptance test) pays for the parse once.
///
/// Public for the same reason: `fetch_replay` parses once and then asks each registered extractor for its
/// family, which is the whole point of the per-family seam below it.
pub fn parse(demo_path: &Path) -> Result<Sink> {
    parse_with(demo_path, None)
}

/// [`parse`], with the optional full-data dump. The `Option`'s pair is where the dump writes its chunks and which dump
/// was asked for; they go out during the pass, so the extra data costs disk and not resident memory.
pub fn parse_with(demo_path: &Path, raw: Option<(PathBuf, RawMode)>) -> Result<Sink> {
    let parser = Parser::from_file(demo_path)
        .with_context(|| format!("opening {}", demo_path.display()))?;
    parser.verify().context("checking the demo's magic bytes")?;

    // The aggregate classes, plus the ones the local families read: the controller carries the scoreboard and its hero
    // pawn the position, the team entity carries the minimap feed and the score, and the game-rules entity the winner.
    // A class left out of this set decodes to nothing at all, which arrives as an empty family rather than as an error —
    // so every family that reads an entity names it here.
    let segments: Vec<&'static str> = classes();
    let filter: HashSet<&str> = segments
        .into_iter()
        .chain([CONTROLLER, HERO_PAWN, TEAM, GAME_RULES])
        .collect();

    let mut sink = Sink::default();
    if let Some((dir, mode)) = raw.clone() {
        sink.raw = Some(RawDump::new(dir, mode)?);
    }
    // One pass, entities and the event streams the families here need: a purchase, an ability change and a death are
    // user messages, not entity fields, so a pass that only decodes entities cannot see a build or a kill feed at all.
    //
    // * `360` `k_EUserMsg_ItemPurchaseNotification` and `309` `k_EUserMsg_AbilitiesChanged`: the two messages a build is
    //   made of.
    // * `207` the **packet** message type of a Source-1 legacy game event. Every legacy event arrives as 207 — boon
    //   gates its whole legacy path on this id — and `player_death` is then told apart by name. Without 207 in this set
    //   the legacy stream is invisible and `deaths` would be missing its `headshot` column and half its rows.
    // * `319` `k_EUserMsg_HeroKilled`: the same 85 deaths as the legacy event on match 154432237, and the message whose
    //   assist list is the one that adds up to the document's.
    // * `346` `k_EUserMessage_GameOver`: the winner, in the message the game announces it with. One in a match, so the
    //   cost of the filter entry is one decode.
    let mut event_ids: Vec<u32> = vec![360, 309, 207, 319, 346];
    /* `--raw` widens the subscription with `k_EUserMsg_Damage` (300), which no family reads: the dump is for a reader
       who wants to see the damage stream before anyone has decided what to do with it. Every id here is a type the pass
       was told about; an id left out decodes to nothing at all, which is why this list is explicit rather than "all". */
    /* `300` is `k_EUserMsg_Damage`. It is subscribed ALWAYS, not only under `--raw`: the `heroDamage` family is built from
       it, and an id left out of this set decodes to nothing at all — which arrives as an empty family rather than as an
       error, the same trap that made `fow` look like a missing feature for a day. */
    event_ids.push(300);
    let events: HashSet<u32> = event_ids.into_iter().collect();
    parser
        .run_to_end_with_event_types_filtered(&filter, &events, |ctx, messages| {
            sink.observe(ctx);
            sink.observe_events(ctx, messages);
        })
        .context("streaming the demo's ticks")?;

    // After the pass, because both need the whole match: the winner is only known at the end of it (the field flips in
    // the last second, the message arrives in the second before), and the ziplines are a change log the crate builds in
    // a pass of its own — see `Sink::load_ziplines` for why that one is unavoidable.
    sink.settle_winner();
    sink.load_ziplines(&parser)?;
    /* THE SECOND PASS, for `--raw=all` only. `run_to_end_with_event_types_filtered` is given the seven classes the
       families read; every field of every entity needs every class, and `run_to_end` is the crate's unfiltered pass. It
       costs a second read of the file (5.2 s on the 309 MiB match), which is the price of "everything" meaning
       everything rather than the same seven names with more columns. */
    if let Some(raw) = sink.raw.as_mut() {
        if raw.wants_fields() {
            parser
                .run_to_end(|ctx| raw.observe_all(ctx))
                .context("streaming the demo's ticks for the all-fields dump")?;
        }
    }
    if let Some(raw) = sink.raw.as_mut() {
        raw.finish()?;
    }
    Ok(sink)
}

/// The provider's match id is not in the demo file, so it comes from the name the fetcher gave it:
/// `1422450/<match>_<salt>.dem.bz2` keeps the match id as the leading digits.
pub fn match_id(demo_path: &Path) -> u64 {
    let stem = demo_path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or_default();
    let digits: String = stem.chars().take_while(|c| c.is_ascii_digit()).collect();
    digits.parse().unwrap_or(0)
}

/// What one family cost, for the binary's table and the report.
pub struct Written {
    pub id: &'static str,
    pub s: i64,
    pub est: i64,
    pub rows: usize,
    pub bytes: usize,
    pub ms: u128,
}

/// Parse `demo_path` and write `<dir>/{n}.parquet` — the artifacts only. The index is `demo_index`'s
/// document and the caller's to place: `cache.rs` owns `index.json`, so there is one writer of that file and
/// the local parse is not a second layout. A caller outside the cache (the binary, a test) writes
/// `demo_index(mid, &written)` beside them as `demo.json`.
pub fn write_out(demo_path: &Path, mid: u64, dir: &Path) -> Result<(Vec<Written>, Sink)> {
    write_out_raw(demo_path, mid, dir, None)
}

/// [`write_out`], with the optional full-data dump written under the pair's directory (the caller passes `<dir>/raw`,
/// with the mode the flag asked for). The families are byte-identical either way; the dump is what the flag adds.
pub fn write_out_raw(
    demo_path: &Path,
    mid: u64,
    dir: &Path,
    raw: Option<(PathBuf, RawMode)>,
) -> Result<(Vec<Written>, Sink)> {
    let started = Instant::now();
    let sink = parse_with(demo_path, raw)?;
    let parsed_ms = started.elapsed().as_millis();

    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let mut written = Vec::new();
    for (idx, (id, table)) in sink.tables().into_iter().enumerate() {
        let at = Instant::now();
        let bytes = parquet_bytes(&table)?;
        let rows = table.rows();
        let path = dir.join(format!("{idx}.parquet"));
        std::fs::write(&path, &bytes).with_context(|| format!("writing {}", path.display()))?;
        let (s, est) = queries::FAMILIES
            .iter()
            .find(|f| f.id == id)
            .map(|f| (f.s, f.est))
            // A local-only family has no query to be looked up in, so it states its own bucket and ceiling. Read from
            // here rather than from `fetch_replay`'s registry, which is built on this module and not the other way
            // round; the two are pinned together by `every_registered_family_has_an_accumulator_and_an_artifact_number`.
            .or_else(|| local_s_est(id))
            .unwrap_or((0, 0));
        written.push(Written {
            id,
            s,
            est,
            rows,
            bytes: bytes.len(),
            ms: at.elapsed().as_millis(),
        });
    }
    let _ = mid;
    eprintln!("[localdemo] parsed in {parsed_ms} ms");
    Ok((written, sink))
}

/// The index document: the shape `pipeline.rs`'s job writes, minus the job. `artifact` keeps the
/// `/match/<id>/demo/<n>.parquet` form so the page resolves a local index and a fetched one the same way.
///
/// `names` is the replay's own `userinfo` table — see [`Sink::names`] for why twelve strings travel here rather than
/// in a family. It is emitted only when there is something to say, so a provider-job index (which has no parse behind
/// it and therefore no names) keeps the document it always had, and a reader decides by presence and not by a flag.
pub fn demo_index(mid: u64, written: &[Written], names: &[PlayerName]) -> Value {
    let families: Vec<Value> = written
        .iter()
        .enumerate()
        .map(|(idx, w)| {
            json!({
                "id": w.id,
                "s": w.s,
                "est": w.est,
                "artifact": format!("/match/{mid}/demo/{idx}.parquet"),
                "bytes": w.bytes,
            })
        })
        .collect();
    let mut doc = json!({
        "v": 2,
        "q": queries::STAMP,
        "mid": mid,
        "cell": queries::CELL,
        "off": queries::ORIGIN,
        "radius": queries::RADIUS,
        /* THE FRAME THE ROWS ARE IN, published rather than assumed. A row's `x`/`y` is `world + frame()`, so a reader
           that draws these rows must subtract it; the page used to carry the pair as a constant of its own, which is a
           second opinion that can drift from this one. `off` above is the ORIGIN the SQL adds and is NOT this number
           (they differ by WORLD_HALF) — publishing only `off` is what made a reader treat an artifact coordinate as a
           world coordinate and draw every layer 1 520 units off. */
        "shift": frame(),
        "families": families,
    });
    if !names.is_empty() {
        if let Some(map) = doc.as_object_mut() {
            map.insert("players".into(), json!(names));
        }
    }
    doc
}

/// The frame every `x`/`y` in these artifacts is in, so a caller can check a row against the map.
pub fn frame() -> [f64; 2] {
    SHIFT
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `world + SHIFT` has to be the SQL's `cell * 512 + vec + ORIGIN`, or every row is off by a cell block.
    #[test]
    fn frame_shift_is_origin_plus_world_half() {
        // `-33843.394 + 32768` is this, to the last bit: the constant is a measurement, not a literal.
        assert!((SHIFT[0] + 1075.394).abs() < 1e-9, "{:?}", SHIFT);
        assert!((SHIFT[1] - 1075.188).abs() < 1e-9, "{:?}", SHIFT);
        for cell in [-2000i64, 0, 64, 1900] {
            let offset = 0.0f64;
            let world = (cell * 512) as f64 + offset - WORLD_HALF;
            let ours = world + SHIFT[0];
            let sql = (cell * 512) as f64 + offset + queries::ORIGIN[0];
            assert!((ours - sql).abs() < 1e-9, "{ours} vs {sql}");
        }
    }

    #[test]
    fn slot_maps_the_classes_queries_rs_names() {
        assert_eq!(slot(TROOPER), Some(0));
        assert_eq!(slot(TROOPER_BOSS), Some(1));
        assert_eq!(slot(TROOPER_NEUTRAL), Some(2));
        assert_eq!(slot("CNPC_Boss_Tier2"), Some(3));
        assert_eq!(slot("CNPC_MidBoss"), Some(6));
        assert_eq!(slot("CCitadelPlayerPawn"), None);
        assert_eq!(classes().len(), 7);
    }

    /// The crate deals in ticks; the SQL's bucket is `floor(tick / 64 / s)`, which for a replay's ticks is
    /// integer division. Tick 81 323 is the last tick of the 1 270 s street-brawl replay measured here.
    #[test]
    fn the_bucket_is_floor_tick_over_64_over_s() {
        for (tick, want) in [(0, 0), (1_919, 0), (1_920, 1), (81_323, 42)] {
            assert_eq!(tick / TICK_RATE / 30, want, "tick {tick}");
        }
        assert_eq!(81_323 / TICK_RATE / 60, 21);
    }

    #[test]
    fn match_id_comes_from_the_name_the_fetcher_wrote() {
        assert_eq!(match_id(Path::new("/tmp/x/144979883.dem")), 144979883);
        assert_eq!(
            match_id(Path::new("/tmp/x/153386736_1177521991.dem.bz2")),
            153386736
        );
        assert_eq!(match_id(Path::new("/tmp/x/match.dem")), 0);
    }

    /// A group with no positioned observation keeps its count and gets no centroid, which is what `avg` over
    /// a column of nulls does.
    #[test]
    fn a_group_without_a_position_keeps_its_count() {
        let mut acc = Acc::default();
        acc.add(None);
        acc.add(None);
        assert_eq!(acc.n, 2);
        assert_eq!(acc.centre(), None);
        acc.add(Some((1.0, 3.0)));
        assert_eq!(acc.n, 3);
        assert_eq!(acc.centre(), Some((1.0, 3.0)));
    }

    /// The columns of every family are the SQL's `SELECT` aliases, in order — the contract the page's
    /// decoder is written against. Extracted from `queries.rs` itself so a drift in either place fails here.
    ///
    /// The local-only families are the exceptions and are pinned by hand: the provider cannot produce them, so there
    /// is no SQL for them to agree with. This test used to red on `minions`, which is how the gap came to light; the
    /// table below is what keeps a second one from arriving unpinned.
    #[test]
    fn the_columns_are_the_sql_aliases() {
        /// The families `queries.rs` has no query for, each with the columns the page decodes it by.
        const LOCAL_ONLY: &[(&str, &[&str])] = &[
            ("minions", &["t", "idx", "team", "x", "y"]),
            ("items", &["t", "slot", "account", "item", "sell", "quickbuy"]),
            ("fow", &["t", "team", "hero", "x", "y", "vis"]),
            (
                "board",
                &[
                    "t", "slot", "account", "team", "hero", "lane", "level", "hp", "hp_max", "regen",
                    "respawn", "alive", "gold", "net", "ap", "kills", "deaths", "assists", "streak",
                    "last_hits", "denies", "npc_kills", "hero_dmg", "obj_dmg", "hero_heal",
                    "self_heal", "x", "y",
                ],
            ),
            (
                "deaths",
                // `headshot` is the one OPTIONAL column here: only `player_death` carries the flag, so a replay
                // without that stream has to be able to say "not known" rather than "no".
                &["t", "victim", "killer", "a1", "a2", "a3", "a4", "a5", "assists", "headshot"],
            ),
            // One row per side, `win` 1 on the side that won. `t` is the last second the side was read at, which is why
            // the family still carries one even though it has no time axis (`s` is 0).
            ("result", &["t", "team", "score", "win"]),
            // One row per ownership change: the second, the full node handle, the owner in the page's frame, the lane,
            // and the node's position in the map frame.
            ("ziplines", &["t", "node", "team", "lane", "x", "y"]),
            // The damage stream as a 5 s bucket: who, through what, of what kind, and both directions of the exchange —
            // `dealt` to others and `taken` from them, which is why `dealt + taken` on one row is not a quantity.
            (
                "heroDamage",
                &["t", "slot", "src", "kind", "dealt", "taken", "n"],
            ),
        ];
        let mut sink = Sink::default();
        // One group each, so `tables()` yields every family even with no replay behind it. The local-only families
        // need no group to be yielded.
        sink.creeps.insert((0, 0), Acc::default());
        sink.creeps_boss.insert((0, 0), Acc::default());
        sink.neutrals.insert((0, Some(0)), Acc::default());
        sink.objectives.insert((0, 0, 0), Acc::default());
        sink.creep_cells.insert((0, 0, Some(0), Some(0)), Acc::default());
        for (id, table) in sink.tables() {
            let Some(family) = queries::FAMILIES.iter().find(|f| f.id == id) else {
                let pinned = LOCAL_ONLY
                    .iter()
                    .find(|(local, _)| *local == id)
                    .unwrap_or_else(|| {
                        panic!("`{id}` is outside queries.rs and not pinned here, so a typo'd id would pass")
                    });
                assert_eq!(
                    table.names(),
                    pinned.1,
                    "{}' columns are the page's contract with this family",
                    pinned.0
                );
                continue;
            };
            let sql = queries::query_sql(family);
            let mut want: Vec<String> = Vec::new();
            // The first chunk precedes the first alias (`SELECT floor(... AS ...)`); every later chunk
            // starts with one.
            for part in sql.split(" AS ").skip(1) {
                let alias: String = part
                    .chars()
                    .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
                    .collect();
                // `CAST(... AS BIGINT)` is the one alias-shaped token that is not a column.
                if alias.is_empty() || alias == "BIGINT" || want.contains(&alias) {
                    continue;
                }
                want.push(alias);
            }
            assert_eq!(table.names(), want, "family {id}");
        }
    }

    #[test]
    fn an_empty_table_is_an_empty_artifact_not_a_failure() {
        let t = Table::new(NEUTRAL);
        let bytes = parquet_bytes(&t).expect("encode");
        assert!(bytes.starts_with(b"PAR1"));
        assert_eq!(&bytes[bytes.len() - 4..], b"PAR1");
    }

    /// The all-fields dump is the only table with strings in it, and three things about a string column are easy to get
    /// wrong in a hand-written schema: the `(UTF8)` annotation (it goes after the name, and without it a reader hands
    /// back bytes), the nulls (an absent value must not become an empty string), and a value column that is a string in
    /// one row and a number in the next. This round-trips all three through the real writer and reads them back.
    #[test]
    fn a_string_column_round_trips_with_its_nulls() {
        use parquet::basic::ConvertedType;
        use parquet::file::reader::{FileReader, SerializedFileReader};
        use parquet::record::Field;

        let mut t = Table::new(RAW_FIELDS);
        fn row(t: &mut Table, tick: i64, field: &str, ty: &str, num: Option<f64>, text: Option<&str>) {
            t.i64("tick", Some(tick));
            t.i64("idx", Some(7));
            t.i64("serial", Some(1));
            t.str("class", Some("CCitadelPlayerPawn"));
            t.str("field", Some(field));
            t.str("ty", Some(ty));
            t.i64("comp", Some(0));
            t.f64("num", num);
            t.str("text", text);
        }
        row(&mut t, 64, "m_PlayerDataGlobal.m_iHealth", "i32", Some(1400.0), None);
        row(&mut t, 128, "m_iszHeroName", "string", None, Some("Lash"));
        assert_eq!(t.rows(), 2);

        let bytes = parquet_bytes_with(&t, Compression::SNAPPY).expect("encode");
        // Read back through a file: `SerializedFileReader` wants a `ChunkReader`, which a `File` is without another
        // dependency for the test.
        let path = std::env::temp_dir().join(format!("raw-fields-{}.parquet", std::process::id()));
        std::fs::write(&path, &bytes).expect("write");
        let reader = SerializedFileReader::new(std::fs::File::open(&path).expect("open")).expect("read");
        let _ = std::fs::remove_file(&path);

        let descr = reader.metadata().file_metadata().schema_descr();
        assert_eq!(
            descr.column(4).converted_type(),
            ConvertedType::UTF8,
            "`class` must be annotated UTF8, or a reader hands back bytes"
        );
        let rows: Vec<Vec<Field>> = reader
            .get_row_iter(None)
            .expect("row iterator")
            .map(|r| r.expect("row").get_column_iter().map(|(_, f)| f.clone()).collect())
            .collect();
        assert_eq!(rows.len(), 2);
        // Column order is `RAW_FIELDS`: `num` is 7 and `text` is 8.
        assert!(
            matches!(rows[0][7], Field::Double(v) if v == 1400.0),
            "the number did not survive: {:?}",
            rows[0][7]
        );
        assert!(matches!(rows[0][8], Field::Null), "a numeric row has no text");
        assert!(matches!(rows[1][7], Field::Null), "a string row has no number");
        assert!(
            matches!(&rows[1][8], Field::Str(s) if s == "Lash"),
            "the string did not survive: {:?}",
            rows[1][8]
        );
        assert!(
            matches!(&rows[0][4], Field::Str(s) if s == "m_PlayerDataGlobal.m_iHealth"),
            "the field name did not survive: {:?}",
            rows[0][4]
        );
    }
}
