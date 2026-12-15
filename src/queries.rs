//! The eight demo queries, ported from the page that measured them.
//!
//! The originals live in `mods/replay-map/tools/postgame_map_page/index.html` (`DEMO_FAMILIES`,
//! `querySql`), and the measurements behind them are in
//! `mods/replay-map/docs/features/postgame_map_feed.md`. They are reproduced here rather than
//! re-derived: the helper must submit the *same* plan, or an artifact it caches is one the page's
//! decoder was never checked against.
//!
//! `tests/sql_pins.rs` compares every string this file builds against
//! `tests/fixtures/demo_queries.json`, which is generated from the page itself, so a drift between
//! the two is a failing test rather than a subtly different bucket width.

pub const STAMP: &str = "dm3"; // bump with the query set, the frame, or the payload shape
pub const CELL: i64 = 512; // measured: 512 * m_cellX + m_vecX is a map coordinate
pub const CELL_COARSE: i64 = 2048; // 21504 / 2048 = 10.5 cells across the map, so a lane is a run of cells
pub const CAMP_CELL: i64 = 256; // 21504 / 256 = 84 squares across the map, finer than the gap between camps
pub const ORIGIN: [f64; 2] = [-33843.394, -31692.812]; // measured: grid -> /v1/assets/map frame
pub const RADIUS: i64 = 10752;

pub struct Part {
    pub kind: i64,
    pub table: &'static str,
}

pub struct Kinds {
    pub column: &'static str,
    pub map: &'static [(i64, i64)],
}

pub struct Family {
    pub id: &'static str,
    pub s: i64,
    pub est: i64,
    pub table: Option<&'static str>,
    pub parts: &'static [Part],
    pub groups: &'static [&'static str],
    pub coords: bool,
    pub event: Option<&'static str>,
    pub kinds: Option<Kinds>,
    /// Set on the family that groups by a coarse cell of this width as well as by side. The cell widths
    /// live here rather than in the SQL text so the number has one home per family, as `s` and `est` do.
    pub cell: Option<i64>,
}

const NONE: &[Part] = &[];

pub static FAMILIES: &[Family] = &[
    Family {
        id: "creeps",
        s: 30,
        est: 43,
        table: Some("CNPC_Trooper"),
        parts: NONE,
        groups: &["team"],
        coords: true,
        event: None,
        kinds: None,
        cell: None,
    },
    Family {
        id: "creepsBoss",
        s: 30,
        est: 22,
        table: Some("CNPC_TrooperBoss"),
        parts: NONE,
        groups: &["team"],
        coords: true,
        event: None,
        kinds: None,
        cell: None,
    },
    Family {
        id: "neutrals",
        s: 60,
        est: 0,
        table: Some("CNPC_TrooperNeutral"),
        parts: NONE,
        groups: &["camp"],
        coords: true,
        event: None,
        kinds: None,
        cell: None,
    },
    Family {
        id: "objectives",
        // 10 s, not 60 s: a structure's fall is then located to +/-10 s instead of +/-60 s, and 838 rows measured
        // for match 154432237 stays far under the page's `DEMO_MAX_ROWS`. The width is the page's too — the pinning
        // test in `tests/sql_pins.rs` holds this number to `DEMO_FAMILIES` in the page, and the page's bucket comes
        // from its own table, so the two move together or `cargo test` says so.
        s: 10,
        est: 32,
        table: None,
        parts: &[
            Part { kind: 0, table: "CNPC_Boss_Tier2" },
            Part { kind: 1, table: "CNPC_Boss_Tier3" },
            Part { kind: 2, table: "CNPC_BarrackBoss" },
            Part { kind: 3, table: "CNPC_MidBoss" },
        ],
        groups: &["team", "kind"],
        coords: true,
        event: None,
        kinds: None,
        cell: None,
    },
    Family {
        id: "players",
        s: 5,
        est: 184,
        table: Some("CCitadelPlayerPawn"),
        parts: NONE,
        groups: &["team"],
        coords: true,
        event: None,
        kinds: None,
        cell: None,
    },
    Family {
        id: "damage",
        s: 15,
        est: 180,
        table: Some("DamageEvent"),
        parts: NONE,
        groups: &["team", "dtype"],
        coords: false,
        event: Some("attacker_team_number"),
        kinds: Some(Kinds { column: "citadel_type", map: &[(1, 0), (2, 1), (3, 2)] }),
        cell: None,
    },
    Family {
        id: "kills",
        s: 15,
        est: 12,
        table: Some("HeroKilledEvent"),
        parts: NONE,
        groups: &["team"],
        coords: false,
        event: Some("victim_team_number"),
        kinds: None,
        cell: None,
    },
    // The same troopers `creeps` averages, kept instead of collapsed into one centroid per side. A lane partition in
    // SQL was considered and refused: this map's lanes run diagonally, so a band over the vertical axis would file one
    // lane's troopers under another's front, and a front has to be right or absent. Cells carry strictly more than the
    // centroid and nothing guessed, so the page derives lanes from them with the geometry it already builds from the
    // map asset, and can draw density from the same rows. `creeps` stays for the caches written before this one.
    //
    // est is a ceiling, not a count: no job has been read back for this family yet. 2 sides x the cells a 449 s match
    // touches, against the page's 4,000-row-per-family limit.
    Family {
        id: "creepCells",
        s: 30,
        est: 1500,
        table: Some("CNPC_Trooper"),
        parts: NONE,
        groups: &["team", "cx", "cy"],
        coords: true,
        event: None,
        kinds: None,
        cell: Some(CELL_COARSE),
    },
];

fn bigint(column: &str) -> String {
    format!("CAST(coalesce(\"{column}\", 0) AS BIGINT)")
}

/// Replicated `m_iTeamNum` is 2 for one side and 3 for the other; the payload's domain is 0|1 with 2
/// for neutral or unknown, so anything else becomes 2 rather than being guessed at.
fn team_sql(column: &str) -> String {
    let raw = bigint(column);
    format!("CASE WHEN {raw} IN (2, 3) THEN {raw} - 2 ELSE 2 END")
}

fn mapped_sql(column: &str, map: &[(i64, i64)]) -> String {
    let mut cases = String::new();
    for (from, to) in map {
        cases.push_str(&format!(" WHEN {from} THEN {to}"));
    }
    format!("CASE {}{cases} ELSE -1 END", bigint(column))
}

fn kind_filter_sql(column: &str, map: &[(i64, i64)]) -> String {
    let keys: Vec<String> = map.iter().map(|(k, _)| k.to_string()).collect();
    format!("{} IN ({})", bigint(column), keys.join(", "))
}

fn signed(value: f64) -> String {
    let sign = if value < 0.0 { " - " } else { " + " };
    format!("{sign}{}", value.abs())
}

fn bucket_sql(seconds: i64) -> String {
    format!("floor(tick / 64 / {seconds})")
}

fn position_parts(axis: usize) -> (&'static str, &'static str) {
    if axis == 0 {
        ("CBodyComponent__m_cellX", "CBodyComponent__m_vecX")
    } else {
        ("CBodyComponent__m_cellY", "CBodyComponent__m_vecY")
    }
}

fn position_sql(axis: usize) -> String {
    let (column, vec) = position_parts(axis);
    format!(
        "avg(\"{column}\" * {CELL} + \"{vec}\"){}",
        signed(ORIGIN[axis])
    )
}

/// The same position before anything is averaged, because a `GROUP BY` cannot hold an aggregate: a cell
/// column is computed per row. The arithmetic is `position_sql`'s with the origin applied inside the
/// expression instead of outside it — `avg` is linear, so the two forms are the same number for the
/// same rows.
fn row_position_sql(axis: usize) -> String {
    let (column, vec) = position_parts(axis);
    format!(
        "\"{column}\" * {CELL} + \"{vec}\"{}",
        signed(ORIGIN[axis])
    )
}

/// A position folded to a square `span` units wide, in the frame's own units, so the id of a place is a
/// property of where it is and not of the order the rows arrived in.
fn grid_sql(span: i64, axis: usize) -> String {
    format!("CAST(round(({}) / {span}) AS BIGINT)", row_position_sql(axis))
}

/// One term per grouped column plus the bucket: a family grouping by two columns and one grouping by
/// three would both otherwise end at `1, 2`, and the artifact's tail would be in whatever order the
/// engine hashed the groups — two runs of the same match would stop being comparable files.
fn order_sql(family: &Family) -> String {
    let terms: Vec<String> = (1..=family.groups.len() + 1).map(|i| i.to_string()).collect();
    format!("ORDER BY {}", terms.join(", "))
}

fn entity_sql(family: &Family, part: Option<&Part>) -> String {
    let bucket = bucket_sql(family.s);
    let side = team_sql("m_iTeamNum");
    // The coarse-cell family: the cell is in the SELECT and in the GROUP BY both times, because it is an
    // expression of the row and not a constant. Dropping either one collapses every cell back into one
    // centroid per side, which is the family this one exists to replace.
    if let Some(span) = family.cell {
        let (cx, cy) = (grid_sql(span, 0), grid_sql(span, 1));
        let table = family.table.unwrap_or("");
        return format!(
            "SELECT {bucket} AS b, {side} AS team, {cx} AS cx, {cy} AS cy, count(*) AS n, {} AS x, {} AS y FROM {table} GROUP BY {bucket}, {side}, {cx}, {cy}",
            position_sql(0),
            position_sql(1)
        );
    }
    // A neutral camp has no side: its group column is the camp's own square, derived from where the row
    // stands. It is a derived position key and *not* the game's camp index, because this table does not
    // carry one (measured: camp was 0 for all 43 rows of match 153386736, so every camp was the same
    // camp). Being an expression it is grouped by as well — an id in the SELECT and the same id in the
    // GROUP BY, or the rows would belong to one camp and the count to another.
    let neutral = family.groups.first() == Some(&"camp");
    let camp = grid_sql(CAMP_CELL, 0);
    let select = if neutral {
        format!("{camp} AS camp")
    } else {
        format!("{side} AS team")
    };
    let extra = match part {
        Some(p) => format!(", {} AS kind", p.kind),
        None => String::new(),
    };
    let table = match part {
        Some(p) => p.table,
        None => family.table.unwrap_or(""),
    };
    let group = if neutral {
        format!("{bucket}, {camp}")
    } else {
        format!("{bucket}, {side}")
    };
    format!(
        "SELECT {bucket} AS b, {select}{extra}, count(*) AS n, {} AS x, {} AS y FROM {table} GROUP BY {group}",
        position_sql(0),
        position_sql(1),
    )
}

fn event_sql(family: &Family) -> String {
    let bucket = bucket_sql(family.s);
    let side = team_sql(family.event.unwrap_or("m_iTeamNum"));
    let (kind_column, kind_group, kind_filter) = match &family.kinds {
        Some(k) => (
            format!(", {} AS dtype", mapped_sql(k.column, k.map)),
            format!(", {}", mapped_sql(k.column, k.map)),
            format!(" AND {}", kind_filter_sql(k.column, k.map)),
        ),
        None => (String::new(), String::new(), String::new()),
    };
    let table = family.table.unwrap_or("");
    format!(
        "SELECT {bucket} AS b, {side} AS team{kind_column}, count(*) AS n FROM {table} WHERE {side} < 2{kind_filter} GROUP BY {bucket}, {side}{kind_group} {}",
        order_sql(family)
    )
}

pub fn query_sql(family: &Family) -> String {
    if family.event.is_some() {
        return event_sql(family);
    }
    let order = order_sql(family);
    if family.parts.is_empty() {
        return format!("{} {order}", entity_sql(family, None));
    }
    let branches: Vec<String> = family
        .parts
        .iter()
        .map(|p| entity_sql(family, Some(p)))
        .collect();
    format!("SELECT * FROM ({}) t {order}", branches.join(" UNION ALL "))
}

/// `(id, seconds per bucket, expected rows, sql)` in submission order.
pub fn demo_queries() -> Vec<(&'static str, i64, i64, String)> {
    FAMILIES
        .iter()
        .map(|f| (f.id, f.s, f.est, query_sql(f)))
        .collect()
}
