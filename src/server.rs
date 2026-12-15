//! The three routes the page needs, plus health and a list for a future settings window.
//!
//! Every response carries the CORS and Private Network Access headers the game's CEF demands: the
//! page is an https document fetching `http://127.0.0.1`, which is allowed (loopback is a
//! potentially trustworthy origin) but preflighted on *every* request, because Chrome does not cache
//! the private-network preflight. Answering `OPTIONS` correctly is therefore not optional.

use crate::pipeline::{Kicked, Shared};
use axum::{
    extract::{Path, Query, Request, State},
    http::{header, HeaderName, HeaderValue, Method, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
    routing::get,
    Router,
};
use serde::Deserialize;
use serde_json::json;
use std::path::PathBuf;

pub fn router(app: Shared) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/matches", get(matches))
        .route("/seen", get(seen).post(seen))
        .route("/capture", get(capture).post(capture))
        .route("/note", get(note).post(note))
        .route("/match/{id}/status", get(status))
        .route("/match/{id}/metadata.json", get(metadata))
        .route("/match/{id}/demo.json", get(demo_index))
        .route("/match/{id}/demo/{file}", get(artifact))
        .route("/assets/{name}", get(asset))
        .route("/img", get(image))
        .route("/players", get(players))
        .route("/prefetch", get(prefetch_batch).post(prefetch_batch))
        .route("/recent", get(recent))
        .route("/cursor", get(cursor))
        .route("/press", get(press))
        .route("/claim", get(claim).post(claim))
        .route("/warm", get(warm).post(warm))
        .route("/list", get(list))
        .fallback(|| async { (StatusCode::NOT_FOUND, "not a route of this helper") })
        .layer(axum::middleware::from_fn(cors))
        .with_state(app)
}

async fn cors(request: Request, next: Next) -> Response {
    let mut response = if request.method() == Method::OPTIONS {
        StatusCode::NO_CONTENT.into_response()
    } else {
        next.run(request).await
    };
    let headers = response.headers_mut();
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        HeaderValue::from_static("*"),
    );
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_METHODS,
        HeaderValue::from_static("GET, POST, OPTIONS"),
    );
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_HEADERS,
        HeaderValue::from_static("*"),
    );
    headers.insert(
        HeaderName::from_static("access-control-allow-private-network"),
        HeaderValue::from_static("true"),
    );
    headers.insert(
        header::ACCESS_CONTROL_MAX_AGE,
        HeaderValue::from_static("600"),
    );
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

async fn health(State(app): State<Shared>) -> Response {
    let (matches, bytes) = app.cache.footprint();
    // The gate, so a page can count down from a number the helper was given rather than one it invented.
    // `until` is epoch seconds and 0 while the gate is open; limit and remaining are what the provider
    // said when it last refused, null before it has ever refused.
    let quota = app.up.quota();
    // What the salt index knows, so a live run can be checked against the 370 matches the ingest ledger
    // holds and the 20 bodies Steam's httpcache holds, without asking the helper to prove it by fetching.
    let index = app.salts.index();
    // Where the install was found, and what is actually on this disk to read: the game's own replay folder
    // (no salt needed) and Steam's cache. `demo_bodies` is the fourth source and the largest one — a
    // `.dem.bz2` record that holds the demo itself — and it is 0 here because no replay has ever been
    // downloaded through this client (measured: 4,342 cache files, none of them a `.dem.bz2`).
    // Where the 310 MB replays are, separately from the store: on this machine they belong on the HDD and
    // the 8 MB of artifacts on the NVMe, so "where did my 3 GB go" is answerable from here.
    let (replay_files, replay_bytes) = app.cache.replay_dir_stats();
    let install = crate::steam::Install::find();
    let show = |path: &Option<PathBuf>| path.as_ref().map(|p| p.display().to_string());
    json_response(json!({
        "ok": true,
        "name": "2D-POSTSTATS Local",
        "version": env!("CARGO_PKG_VERSION"),
        "stamp": crate::queries::STAMP,
        "quota": {
            "until": quota.until,
            "limit": quota.limit,
            "remaining": quota.remaining,
        },
        // Which provider answered, and whether a key travelled with the question. A boolean, never the key: this
        // document is read by a page and by screenshots. A key is the difference between 2 and 20 Steam-backed
        // requests an hour, so "is one in use" is the first thing to check when a fresh match refuses.
        "provider": {
            "base": app.up.base(),
            "key": app.up.has_key(),
        },
        "salts": {
            "matches": index.len(),
            "with_replay": index.with_replay(),
            "bodies": index.bodies(),
            "demo_bodies": index.demo_bodies(),
            "demo_bytes": index.demo_bytes(),
        },
        "steam": {
            "root": show(&install.root),
            "deadlock_root": show(&install.deadlock_root),
            "replays_dir": show(&install.replays_dir),
            "replay_files": install.replay_files().len(),
            "httpcache_bodies": index.bodies(),
        },
        "replays": {
            "dir": app.cache.replay_dir().display().to_string(),
            "files": replay_files,
            "bytes": replay_bytes,
        },
        "cache": {
            "root": app.cache.root.display().to_string(),
            "matches": matches,
            "bytes": bytes,
        },
    }))
}

async fn matches(State(app): State<Shared>) -> Response {
    let dir = app.cache.root.join("matches");
    let mut ids: Vec<u64> = Vec::new();
    if let Ok(entries) = std::fs::read_dir(&dir) {
        for entry in entries.flatten() {
            if let Some(name) = entry.file_name().to_str() {
                if let Ok(id) = name.parse::<u64>() {
                    ids.push(id);
                }
            }
        }
    }
    ids.sort_unstable();
    json_response(json!({ "match_ids": ids }))
}

#[derive(Deserialize)]
struct SeenArgs {
    m: Option<u64>,
    force: Option<u8>,
    /// Where the id came from: `hud`, `click`, `list` or `state` (see [`crate::cache::claim`]). Bookkeeping
    /// only — it never changes what either route fetches.
    from: Option<String>,
}

/// The trigger. The pak calls this through `Image`+`SetImage` the moment the post-game page knows
/// the match, so the download starts while the user is reading the scoreboard.
///
/// While the provider's gate is closed this answers `waiting` and starts nothing: no metadata request, no
/// job, nothing for any match. A refused request counts against the quota, so asking "just to check"
/// would keep the counter at the cap and the match unloadable.
async fn seen(State(app): State<Shared>, Query(args): Query<SeenArgs>) -> Response {
    let Some(id) = args.m else {
        return (StatusCode::BAD_REQUEST, "m=<match id> is required").into_response();
    };
    let force = args.force.unwrap_or(0) != 0;
    // Provenance, and only that: written before the short-circuit below because "the person clicked this
    // match" is mostly said about a match that is already here, which is exactly the case that returns
    // without doing anything else. Absent or unrecognised `from` writes nothing at all, so this route keeps
    // doing precisely what it did before for every caller that does not name one — and nothing below reads
    // `source`, so `kick`, `is_complete` and the gate are untouched.
    if let Some(from) = crate::cache::claim(args.from.as_deref()) {
        app.cache.set_origin(id, from).await;
    }
    if !force && app.cache.is_complete_sync(id) {
        return (StatusCode::NO_CONTENT, [("x-poststats", "cached")]).into_response();
    }
    let label = match app.kick(id, force) {
        Kicked::Started | Kicked::AlreadyFetching => "fetching",
        Kicked::Cached => "cached",
        Kicked::Gated | Kicked::Busy => "waiting",
    };
    (StatusCode::NO_CONTENT, [("x-poststats", label)]).into_response()
}

/// What this helper knows about a match, and which contract the bytes it holds were written under.
///
/// `state` is the pipeline's own vocabulary — `metadata`, `demo`, `ready`, `partial`, `no-demo`,
/// `api-error` — plus the three answers that only exist here: `rate-limited` while the provider's quota
/// gate is closed (the detail carries its numbers), `absent` when there is nothing on disk for this id at
/// all, and `stale` when there is something, but under a contract this reader cannot decode. `cached` is
/// always this reader's answer (dm3), and `cached_stamps` names what is actually on disk.
///
/// The order matters and is the point: a match that is `cached` keeps its own state (`ready`) even with
/// the gate shut, because it is still usable and the page must still open it. Everything else is
/// `rate-limited` while the gate is shut, so no match can pretend to be `demo` or `fetching` when the
/// last thing that happened to it was a refusal.
/// `GET /prefetch?ids=1,2,3` — fill in many matches' documents with one provider request.
///
/// The caller is the page (or a person with `curl`), and the ids are whatever the player's history says. Junk in the
/// list is dropped rather than refused: half a list is still a useful call, and the answer says what was used.
async fn prefetch_batch(State(app): State<Shared>, Query(args): Query<PrefetchArgs>) -> Response {
    let ids: Vec<u64> = args
        .ids
        .unwrap_or_default()
        .split(',')
        .filter_map(|id| id.trim().parse::<u64>().ok())
        .collect();
    let done = app.prefetch(&ids).await;
    json_response(json!({
        "asked": done.asked,
        "wrote": done.wrote,
        "held": done.held,
        "skipped": done.skipped,
        "why": done.why,
    }))
}

async fn status(State(app): State<Shared>, Path(id): Path<u64>) -> Response {
    let only = json!({ "match_id": id, "state": "unknown", "detail": "" });
    let state = app
        .cache
        .read_json(&app.cache.state_path(id))
        .await
        .unwrap_or(only);
    let mut doc = state;
    let cached = app.cache.is_complete(id).await;
    let stamps = app.cache.stamps_on_disk(id);
    let quota = app.up.quota();
    // Something cached, and none of it under the stamp this reader speaks. A dm2 index beside a dm3
    // reader is reported as what it is rather than as a hit: a caller seeing `cached: false` beside
    // `cached_stamps: ["dm2"]` is looking at a refetch that has not finished.
    let foreign: Vec<&str> = stamps
        .iter()
        .map(String::as_str)
        .filter(|s| *s != crate::queries::STAMP)
        .collect();
    // Nothing at all: no metadata, no state, no artifact. Called stale this would read as a version
    // problem for a match that is simply not here, and the page prints the pair as its caption.
    let absent = app.cache.holds_nothing(id);
    // Read before the document is borrowed mutably, and only when the note wrote them: a match that was never
    // noted has no schedule and the page has nothing to count down.
    let schedule = (
        doc.get("next_pull_at").and_then(serde_json::Value::as_u64),
        doc.get("pulls").and_then(serde_json::Value::as_u64),
    );
    if let Some(map) = doc.as_object_mut() {
        map.insert("cached".into(), json!(cached));
        map.insert("stamp".into(), json!(crate::queries::STAMP));
        map.insert("cached_stamps".into(), json!(stamps));
        // Which path produced the document the page is about to read: `local-cache` (a body Steam's
        // httpcache already held), `local-salt` (Valve's replay host, behind a salt the ingest ledger
        // already fetched) or `provider`. Only answered when there is a document — an id with nothing on
        // disk has no producer to name. No source file means the provider wrote it: the local paths
        // cannot exist in a build that did not write one, so this is a fact and not a guess.
        if app.cache.metadata_path(id).is_file() {
            map.insert(
                "metadata_source".into(),
                json!(app
                    .cache
                    .read_source(id)
                    .unwrap_or_else(|| "provider".to_string())),
            );
        }
        // Which path produced the *demo set*: `local-parse` when the replay on this disk was read here,
        // `provider` when the job's artifacts were downloaded, `""` when no build recorded one — a set
        // written before this build has no producer on file, and saying so beats guessing. Answered
        // whether or not a set exists, so a caller reads the key rather than its absence.
        let demo = app.cache.read_demo_record(id);
        map.insert("demo_source".into(), json!(app.cache.read_demo_source(id)));
        // The pull schedule, when there is one: the page can say "waiting for the provider, next try in four
        // minutes" instead of a blank wait. `next_pull_at` 0 means nothing is scheduled.
        if let Some(next) = schedule.0 {
            map.insert("next_pull_at".into(), json!(next));
            map.insert(
                "next_pull_in_s".into(),
                json!(next.saturating_sub(crate::cache::now())),
            );
        }
        if let Some(pulls) = schedule.1 {
            map.insert("pulls".into(), json!(pulls));
        }
        // The 289 MiB file, when it is there or on its way. Omitted entirely when it is not: a machine
        // that never asked for replays should not read like one whose replay is missing. `decoded_bytes`
        // is the other half — what the parse had to read after the frame was decompressed — and only a
        // parse knows it, so it comes from the record rather than from the file on disk.
        let (part, done) = app.cache.replay_paths(id);
        let done_bytes = std::fs::metadata(&done).map(|m| m.len()).ok();
        let part_bytes = std::fs::metadata(&part).map(|m| m.len()).ok();
        let decoded_bytes = demo
            .as_ref()
            .and_then(|doc| doc.get("decoded_bytes").cloned())
            .unwrap_or(serde_json::Value::Null);
        if done_bytes.is_some() || part_bytes.is_some() || !decoded_bytes.is_null() {
            map.insert(
                "replay".into(),
                json!({ "bytes": done_bytes, "part_bytes": part_bytes, "decoded_bytes": decoded_bytes }),
            );
        }
        if cached {
            // `ready` stays `ready`: the lockout is the provider's, and the artifacts are on disk.
        } else if !quota.open() {
            map.insert("state".into(), json!("rate-limited"));
            map.insert("detail".into(), json!(quota.describe()));
        } else if absent {
            map.insert("state".into(), json!("absent"));
            map.insert("detail".into(), json!(""));
        } else if !foreign.is_empty() {
            // A state written under another contract is not this reader's state: "ready" under dm2
            // describes artifacts dm3 cannot decode, and repeating it would answer a question nobody
            // asked.
            map.insert("state".into(), json!("stale"));
            map.insert(
                "detail".into(),
                json!(format!(
                    "cached under {}, this helper speaks {}",
                    foreign.join(", "),
                    crate::queries::STAMP
                )),
            );
        }
    }
    json_response(doc)
}

async fn metadata(State(app): State<Shared>, Path(id): Path<u64>) -> Response {
    let path = app.cache.metadata_path(id);
    match tokio::fs::read(&path).await {
        Ok(bytes) => {
            // A miss is a 404 with the helper's own reason, never an empty document the page could
            // mistake for a match with no players.
            ([("content-type", "application/json")], bytes).into_response()
        }
        Err(_) => {
            app.kick(id, false);
            (
                StatusCode::NOT_FOUND,
                "not cached yet; the helper is fetching it — ask /match/{id}/status",
            )
                .into_response()
        }
    }
}

async fn demo_index(State(app): State<Shared>, Path(id): Path<u64>) -> Response {
    match app.cache.read_json(&app.cache.index_path(id)).await {
        Some(doc) => json_response(doc),
        None => {
            app.kick(id, false);
            (
                StatusCode::NOT_FOUND,
                "no demo rows cached for this match yet",
            )
                .into_response()
        }
    }
}

async fn artifact(
    State(app): State<Shared>,
    Path((id, file)): Path<(u64, String)>,
) -> Response {
    // One path parameter per segment, so the extension is stripped here rather than matched in the
    // route: `/match/{id}/demo/3.parquet`.
    let Some(idx) = file
        .strip_suffix(".parquet")
        .and_then(|n| n.parse::<usize>().ok())
    else {
        return (StatusCode::BAD_REQUEST, "artifact names are <index>.parquet").into_response();
    };
    let path = app.cache.artifact_path(id, idx);
    match tokio::fs::read(&path).await {
        Ok(bytes) => (
            [("content-type", "application/vnd.apache.parquet")],
            bytes,
        )
            .into_response(),
        Err(_) => (StatusCode::NOT_FOUND, "no such artifact").into_response(),
    }
}

/// The HUD's path: record the id the game is playing right now and answer at once.
///
/// Nothing is fetched — mid-match the provider has not ingested the match and Valve has not published its
/// replay, so a fetch here is 404s against a quota of three an hour. The note is enough to name the match the
/// moment it ends (`/recent`), and the pull schedule it starts is what fetches it once it exists.
///
/// `from` says where the id came from, and defaults to `hud` because the caller of this route is the game's
/// own hook: a note that names no provenance is a sighting by the HUD, which is the value it wrote into
/// `source` before the parameter existed.
async fn note(State(app): State<Shared>, Query(args): Query<SeenArgs>) -> Response {
    let Some(id) = args.m else {
        return (StatusCode::BAD_REQUEST, "m=<match id> is required").into_response();
    };
    let from = crate::cache::claim(args.from.as_deref()).unwrap_or("hud");
    match app.note(id, from).await {
        Ok((at, armed)) => {
            if armed {
                eprintln!("[2dpsl] match {id}: noted at {at}, pulls at +3, +8, +15, +25, +40 min");
            } else {
                eprintln!("[2dpsl] match {id}: noted at {at}, already in the store, nothing scheduled");
            }
            (StatusCode::NO_CONTENT, [("x-poststats", "noted")]).into_response()
        }
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("could not record the note: {e}"),
        )
            .into_response(),
    }
}

#[derive(Deserialize)]
struct CaptureArgs {
    m: Option<u64>,
    /// Which piece this is, and how many pieces there are.
    ///
    /// The document arrives in pieces because of the two ceilings between the panels and this route: a
    /// Panorama `Image` request carries its payload in the query string, and `console.log` truncates a
    /// `$.Msg` near 2 KB. Indexed parts make the transfer safe to repeat — a part the game sends twice
    /// overwrites itself rather than landing in the middle of the document twice.
    i: Option<usize>,
    n: Option<usize>,
    d: Option<String>,
}

/// The game's own post-game screen, arriving from the pak that reads it.
///
/// This is the route that makes the board independent of the provider. `2d_native.js` reads the twelve
/// rows out of the panels and sends the result here; with a capture held, `/match/{id}/metadata.json`
/// answers from it and the page draws a board whether or not the provider's window is open.
///
/// It never overwrites a provider document. A metadata document from a provider carries what the
/// screen cannot (`stats`, `objectives`, `kills`), so the capture is written beside it and only stands
/// in for it — the "prefers the capture when the provider document is absent" rule, enforced at the one
/// place that decides what the page receives.
///
/// A `GET` without `d` is a question, not a write: the same route reports what it holds, so
/// `/capture?m=<id>` answers "is there a board from the game here" without changing anything.
async fn capture(State(app): State<Shared>, Query(args): Query<CaptureArgs>) -> Response {
    let Some(id) = args.m else {
        return (StatusCode::BAD_REQUEST, "m=<match id> is required").into_response();
    };
    let held = app.cache.capture_path(id).is_file();

    let (Some(part), Some(index), Some(total)) = (args.d.as_deref(), args.i, args.n) else {
        // The question form. `players` and `timeline_columns` are read out of the document rather than
        // stored twice, so this answer cannot drift from the file behind it.
        let (players, columns) = match tokio::fs::read(app.cache.capture_path(id)).await {
            Ok(bytes) => summarise(&bytes),
            Err(_) => (0, 0),
        };
        return json_response(json!({
            "match_id": id,
            "held": held,
            "players": players,
            "timeline_columns": columns,
            "metadata_from_capture": held && app.cache.read_source(id).as_deref() == Some("game-live"),
        }));
    };
    if total == 0 || total > 96 {
        return (
            StatusCode::BAD_REQUEST,
            format!("n must be 1..=96, not {total}"),
        )
            .into_response();
    }
    if index >= total {
        return (
            StatusCode::BAD_REQUEST,
            format!("i must be < n ({index} >= {total})"),
        )
            .into_response();
    }

    let parts = app.cache.capture_parts_dir(id);
    if let Err(e) = tokio::fs::create_dir_all(&parts).await {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("could not make the parts directory: {e}"),
        )
            .into_response();
    }
    if let Err(e) = tokio::fs::write(parts.join(index.to_string()), part.as_bytes()).await {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("could not write part {index}: {e}"),
        )
            .into_response();
    }

    // Every piece present: join them in the order the game sliced them, and only then is there a document.
    let mut ordered: Vec<String> = Vec::with_capacity(total);
    for i in 0..total {
        match tokio::fs::read_to_string(parts.join(i.to_string())).await {
            Ok(text) => ordered.push(text),
            // Not yet. A partial capture on disk would be a document that draws half a board, which is
            // worse than no document: the page would show nine rows as if they were the whole match.
            Err(_) => {
                return (
                    StatusCode::ACCEPTED,
                    [("x-poststats", "part")],
                )
                    .into_response()
            }
        }
    }
    let document = ordered.concat();
    let parsed: serde_json::Value = match serde_json::from_str(&document) {
        Ok(value) => value,
        Err(e) => {
            let _ = tokio::fs::remove_dir_all(&parts).await;
            return (
                StatusCode::BAD_REQUEST,
                format!("the assembled capture is not JSON: {e}"),
            )
                .into_response();
        }
    };
    let (players, columns) = summarise(document.as_bytes());
    if players == 0 {
        let _ = tokio::fs::remove_dir_all(&parts).await;
        return (
            StatusCode::BAD_REQUEST,
            "the capture has no players: refusing to store a board with nothing on it",
        )
            .into_response();
    }
    // The id in the document and the id in the query must agree, or the board would be filed under a
    // match it does not describe.
    if let Some(said) = parsed
        .get("match_info")
        .and_then(|info| info.get("match_id"))
        .and_then(serde_json::Value::as_u64)
    {
        if said != id {
            let _ = tokio::fs::remove_dir_all(&parts).await;
            return (
                StatusCode::BAD_REQUEST,
                format!("the capture names match {said}, not {id}"),
            )
                .into_response();
        }
    }

    let capture_path = app.cache.capture_path(id);
    if let Err(e) = app
        .cache
        .write_atomic(&capture_path, document.as_bytes())
        .await
    {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("could not store the capture: {e}"),
        )
            .into_response();
    }
    let _ = tokio::fs::remove_dir_all(&parts).await;

    // The standing-in rule, and the only place it is decided. A provider document is never replaced:
    // it carries `stats` and `objectives`, which the screen does not publish.
    let metadata_path = app.cache.metadata_path(id);
    let mirrored = !metadata_path.is_file();
    if mirrored {
        let _ = app
            .cache
            .write_atomic(&metadata_path, document.as_bytes())
            .await;
        app.cache.set_source(id, "game-live").await;
        app.cache
            .set_state(id, "metadata", "board from the game's own post-game screen")
            .await;
    }
    eprintln!(
        "[2dpsl] match {id}: capture kept, {players} players, {columns} timeline columns, {}",
        if mirrored {
            "served as its document"
        } else {
            "beside the existing document"
        }
    );
    json_response(json!({
        "match_id": id,
        "kept": true,
        "players": players,
        "timeline_columns": columns,
        "wrote_metadata": mirrored,
    }))
}

/// `(players, timeline columns)` out of a capture document, for the one answer that must not guess.
fn summarise(document: &[u8]) -> (usize, usize) {
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(document) else {
        return (0, 0);
    };
    let players = value
        .get("match_info")
        .and_then(|info| info.get("players"))
        .and_then(serde_json::Value::as_array)
        .map_or(0, Vec::len);
    let columns = value
        .get("timeline")
        .and_then(serde_json::Value::as_array)
        .map_or(0, Vec::len);
    (players, columns)
}

/// The newest match this helper knows of, and which evidence it came from: `{id, at, age_s, state, source,
/// cached}`, or `{id: null, why: "nothing known"}`. Every field is read off this disk — no provider request,
/// ever — which is what lets the page say "the match you just played" when Valve's own page cannot name it.
async fn recent(State(app): State<Shared>) -> Response {
    let found = app.recent().await;
    // `source` above is the KIND OF EVIDENCE that named the id ("announced", "ledger", "replay"), which is a fact about
    // how this helper found out. The claim somebody made about *why* that match matters is a different field, and the
    // page needs it to tell "the person clicked this" from "the ingest happened to see it" — so it is read off the same
    // state document the claim was written into, and `source` is left exactly as it was for every existing caller.
    let claim = match found.id {
        Some(id) => app
            .cache
            .state_doc(id)
            .await
            .and_then(|doc| doc.get("source").and_then(|v| v.as_str()).map(str::to_string))
            .unwrap_or_default(),
        None => String::new(),
    };
    match found.id {
        Some(id) => json_response(json!({
            "id": id,
            "at": found.at,
            "age_s": crate::cache::now().saturating_sub(found.at),
            "state": found.state,
            "source": found.source,
            "note_source": claim,
            "cached": found.cached,
        })),
        None => json_response(json!({ "id": null, "why": "nothing known" })),
    }
}

/// `GET /cursor?dur=52:36&souls=78&when=12/13/2026%202:48%20PM&res=Loss&row=5&how=hover-style`
/// — the pak saying which match-history tile the pointer is on.
///
/// It says nothing about intent: a pointer resting on a tile is not a press, so this only remembers the tile. `/claim`
/// is what turns it into one. Every field is the tile's own text as the game printed it, because the tile's text is
/// the whole fingerprint and the reading of it belongs on this side of the loopback.
///
/// `you` is the local player's SteamID64, which the pak already computes for the page's URL — so this route doubles as
/// the place a brand-new install learns whose history to warm.
#[derive(Deserialize)]
struct CursorArgs {
    /// The match the engine itself named (`CitadelShowMatchDetails`). When present this is not a fingerprint at all —
    /// it is the id the game was asked for, and there is nothing to resolve.
    m: Option<u64>,
    dur: Option<String>,
    souls: Option<f64>,
    when: Option<String>,
    res: Option<String>,
    row: Option<u32>,
    how: Option<String>,
    you: Option<u64>,
}

async fn cursor(State(app): State<Shared>, Query(args): Query<CursorArgs>) -> Response {
    if let Some(you) = args.you {
        app.learn_account(you).await;
    }
    let spot = spot_of(&args);
    eprintln!("[2dpsl] pointer: {}", spot.describe());
    app.see_spot(spot);
    (StatusCode::NO_CONTENT, [("x-poststats", "seen")]).into_response()
}

/// `GET /press?dur=52:36&souls=78&…` — the probe saw the row's own `onmousedown`, so this is a press and not a guess.
///
/// One request does both halves: the tile is remembered and the match it names is claimed, so by the time the game has
/// finished opening its own page the claim is already there for that page to find. `/cursor` and `/claim` remain as
/// the two halves for the cases that cannot see a press — a keyboard press, or a page opened by itself.
async fn press(State(app): State<Shared>, Query(args): Query<CursorArgs>) -> Response {
    if let Some(you) = args.you {
        app.learn_account(you).await;
    }
    // THE ENGINE NAMED THE MATCH ITSELF. Nothing to resolve and nothing to guess: this is the id the game was asked
    // for, so it is recorded as the click and the fingerprint below is not consulted at all.
    if let Some(id) = args.m.filter(|id| *id >= 100_000) {
        eprintln!("[2dpsl] press: {} named match {id}", args.how.clone().unwrap_or_else(|| "the engine".into()));
        return claim_response(app.claim_id(id).await);
    }
    let spot = spot_of(&args);
    eprintln!("[2dpsl] press: {}", spot.describe());
    app.see_spot(spot);
    let done = app.claim_click().await;
    claim_response(done)
}

fn spot_of(args: &CursorArgs) -> crate::fingerprint::Spot {
    crate::fingerprint::Spot {
        dur: args.dur.clone().unwrap_or_default().trim().to_string(),
        souls: args.souls.unwrap_or(0.0).max(0.0) as u64,
        when: args.when.clone().unwrap_or_default().trim().to_string(),
        result: args.res.clone().unwrap_or_default().trim().to_string(),
        row: args.row.unwrap_or(0),
        how: args.how.clone().unwrap_or_default(),
        at: crate::cache::now(),
    }
}

/// The answer a 1px `Image` can read: a header, never a body.
fn claim_response(done: crate::pipeline::Claimed) -> Response {
    let word = match done.id {
        Some(id) => format!("claimed {id}"),
        None => format!("nothing to claim: {}", done.why),
    };
    if done.id.is_none() {
        eprintln!("[2dpsl] claim: {} — {word}", done.spot);
    }
    let value = HeaderValue::from_str(&word).unwrap_or(HeaderValue::from_static("answered"));
    (StatusCode::NO_CONTENT, [("x-poststats", value)]).into_response()
}

/// `GET /claim` — a page opened with no match id, so the tile the pointer was on is the match the person pressed.
///
/// The answer is a header, because the caller is a 1px `Image` and cannot read a body: `claimed <id>` or the sentence
/// saying why there is nothing to claim. The claim itself is written as a `click` note, which is what `/recent` ranks
/// above every sighting for ten minutes — so the page that is already asking what to open gets this match.
async fn claim(State(app): State<Shared>, Query(args): Query<ClaimArgs>) -> Response {
    if let Some(you) = args.you {
        app.learn_account(you).await;
    }
    claim_response(app.claim_click().await)
}

#[derive(Deserialize)]
struct ClaimArgs {
    you: Option<u64>,
}

#[derive(Deserialize)]
struct ListArgs {
    n: Option<usize>,
    you: Option<u64>,
}

/// `GET /list?n=40` — this account's matches, newest first, with the words a person reads: hero, date, length, souls,
/// result, and whether the match is on this disk already.
///
/// THIS IS THE LIST THE MOD OWNS. It is not fetched per press: it is the provider's own `match-history` for the account,
/// kept in `history/<account>.json` and refreshed half-hourly, plus this store's own record of what is cached. Two uses:
/// the page can offer readable rows instead of bare ids, and the same rows are the table a clicked tile is resolved
/// against — so naming a tile never depends on Valve answering a match-details request. A match seen live is written to
/// the same list by the HUD hook, so matches played while the provider lags still appear.
async fn list(State(app): State<Shared>, Query(args): Query<ListArgs>) -> Response {
    if let Some(you) = args.you {
        app.learn_account(you).await;
    }
    let Some(me) = app.account().await else {
        return json_response(json!({ "account": null, "rows": [], "why": "no account yet" }));
    };
    let n = args.n.unwrap_or(40).clamp(1, 500);
    let mut rows = app.history(Some(me), false).await;
    rows.sort_by_key(|row| std::cmp::Reverse(row.get("start_time").and_then(|v| v.as_u64()).unwrap_or(0)));
    rows.truncate(n);
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let Some(id) = row.get("match_id").and_then(|v| v.as_u64()) else {
            continue;
        };
        let souls = row.get("net_worth").and_then(|v| v.as_u64()).unwrap_or(0) / 1000;
        out.push(json!({
            "id": id,
            "start_time": row.get("start_time").cloned().unwrap_or(serde_json::Value::Null),
            "duration_s": row.get("match_duration_s").cloned().unwrap_or(serde_json::Value::Null),
            "hero_id": row.get("hero_id").cloned().unwrap_or(serde_json::Value::Null),
            "result": row.get("match_result").cloned().unwrap_or(serde_json::Value::Null),
            "souls_k": souls,
            "mode": row.get("match_mode").cloned().unwrap_or(serde_json::Value::Null),
            "cached": app.cache.is_complete_sync(id),
        }));
    }
    json_response(json!({ "account": me, "rows": out, "why": "" }))
}

#[derive(Deserialize)]
struct WarmArgs {
    /// How many of the newest matches to want. Clamped to the budget, never trusted as a disk plan.
    n: Option<usize>,
    /// Also fetch each match's demo set — a provider job each, so it is a separate ask and never the default.
    #[serde(default)]
    demos: bool,
    you: Option<u64>,
}

/// `GET /warm?n=30` — keep the newest matches of this account on disk, so opening any of them needs no request.
///
/// The owner's words: "let me check its matches online and download the last 30 locally if it isn't that big, otherwise
/// 15". So the count is chosen against the disk (see `warm_count`) and the answer says which count it was, and why.
async fn warm(State(app): State<Shared>, Query(args): Query<WarmArgs>) -> Response {
    if let Some(you) = args.you {
        app.learn_account(you).await;
    }
    let want = args.n.unwrap_or(crate::pipeline::WARM_COUNT).clamp(1, 50);
    let done = app.warm(want, args.demos).await;
    json_response(json!({
        "account": done.account,
        "history_rows": done.rows,
        "count": done.count,
        "why": done.why,
        "wrote": done.wrote,
        "held": done.held,
        "skipped": done.skipped,
        "demoed": done.demoed,
        "demo_failed": done.demo_failed,
    }))
}

#[derive(Deserialize)]
struct PrefetchArgs {
    ids: Option<String>,
}#[derive(Deserialize)]
struct PlayersArgs {
    ids: Option<String>,
}

/// Names for the `account_id`s on a board: `{"names": {"123": "Someone"}, "missing": [456], "why": ""}`.
///
/// Cheap by construction: the store answers everything it knows, and whatever is left goes to the provider
/// as **one** batched request. Names are cosmetic, so this route is never on the load path — the page asks
/// when it has something to draw — and while the quota gate is shut it answers from the store with
/// `why: "quota"` and asks nothing at all. Nothing is invented: an id the provider does not know comes back
/// in `missing` as its own number.
async fn players(State(app): State<Shared>, Query(args): Query<PlayersArgs>) -> Response {
    let raw = args.ids.unwrap_or_default();
    let ids: Vec<u64> = raw
        .split(',')
        .filter_map(|id| id.trim().parse::<u64>().ok())
        .collect();
    if ids.is_empty() {
        return (StatusCode::BAD_REQUEST, "ids=<csv of account ids> is required").into_response();
    }
    let found = app.names(&ids).await;
    let mut names = serde_json::Map::new();
    for (id, name) in found.names {
        names.insert(id.to_string(), json!(name));
    }
    json_response(json!({
        "names": names,
        "missing": found.missing,
        "why": found.why,
    }))
}

async fn asset(State(app): State<Shared>, Path(name): Path<String>) -> Response {
    let Some(stem) = name.strip_suffix(".json") else {
        return (StatusCode::BAD_REQUEST, "asset names are <name>.json").into_response();
    };
    match app.asset(stem).await {
        Some(bytes) => ([("content-type", "application/json")], bytes).into_response(),
        None => (
            StatusCode::BAD_GATEWAY,
            "not cached, and the provider did not answer for it",
        )
            .into_response(),
    }
}

#[derive(Deserialize)]
struct ImgArgs {
    u: String,
}

/// `GET /img?u=<https url>` — the panel's art, served from loopback.
///
/// WHY THIS EXISTS. Every number, name and stat on the page arrives from this helper over 127.0.0.1, and they all
/// render. Every hero portrait, item icon and ability glyph is an `<img>` pointing at the provider's asset bucket on
/// the open internet, and on the game's own CEF none of them draw — the boxes are empty, measured on the owner's screen
/// at 19:11 (`.av` boxes and build slots, no art, while the board and the band were perfect). So the art is fetched
/// here, kept on disk, and served over the same loopback the rest of the page already uses: one origin, no mixed
/// content, and a second open of the same match costs nothing.
///
/// The host is a closed list, checked before any socket: this route must never become a proxy for whatever URL a page
/// invents.
const IMG_HOSTS: [&str; 4] = [
    "https://assets-bucket.deadlock-api.com/",
    "https://avatars.akamai.steamstatic.com/",
    "https://avatars.steamstatic.com/",
    "https://community.cloudflare.steamstatic.com/",
];

async fn image(State(app): State<Shared>, Query(args): Query<ImgArgs>) -> Response {
    if !IMG_HOSTS.iter().any(|host| args.u.starts_with(host)) {
        return (StatusCode::BAD_REQUEST, "that host is not served here").into_response();
    }
    match app.image(&args.u).await {
        Some((kind, bytes)) => (
            [(header::CONTENT_TYPE, HeaderValue::from_static(kind))],
            bytes,
        )
            .into_response(),
        None => (StatusCode::BAD_GATEWAY, "could not fetch that image").into_response(),
    }
}

fn json_response(doc: serde_json::Value) -> Response {
    (
        [("content-type", "application/json")],
        serde_json::to_vec(&doc).unwrap_or_default(),
    )
        .into_response()
}
