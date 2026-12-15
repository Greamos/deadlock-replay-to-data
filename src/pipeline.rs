//! One match, one pipeline. `/seen` returns immediately and the work happens in the background, so
//! the pak's notification costs the game nothing while the user is still reading the scoreboard.

use crate::cache::{now, Cache};
use crate::localdemo;
use crate::queries;
use crate::salts::{Salts, Sources};
use crate::upstream::{UpErr, Upstream};
use crate::valve::Valve;
use serde_json::{json, Value};
use std::collections::HashSet;
use std::panic::AssertUnwindSafe;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const POLL_EVERY: Duration = Duration::from_secs(2);
const POLL_LIMIT: usize = 300; // 10 minutes, inside the provider's own job cap
const RESUBMITS: usize = 2; // plan rejections only (a family the demo's schema refuses), never a 429

/// What a demo set cost, as far as this helper can know it. `None` is a fact and not a zero: a provider set
/// was not parsed here, so its row count is not this process's to claim.
#[derive(Debug, Default, Clone, Copy)]
struct DemoCost {
    rows: Option<usize>,
    /// What the demo weighed after decompression — the number `replay{bytes}` reports the other half of.
    decoded_bytes: Option<u64>,
    decompress_ms: Option<u128>,
    parse_ms: Option<u128>,
}

pub struct App {
    pub cache: Cache,
    pub up: Upstream,
    /// Valve's replay host, read directly for the metadata document.
    pub valve: Valve,
    /// The salts that make a replay-host URL, from the ingest ledger and Steam's httpcache.
    pub salts: Salts,
    inflight: Mutex<HashSet<u64>>,
    /// One pipeline at a time, process-wide. The quota is per IP and there are three requests an hour, so
    /// a second match cannot make progress any faster — it can only spend the window the first one needs.
    /// Measured: two matches alternating requests is what took `requests` to 20 with `remaining` at 0.
    running: AtomicBool,
    /// Announcements waiting for a window, oldest first. Read from the back, because the match a user wants
    /// is the one just announced: four games in a row are announced in the order they were played, and the
    /// last of them is the one still on screen.
    pending: Mutex<Vec<u64>>,
    /// The tile the pointer was last seen on, as the pak's `/cursor` reported it. See `claim_click`.
    spot: Mutex<Option<crate::fingerprint::Spot>>,
    /// Whose history this is. Learned from the pak (`&you=`), else inferred from the cached matches, and written to
    /// `account.json` so a helper that starts before the game already knows whose matches to warm.
    me: Mutex<Option<u64>>,
    /// When the last warm pass ran, epoch seconds; 0 means "never", which is what makes a fresh account warm itself.
    warmed_at: Mutex<u64>,
}

/// How many announcements are remembered. A picker can walk a long history, and the queue exists for the
/// handful that arrive together, not as a library of everything the pak has ever mentioned.
const PENDING_MAX: usize = 16;

/// How often the pull schedule is looked at. Measured against the slots themselves (minutes), a quarter minute
/// of lateness is noise — and a tick with nothing due is a directory read of `state.json` files.
const PULL_TICK: Duration = Duration::from_secs(15);

/// A name is kept for a week. It changes rarely, and a board that shows a stale name is a smaller problem
/// than a cosmetic lookup spending a window that a match needs.
const NAMES_TTL: u64 = 7 * 24 * 3600;

/// How long the provider's copy of an account's history is believed. Half an hour: long enough that walking a picker
/// costs one request, short enough that a match just played shows up on the next tile the person points at.
const HISTORY_TTL: u64 = 30 * 60;

/// How many of the newest matches the warm pass tries to hold, and the disk it may spend doing it.
///
/// Measured on this machine: a match's document is 1.8 MB and its demo index 0.2 MB, so 30 matches are ~55 MB.
/// `WARM_MB` is the ceiling the count is chosen against — 30 when it fits, 15 when it does not, 5 when neither does.
pub const WARM_COUNT: usize = 30;
const WARM_MB: u64 = 150;
/// A warm pass every half hour, and a look at the clock every minute: warming is a background courtesy, never a loop.
const WARM_EVERY: u64 = 30 * 60;
const WARM_TICK: Duration = Duration::from_secs(60);

/// What `/claim` answered: the match the tile named, or the reason there is none.
pub struct Claimed {
    pub id: Option<u64>,
    pub why: String,
    /// The tile as it was described in the log, so a person reading `curl` sees what was resolved.
    pub spot: String,
}

/// What one warm pass did, in the words `/warm` answers with.
#[derive(Default)]
pub struct Warm {
    pub account: Option<u64>,
    pub rows: usize,
    pub count: usize,
    pub why: String,
    /// Matches whose document was written this pass.
    pub wrote: Vec<u64>,
    /// Matches whose document was already here.
    pub held: usize,
    /// Matches the free sources could not name: no salt on this machine, or aged out of Valve's retention.
    pub skipped: usize,
    /// Demo sets fetched this pass, and how many the provider refused. Only ever non-empty for a `demos` pass.
    pub demoed: Vec<u64>,
    pub demo_failed: usize,
}

/// The most ids one `/players` call will ask the provider about. A board has twelve seats; the cap is
/// there so a caller cannot turn one request into a URL long enough to be refused for its length.
const NAMES_MAX: usize = 100;

/// How long "the provider does not know this account" is believed. Its own expiry, shorter than a name's,
/// because without one an unknown id is asked about on every call — a request per page poll against a
/// three-an-hour quota. A day is a choice, not a measurement: an account the provider has not indexed yet
/// is worth asking about again, and a board refreshing once a page is worth protecting.
const NAMES_MISS_TTL: u64 = 24 * 3600;

/// The answer `/players` gives: who we know, who we do not, and why.
/// What one prefetch did, in the words `/prefetch` answers with.
///
/// `wrote` is the point of it: a document on disk is a match whose board opens with no request at all. `held` is a
/// match that was already there, and `skipped` one the free sources could not name — no salt on this machine, or a
/// replay Valve has already aged out. Nothing here spends a provider request, so there is no refusal to report.
#[derive(Default)]
pub struct Prefetched {
    pub asked: usize,
    pub wrote: Vec<u64>,
    pub held: Vec<u64>,
    /// Ids the free sources could not name: no salt on this machine, or aged out of Valve's retention.
    pub skipped: usize,
    /// The last failure in words, when something went wrong that was not a plain miss.
    pub why: String,
}

/// The most ids one prefetch takes. The provider caps `match_ids` itself; fifty documents is also about as much
/// as is worth holding in one request when the response is a megabyte each.
pub const PREFETCH_MAX: usize = 50;

pub struct Names {
    pub names: Vec<(u64, String)>,
    pub missing: Vec<u64>,
    /// "" when every id is answered; otherwise what stopped the rest: "quota", "too many", or the
    /// provider's own error.
    pub why: String,
}

/// Why `/seen` did or did not start work. The route answers on this, so it can say "waiting" only when it
/// really is waiting for the provider's window and never for any other reason.
#[derive(Debug, PartialEq, Eq)]
pub enum Kicked {
    /// A run was spawned for this match.
    Started,
    /// This match already has a run in flight.
    AlreadyFetching,
    /// Nothing started: the quota gate is closed, and this process may make no request of any kind.
    Gated,
    /// Nothing started: another match holds the window.
    Busy,
    /// Nothing started: the match is complete on disk and `force` was not asked for.
    Cached,
}

/// The newest match this helper knows of, and how it knows. The page asks this when the post-game screen
/// gives it no id: the pak still announced the match, so the answer is usually "the one you just played".
pub struct Recent {
    pub id: Option<u64>,
    /// The winning source's own timestamp, epoch seconds.
    pub at: u64,
    /// The helper's state for that id, "unknown" when it has none.
    pub state: String,
    /// `announced` (a `state.json` the pak's trigger wrote), `ledger` (the ingest service's own record) or
    /// `replay` (a file in the replay directory).
    pub source: &'static str,
    pub cached: bool,
}

impl Recent {
    fn nothing() -> Self {
        Self {
            id: None,
            at: 0,
            state: String::new(),
            source: "",
            cached: false,
        }
    }
}

/// Pick the newest of the three kinds of evidence. Every one of them is a timestamp this machine wrote, so
/// the newest wins — and equality is broken in the order they are worth believing: the pak's own trigger,
/// then the ingest service, then a file in a directory.
pub fn newest_evidence(
    announced: Option<(u64, u64)>,
    ledger: Option<(u64, u64)>,
    replay: Option<(u64, u64)>,
) -> Option<(u64, u64, &'static str)> {
    let candidates = [
        announced.map(|(id, at)| (id, at, "announced")),
        ledger.map(|(id, at)| (id, at, "ledger")),
        replay.map(|(id, at)| (id, at, "replay")),
    ];
    let mut best: Option<(u64, u64, &'static str)> = None;
    for candidate in candidates.into_iter().flatten() {
        // `>=` on the later candidate would flip the tie-break, so the comparison is strict and the array
        // above is already in precedence order.
        if best.map(|(_, at, _)| candidate.1 > at).unwrap_or(true) {
            best = Some(candidate);
        }
    }
    best
}

pub type Shared = Arc<App>;

/// The account id an earlier run wrote down, if any. A hint, never a requirement: `/cursor` and the cached matches
/// can both teach it, and neither survives a restart on its own.
fn read_account(root: &Path) -> Option<u64> {
    let text = std::fs::read_to_string(root.join("account.json")).ok()?;
    let doc: Value = serde_json::from_str(&text).ok()?;
    doc.get("account_id").and_then(Value::as_u64)
}

impl App {
    /// The app a running helper is: the user's store, the real provider, Valve's replay host, and the
    /// salt ledger and httpcache on this machine.
    pub async fn new() -> anyhow::Result<Shared> {
        Ok(Self::over_all(
            Cache::open().await?,
            Upstream::new(),
            Valve::new(),
            Salts::new(Sources::default_paths()),
        ))
    }

    /// The same app over a store the caller chose, and nothing local: no salt index, no replay host.
    ///
    /// That is not a test-only shape — it is what a machine without the ingest is, and it is the
    /// fallback discipline in one line: every match goes to the provider exactly as before. `/seen` and
    /// `/status` read the store and nothing else, so a test can point one at a scratch directory — and
    /// two tests can each have their own, which a process-wide `POSTSTATS_LOCAL_DIR` cannot give them.
    pub async fn with_cache(cache: Cache) -> anyhow::Result<Shared> {
        Ok(Self::over(cache, Upstream::new()))
    }

    /// An app over a store and a client the caller chose: how a test stands a stubbed provider on
    /// loopback, since the gate can only be exercised by being refused. Local sources are empty.
    pub fn over(cache: Cache, up: Upstream) -> Shared {
        Self::over_all(cache, up, Valve::new(), Salts::new(Sources::none()))
    }

    /// Every part chosen by the caller: the shape a test needs to stand a stub in front of both
    /// upstreams and hand the index a synthetic ledger.
    pub fn over_all(cache: Cache, up: Upstream, valve: Valve, salts: Salts) -> Shared {
        // The key: the environment if it names one, else the line in the store. Attached inside `Upstream`, only
        // ever to the provider's own origin.
        let up = up.keyed(cache.read_api_key());
        // Read before the store is moved into the app, and only as a hint: an id that was written down by an earlier
        // run saves the first warm pass a match of guesswork.
        let known_account = read_account(&cache.root);
        Arc::new(Self {
            // The gate belongs to the store: a restart reads back a window that is still shut.
            up: up.persisting(cache.quota_path()),
            cache,
            valve,
            salts,
            inflight: Mutex::new(HashSet::new()),
            running: AtomicBool::new(false),
            pending: Mutex::new(Vec::new()),
            spot: Mutex::new(None),
            me: Mutex::new(known_account),
            warmed_at: Mutex::new(0),
        })
    }

    /// One image from the provider's asset bucket, on disk after the first ask.
    ///
    /// The name on disk is a hash of the URL, so a second request for the same portrait is one file read, and the file
    /// name is safe whatever the URL was. The content type comes from the URL's extension, which is the only thing the
    /// bucket publishes that this needs.
    pub async fn image(&self, url: &str) -> Option<(&'static str, Vec<u8>)> {
        let kind = if url.ends_with(".png") {
            "image/png"
        } else if url.ends_with(".webp") {
            "image/webp"
        } else if url.ends_with(".jpg") || url.ends_with(".jpeg") {
            "image/jpeg"
        } else if url.ends_with(".svg") {
            "image/svg+xml"
        } else {
            "application/octet-stream"
        };
        let mut hash: u64 = 5381;
        for byte in url.as_bytes() {
            hash = hash.wrapping_mul(33) ^ u64::from(*byte);
        }
        let path = self
            .cache
            .root
            .join("assets")
            .join("img")
            .join(format!("{hash:016x}.bin"));
        if let Ok(bytes) = tokio::fs::read(&path).await {
            if !bytes.is_empty() {
                return Some((kind, bytes));
            }
        }
        match self.up.raw(url).await {
            Ok(bytes) => {
                if let Some(parent) = path.parent() {
                    let _ = tokio::fs::create_dir_all(parent).await;
                }
                if let Err(e) = self.cache.write_atomic(&path, &bytes).await {
                    eprintln!("[2dpsl] image: could not keep {url}: {e}");
                }
                Some((kind, bytes))
            }
            Err(e) => {
                eprintln!("[2dpsl] image: {url}: {e}");
                None
            }
        }
    }

    /// The map art, the hero table and the item table: not per match, so fetched once and served for ever. Without
    /// these a cached match still has no map to draw, which is why offline needs them as much as the metadata.
    pub async fn asset(&self, name: &str) -> Option<Vec<u8>> {        if !matches!(name, "map" | "heroes" | "items") {
            return None;
        }
        let path = self.cache.asset_path(name);
        if let Ok(bytes) = tokio::fs::read(&path).await {
            return Some(bytes);
        }
        let url = format!("{}/assets/{name}", self.up.base());
        match self.up.bytes(&url).await {
            Ok(bytes) => {
                eprintln!("[2dpsl] asset {name}: {} B", bytes.len());
                if let Err(e) = self.cache.write_atomic(&path, &bytes).await {
                    eprintln!("[2dpsl] asset {name}: could not cache: {e}");
                }
                Some(bytes)
            }
            Err(e) => {
                eprintln!("[2dpsl] asset {name}: {e}");
                None
            }
        }
    }

    /// The newest match this helper knows of. A lookup over the store and two read-only files: no provider
    /// request, no quota, and nothing invented — when there is no evidence the answer is "nothing known".
    pub async fn recent(&self) -> Recent {
        // A CLICK OUTRANKS EVERY SIGHTING. If somebody pointed at a match in the last ten minutes, that is what this
        // page is being opened for, whatever the helper's own records say about who saw what first.
        if let Some((id, at)) = newest_click(&self.cache) {
            let state = self
                .cache
                .read_json(&self.cache.state_path(id))
                .await
                .and_then(|doc| doc.get("state").and_then(|v| v.as_str()).map(str::to_string))
                .unwrap_or_else(|| "unknown".to_string());
            return Recent {
                id: Some(id),
                at,
                state,
                source: "click",
                cached: self.cache.is_complete_sync(id),
            };
        }
        let announced = newest_state(&self.cache);
        let ledger = self.salts.sources().ledger.as_ref().and_then(|path| newest_ledger(path));
        let replay = newest_replay(&self.cache.replay_dir());
        let Some((id, at, source)) = newest_evidence(announced, ledger, replay) else {
            return Recent::nothing();
        };
        let state = self
            .cache
            .read_json(&self.cache.state_path(id))
            .await
            .and_then(|doc| {
                doc.get("state")
                    .and_then(|v| v.as_str())
                    .map(str::to_string)
            })
            .unwrap_or_else(|| "unknown".to_string());
        let cached = self.cache.is_complete_sync(id);
        Recent {
            id: Some(id),
            at,
            state,
            source,
            cached,
        }
    }

    /// Record a match id the HUD announced. Nothing is fetched: mid-match the provider has not ingested the
    /// match and Valve has not published its replay, so a fetch now is 404s. Returns `noted_at` and whether a
    /// pull schedule is armed — false when the match is already in the store, in which case nothing is queued.
    ///
    /// `from` is where the caller says the id came from (`hud`, `click`, `list`, `state`): it is bookkeeping
    /// about provenance and changes nothing here, since a note is a note whichever way the id arrived.
    pub async fn note(self: &Arc<Self>, id: u64, from: &str) -> anyhow::Result<(u64, bool)> {
        let at = now();
        let armed = self.cache.note(id, at, from).await?;
        // A match whose bytes are already on this disk is fetched now, not at the first slot. Tier 1 of the
        // sources is Steam's own cache of the game's request, and the client writes that within seconds of a
        // match ending — so the three-minute wait exists for the case where nothing local can answer, and
        // asking here costs nothing when something can. Measured: match 153371241 produced 968201 B from
        // `local-cache` with no socket opened.
        if self.local_possible(id) && self.kick(id, false) == Kicked::Started {
            eprintln!("[2dpsl] match {id}: on this disk already, fetching now");
        }
        Ok((at, armed))
    }

    /// One tick of the deferred pull: the newest noted match whose next slot has come, pulled through the
    /// ordinary pipeline. `None` when nothing is due, when the quota gate is shut (a gated attempt is skipped,
    /// not queued, and the schedule keeps its shape), or when another pull already holds the window.
    /// A SHUT WINDOW IS NOT A REASON TO SKIP A MATCH THIS MACHINE CAN FINISH ON ITS OWN.
    ///
    /// It used to be: the gate was read before the match was even named, so a scheduled pull for a match whose salt the
    /// ingest had *just* fetched was dropped — and the owner's own game sat unopened for forty minutes while the board
    /// showed "no source". Measured 2026-12-14 21:30: match 154386020, `noted_at` 21:12, the salt in the ledger at
    /// 21:31, the provider's 2-an-hour window shut, and every pull skipped. A hand `/seen` with the salt present fetched
    /// the document in twelve seconds from Valve's replay host, `metadata_source: local-salt`, no quota.
    ///
    /// So the question is asked per match and in the right order: name the match that is due, then decide whether it can
    /// be fetched — the free sources first, the provider only when the window is open.
    pub async fn pull_due(self: &Arc<Self>) -> Option<u64> {
        let id = self.due_pull().await?;
        if self.up.gated() && !self.local_possible(id) {
            return None;
        }
        match self.kick(id, true) {
            Kicked::Started => Some(id),
            _ => None,
        }
    }

    /// Start the ticker that turns the schedule in `state.json` into fetches. Called by the binary; a test
    /// drives [`App::pull_due`] itself, so no background task races it.
    pub fn start_pulls(self: &Arc<Self>) {
        let app = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(PULL_TICK).await;
                app.pull_due().await;
            }
        });
    }

    /// The newest match with a pull due, newest announcement first — the same rule the queue uses.
    async fn due_pull(&self) -> Option<u64> {
        let mut best: Option<(u64, u64)> = None;
        for id in self.cache.match_ids() {
            let Some(doc) = self.cache.state_doc(id).await else {
                continue;
            };
            let state = doc.get("state").and_then(Value::as_str).unwrap_or("");
            // Finished work is not a candidate. `no-demo` *is* one: on a noted match it means "not published
            // yet", which is what the remaining slots are for. The schedule decides, not the last answer.
            if state == "ready" || self.cache.is_complete_sync(id) {
                continue;
            }
            let next = doc.get("next_pull_at").and_then(Value::as_u64).unwrap_or(0);
            if next == 0 || next > now() {
                continue;
            }
            let noted = doc.get("noted_at").and_then(Value::as_u64).unwrap_or(0);
            if best.map(|(_, at)| noted > at).unwrap_or(true) {
                best = Some((id, noted));
            }
        }
        best.map(|(id, _)| id)
    }

    /// After a run of a noted match: clear the schedule on success or on a final answer, keep it on a refusal
    /// (nothing was spent), and otherwise move to the next slot. Spending the last slot ends the schedule.
    async fn after_pull(&self, id: u64, outcome: &str) {
        let Some(doc) = self.cache.state_doc(id).await else {
            return;
        };
        let Some(noted_at) = doc.get("noted_at").and_then(Value::as_u64) else {
            return;
        };
        // Success ends the schedule, and so does a match the helper cannot even see.
        //
        // `no-demo` deliberately does NOT end it. The brief listed it as final and also required the first
        // pull to schedule the next slot; those cannot both hold, because the first pull of a match that
        // ended three minutes ago is a 404 — that is what "not published yet" looks like from here. So a
        // 404 spends a slot and the schedule's own exhaustion ends it, which leaves the last state on disk as
        // `no-demo` for the page to show. The cost is bounded: five attempts, then nothing.
        if outcome == "ready" || outcome == "absent" || self.cache.is_complete_sync(id) {
            self.cache.set_schedule(id, doc.get("pulls").and_then(Value::as_u64).unwrap_or(0), None).await;
            return;
        }
        if outcome == "rate-limited" {
            // Skipped, not spent: the slot is still the one to try, so the schedule keeps its shape.
            return;
        }
        let pulls = doc.get("pulls").and_then(Value::as_u64).unwrap_or(0) + 1;
        let next = crate::cache::next_slot(noted_at, pulls as usize);
        self.cache.set_schedule(id, pulls, next).await;
        if next.is_none() {
            eprintln!("[2dpsl] match {id}: the pull schedule is spent ({} attempts)", pulls);
        }
    }

    /// Names for a board: everything the store knows, then one batched request for the rest.
    ///
    /// Deliberately not part of `run()`: names are cosmetic, so a match loads whether or not this ever
    /// happens, and a refused name lookup can never touch the load path. The page asks when it has
    /// something to draw.
    pub async fn names(&self, ids: &[u64]) -> Names {
        let mut wanted: Vec<u64> = Vec::new();
        for id in ids {
            if !wanted.contains(id) {
                wanted.push(*id);
            }
        }
        let mut doc = self
            .cache
            .read_json(&self.cache.players_path())
            .await
            .unwrap_or_else(|| json!({}));
        if !doc.is_object() {
            // A hand-edited or half-written file is a cache miss, not a reason for the route to panic.
            doc = json!({});
        }

        let mut names: Vec<(u64, String)> = Vec::new();
        let mut stale: Vec<u64> = Vec::new();
        let fresh_until = now().saturating_sub(NAMES_TTL);
        for id in &wanted {
            let entry = doc.get(id.to_string());
            let name = entry
                .and_then(|e| e.get("personaname"))
                .and_then(|v| v.as_str())
                .map(str::to_string);
            let fetched_at = entry
                .and_then(|e| e.get("fetched_at"))
                .and_then(|v| v.as_u64())
                .unwrap_or(0);
            let known_missing = entry
                .and_then(|e| e.get("missing"))
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            match name {
                // A stale name is still a name: it goes in the answer *and* on the list to refresh, so a
                // caller sees a name it may have outgrown rather than an id.
                Some(name) if fetched_at >= fresh_until => names.push((*id, name)),
                Some(name) => {
                    names.push((*id, name));
                    stale.push(*id);
                }
                // Recently answered with "no such account": asking again would spend the window to learn
                // what we already know, and the id stays in `missing` either way.
                None if known_missing && fetched_at >= now().saturating_sub(NAMES_MISS_TTL) => {}
                None => stale.push(*id),
            }
        }

        let mut why = String::new();
        if stale.len() > NAMES_MAX {
            // More ids than one request may carry: answer what fits, and say why the rest are missing.
            stale.truncate(NAMES_MAX);
            why = "too many".to_string();
        }
        if !stale.is_empty() && why.is_empty() {
            if self.up.gated() {
                // No request of any kind while the gate is shut; the cached names above are the answer.
                why = "quota".to_string();
            } else {
                match self.up.players(&stale).await {
                    Ok(profiles) => {
                        let at = now();
                        // The question was asked and the answer did not include these ids: record that, so
                        // the next call asks about the board and not about the same absent account again.
                        for id in &stale {
                            if !profiles.iter().any(|p| p.account_id == *id) {
                                doc[id.to_string()] = json!({ "missing": true, "fetched_at": at });
                            }
                        }
                        for profile in &profiles {
                            let key = profile.account_id.to_string();
                            let mut entry = json!({
                                "personaname": profile.personaname,
                                "fetched_at": at,
                            });
                            if let Some(avatar) = &profile.avatar {
                                entry["avatar"] = json!(avatar);
                            }
                            doc[&key] = entry;
                            if let Some(slot) = names.iter_mut().find(|(id, _)| *id == profile.account_id) {
                                slot.1 = profile.personaname.clone();
                            } else {
                                names.push((profile.account_id, profile.personaname.clone()));
                            }
                        }
                        if let Err(e) = self.cache.write_json(&self.cache.players_path(), &doc).await {
                            eprintln!("[2dpsl] players: could not cache names: {e}");
                        }
                    }
                    Err(UpErr::RateLimited(q)) => {
                        eprintln!("[2dpsl] players: {}", q.describe());
                        why = "quota".to_string();
                    }
                    Err(e) => {
                        eprintln!("[2dpsl] players: {e}");
                        why = e.to_string();
                    }
                }
            }
        }

        // Whatever is still unanswered keeps its numeric id: a name the provider did not give is not a
        // name this helper invents.
        let missing: Vec<u64> = wanted
            .iter()
            .copied()
            .filter(|id| !names.iter().any(|(known, _)| known == id))
            .collect();
        names.sort_by_key(|(id, _)| *id);
        Names { names, missing, why }
    }

    /// Idempotent, non-blocking, and safe to call from a request handler. The match is remembered whether or
    /// not it can start now, and the run that starts is the newest one waiting.
    /// Fetch many matches' documents in one provider request.
    ///
    /// FROM THE FREE SOURCES, ONE MATCH AT A TIME. This used to call the provider's batch route and store what came
    /// back, which never worked: that route answers a *summary* — `match_id`, `start_time`, `duration_s`, badges and
    /// banned heroes, with no players — so the shape check below refused every document it received and the route
    /// wrote nothing while reporting a failure per id. Measured 2026-12-14 on the owner's own history:
    /// `{"asked":30,"wrote":0,"held":15,"failed":"match 152539188: the batch document is not the page's shape"}`. A
    /// summary cannot draw a board, so the batch is not a source for this.
    ///
    /// What can name a whole document without spending a provider request: Steam's own cached body, then Valve's replay
    /// host behind a salt the ingest ledger already fetched. That is the same path [`App::warm`] uses, so a prefetch of
    /// a reader's last twenty matches is free and leaves their boards instant.
    pub async fn prefetch(&self, ids: &[u64]) -> Prefetched {
        let mut asked: Vec<u64> = Vec::new();
        for id in ids {
            if !asked.contains(id) {
                asked.push(*id);
            }
        }
        asked.truncate(PREFETCH_MAX);
        let mut out = Prefetched {
            asked: asked.len(),
            ..Prefetched::default()
        };
        for id in &asked {
            match self.warm_metadata(*id).await {
                Ok("held") => out.held.push(*id),
                Ok("wrote") => out.wrote.push(*id),
                Ok(_) => out.skipped += 1,
                Err(e) => {
                    out.skipped += 1;
                    out.why = format!("match {id}: {e}");
                }
            }
        }
        out
    }

    /* ------------------------------------------------ the tile somebody pointed at ---------------------------------
       The game's own match-history tiles carry no id and no handler (docs/HANDOFF_CLICK.md §3), so the press that
       opens a match from that page cannot be read anywhere in the game. Two facts survive it, and this half of the
       helper puts them together:

         * the pak can see WHICH TILE the pointer is on, and says so on `/cursor` with the tile's own text;
         * the tile's text names the match — `(duration, souls)` out of this account's history (fingerprint.rs).

       A pointer over a tile is not a press, so `/cursor` never claims anything. `/claim` is the press: the pak sends
       it the moment its post-game page opens with no id, which is exactly the throttled case that used to show
       Valve's retry card. */

    /// The tile the pointer was last seen on. Memory only: it is a statement about a screen, and a restart means that
    /// screen is gone.
    pub fn see_spot(&self, spot: crate::fingerprint::Spot) {
        *self.spot.lock().expect("spot lock") = Some(spot);
    }

    /// A match the ENGINE named — `CitadelShowMatchDetails`, which it dispatches with the id to every Panorama context
    /// when a match's details are asked for. No tile, no pointer, no resolution: the id is the game's own answer to the
    /// press, so it is recorded as the click it was.
    pub async fn claim_id(self: &Arc<Self>, id: u64) -> Claimed {
        match self.note(id, "click").await {
            Ok(_) => {
                eprintln!("[2dpsl] click: the engine named match {id}");
                Claimed {
                    id: Some(id),
                    why: String::new(),
                    spot: "the engine's own CitadelShowMatchDetails".into(),
                }
            }
            Err(e) => Claimed {
                id: None,
                why: format!("the engine named {id} but it could not be recorded: {e}"),
                spot: "the engine's own CitadelShowMatchDetails".into(),
            },
        }
    }

    /// A page opened with no id. Resolve the tile the pointer was on, and record it as the click it was.
    ///
    /// The pair is looked up in the local table first — this machine's own cache names a match with no request at all.
    /// Only when that misses is the provider's copy of the history read, and only when *that* is stale is it fetched;
    /// a press is worth one ClickHouse-budget request, and it is not the Steam bucket a match's own details come from.
    pub async fn claim_click(self: &Arc<Self>) -> Claimed {
        let Some(spot) = self.spot.lock().expect("spot lock").take() else {
            return Claimed {
                id: None,
                why: "no tile was under the pointer when this page opened".into(),
                spot: String::new(),
            };
        };
        let said = spot.describe();
        if !spot.usable() {
            return Claimed {
                id: None,
                why: "the tile the pointer was on prints no duration or souls".into(),
                spot: said,
            };
        }
        let me = self.account().await;
        let mut rows = self.history(me, false).await;
        let mut hit = crate::fingerprint::table(&self.cache.root, &rows, me).resolve(&spot);
        if hit == crate::fingerprint::Hit::None && me.is_some() {
            // Nothing local names this tile: ask the provider for the account's own history, once.
            rows = self.history(me, true).await;
            hit = crate::fingerprint::table(&self.cache.root, &rows, me).resolve(&spot);
        }
        match hit {
            crate::fingerprint::Hit::One(id) => {
                if let Err(e) = self.note(id, "click").await {
                    return Claimed {
                        id: None,
                        why: format!("resolved {id} but could not record it: {e}"),
                        spot: said,
                    };
                }
                eprintln!("[2dpsl] click: {said} -> match {id}");
                Claimed {
                    id: Some(id),
                    why: String::new(),
                    spot: said,
                }
            }
            crate::fingerprint::Hit::Many(ids) => Claimed {
                id: None,
                why: format!(
                    "{} matches print this tile: {}",
                    ids.len(),
                    ids.iter().map(u64::to_string).collect::<Vec<_>>().join(", ")
                ),
                spot: said,
            },
            crate::fingerprint::Hit::None => Claimed {
                id: None,
                why: "nothing in this account's history prints this tile".into(),
                spot: said,
            },
        }
    }

    /// Whose history this is: the id the pak named, else what the cached matches agree on.
    ///
    /// The pak sends `Game.GetLocalPlayerInfo().player_steam_id`; `fingerprint::account_from_steam` turns it into the
    /// account id the provider's rows carry. When no pak has said anything yet, the cache answers for itself: the
    /// account in the most cached matches is the person who played them, which is how 417558716 was found on this
    /// machine (16 of 19 matches) before any of this existed.
    pub async fn account(&self) -> Option<u64> {
        if let Some(me) = *self.me.lock().expect("me lock") {
            return Some(me);
        }
        let mut counts: std::collections::HashMap<u64, usize> = std::collections::HashMap::new();
        for id in self.cache.match_ids() {
            let Ok(text) = tokio::fs::read_to_string(self.cache.metadata_path(id)).await else {
                continue;
            };
            let Ok(doc) = serde_json::from_str::<Value>(&text) else {
                continue;
            };
            let info = doc.get("match_info").unwrap_or(&doc);
            let Some(players) = info.get("players").and_then(Value::as_array) else {
                continue;
            };
            for player in players {
                if let Some(account) = player.get("account_id").and_then(Value::as_u64) {
                    *counts.entry(account).or_insert(0) += 1;
                }
            }
        }
        let best = counts.into_iter().max_by_key(|(_, count)| *count);
        if let Some((account, count)) = best {
            if count >= 2 {
                self.learn_account(account).await;
                return Some(account);
            }
        }
        None
    }

    /// Remember whose history this is, and write it down: a helper that starts before the game should not have to wait
    /// for a match to be played to know whose matches to warm.
    pub async fn learn_account(&self, raw: u64) {
        let account = crate::fingerprint::account_from_steam(raw);
        if account == 0 {
            return;
        }
        let changed = {
            let mut held = self.me.lock().expect("me lock");
            if *held == Some(account) {
                false
            } else {
                *held = Some(account);
                true
            }
        };
        if !changed {
            return;
        }
        let path = self.cache.root.join("account.json");
        let doc = json!({ "account_id": account, "learned_at": now() });
        if let Err(e) = self.cache.write_json(&path, &doc).await {
            eprintln!("[2dpsl] account {account}: could not write account.json: {e}");
        }
        // A new account is a new history to warm: the pass that ran for nobody is worth running again.
        *self.warmed_at.lock().expect("warm lock") = 0;
        eprintln!("[2dpsl] account: {account} (this history is now the one to warm)");
    }

    /// The provider's copy of this account's match history, from disk when it is recent enough.
    ///
    /// `allow_fetch` is the caller's decision because a request here is a request: a page walking a picker reads what
    /// is on disk, while a press on a tile nobody has opened is worth asking for the whole list.
    pub async fn history(&self, me: Option<u64>, allow_fetch: bool) -> Vec<Value> {
        let Some(me) = me else {
            return Vec::new();
        };
        let path = self.cache.root.join("history").join(format!("{me}.json"));
        let mut held: Option<Value> = None;
        if let Ok(text) = tokio::fs::read_to_string(&path).await {
            if let Ok(doc) = serde_json::from_str::<Value>(&text) {
                held = Some(doc);
            }
        }
        let fetched_at = held
            .as_ref()
            .and_then(|doc| doc.get("fetched_at").and_then(Value::as_u64))
            .unwrap_or(0);
        let rows_of = |doc: &Value| {
            doc.get("rows")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default()
        };
        if let Some(doc) = held.as_ref() {
            if now().saturating_sub(fetched_at) < HISTORY_TTL {
                return rows_of(doc);
            }
        }
        if !allow_fetch {
            return held.as_ref().map(rows_of).unwrap_or_default();
        }
        match self.up.history(me).await {
            Ok(rows) => {
                eprintln!("[2dpsl] history: {} rows for account {me}", rows.len());
                let doc = json!({ "account_id": me, "fetched_at": now(), "rows": rows });
                if let Some(parent) = path.parent() {
                    let _ = tokio::fs::create_dir_all(parent).await;
                }
                if let Err(e) = self.cache.write_json(&path, &doc).await {
                    eprintln!("[2dpsl] history: could not keep the copy: {e}");
                }
                rows
            }
            Err(e) => {
                eprintln!("[2dpsl] history: {e}");
                held.as_ref().map(rows_of).unwrap_or_default()
            }
        }
    }

    /// Fill the store with the newest matches of this account, so the next open of any of them needs no request.
    ///
    /// What is warmed is the *document*, and only from the free sources: Steam's own cached body, then Valve's replay
    /// host behind a salt the ingest ledger already has. That is the part that makes a match's board draw instantly,
    /// and it costs no provider quota at all. The demo artifacts are deliberately left alone — each one is a provider
    /// job, which is the expensive half, and it is fetched when somebody actually opens that match. A match whose salt
    /// has aged out of Valve's 30-day retention is counted as skipped rather than fetched the 3-an-hour way: thirty of
    /// those would be a day of the window, for matches nobody has asked to see.
    ///
    /// The count is chosen against `WARM_MB` rather than assumed (30 when it fits, 15 when it does not), and the answer
    /// says which count was used, because "30" is a policy and the disk is a fact.
    pub async fn warm(self: &Arc<Self>, want: usize, with_demos: bool) -> Warm {
        // A LIVE MATCH COMES FIRST, AND THE WINDOW IS THE REASON.
        //
        // The provider's Steam bucket is 2 requests an hour (docs/THROTTLE.md). This pass needs one of them to learn
        // which matches to warm, and it used to take it happily — measured 2026-12-14: `warm` asked for the history,
        // was refused, and the refusal left the freshly played match unloadable for another 45 minutes. Constant
        // documents for old matches are worth less than the one match somebody just finished, so the pass stands down
        // while a match of the last three hours is still not complete, and while the window is shut at all.
        if self.up.gated() {
            // NOT A REASON TO WARM NOTHING. Every match whose metadata is a salt or a body on this disk can be
            // written without a request, and writing them now is what makes the next press instant instead of
            // waiting for a window that the press does not need. Measured 2026-12-15: 61 matches had a salt and
            // no document while this pass reported "nothing warmed" once a minute.
            return self
                .warm_free(want, format!("the provider window is shut ({})", self.up.quota().describe()))
                .await;
        }
        let fresh = self.has_unfinished_recent(3 * 3600).await;
        if fresh {
            return Warm {
                why: "a match from the last three hours is still being fetched; warming can wait for it".into(),
                ..Warm::default()
            };
        }
        let Some(me) = self.account().await else {
            // Same rule one step earlier: with no account there is no history to ask for, and the free sources do
            // not need to know whose match it is.
            return self
                .warm_free(want, "no account yet: the pak has not named one and no cached match names one twice".into())
                .await;
        };
        let rows = self.history(Some(me), true).await;
        if rows.is_empty() {
            return self
                .warm_free(
                    want,
                    "the provider answered no history for this account".into(),
                )
                .await;
        }
        // THE CANDIDATES ARE BOTH LISTS. The provider's history says what the account played; the ledger says what
        // this machine can already fetch for free, which is not the same set — it holds matches other players
        // ingested too. Walking only the history left most of the ledger's matches unbuilt: measured 2026-12-15,
        // 382 of 412 ledger matches had no document at all while every pass reported warming the newest thirty of
        // a history that did not include them.
        //
        // Both are ordered by match id, descending. Ids are assigned in match order, so that is recency for both
        // sources at once — the ledger carries no timestamp in its salt rows, and a `start_time` cannot be compared
        // with an id that has none.
        let mut newest: Vec<u64> = rows
            .iter()
            .filter_map(|row| row.get("match_id").and_then(Value::as_u64))
            .collect();
        for id in self.salts.index().local_ids() {
            if !newest.contains(&id) {
                newest.push(id);
            }
        }
        newest.sort_unstable();
        newest.dedup();
        newest.reverse();
        let (count, why) = self.warm_count(&newest, want).await;
        let mut done = Warm {
            account: Some(me),
            rows: rows.len(),
            count,
            why,
            ..Warm::default()
        };
        for id in newest.iter().take(count) {
            match self.warm_metadata(*id).await {
                Ok("held") => done.held += 1,
                Ok("wrote") => {
                    eprintln!("[2dpsl] warm: match {id} document kept");
                    done.wrote.push(*id);
                }
                Ok(_) => done.skipped += 1,
                Err(e) => {
                    done.skipped += 1;
                    eprintln!("[2dpsl] warm: match {id}: {e}");
                }
            }
        }
        *self.warmed_at.lock().expect("warm lock") = now();
        // THE DEMOS ARE A SEPARATE ASK, because they are the expensive half: a document costs a replay-host read, a
        // demo set costs a provider job and a submit against its budget. Off by default, and stopped the moment the
        // gate closes rather than retried into it.
        if with_demos {
            for id in newest.iter().take(count) {
                if self.cache.is_complete_sync(*id) {
                    continue;
                }
                if self.up.gated() {
                    done.why = format!("{}; demo jobs stopped: the provider window is shut", done.why);
                    break;
                }
                match self.demo(*id).await {
                    Ok(_) => {
                        eprintln!("[2dpsl] warm: match {id} demo kept");
                        done.demoed.push(*id);
                    }
                    Err(e) => {
                        eprintln!("[2dpsl] warm: match {id} demo: {e}");
                        done.demo_failed += 1;
                    }
                }
            }
        }
        done
    }

    /// The warm pass with no provider request in it: every match this machine can name locally, newest first.
    ///
    /// Deliberately the same work `warm` does after its history request, minus the request — `warm_metadata` is
    /// the one place a document is written from a salt or a cached body, so this inherits its rules (a document
    /// already here is `held`, a match whose salt has aged out is `skipped`) and adds none of its own.
    ///
    /// **Demos are never touched here.** They are the paid half: a job costs ~10 units against the 2 500/h budget
    /// and nothing about this pass is urgent enough to spend them. Measured 2026-12-15, the reason this exists:
    /// `/seen` on a match with a salt fetched its document free and then submitted a demo job (18 units, 7
    /// artifacts) for a match nobody had opened. A caller that wants a demo asks for it by opening it.
    async fn warm_free(self: &Arc<Self>, want: usize, why: String) -> Warm {
        let ids = self.salts.index().local_ids();
        let budget = want.min(ids.len());
        let (count, note) = self.warm_count(&ids, budget).await;
        let mut done = Warm {
            count,
            why: format!("{why}; the free sources name {} of them, {note}", ids.len()),
            ..Warm::default()
        };
        for id in ids.iter().take(count) {
            match self.warm_metadata(*id).await {
                Ok("held") => done.held += 1,
                Ok("wrote") => {
                    eprintln!("[2dpsl] warm: match {id} document kept (free)");
                    done.wrote.push(*id);
                }
                Ok(_) => done.skipped += 1,
                Err(e) => {
                    done.skipped += 1;
                    eprintln!("[2dpsl] warm: match {id}: {e}");
                }
            }
        }
        *self.warmed_at.lock().expect("warm lock") = now();
        done
    }

    /// One match's document, from this machine or Valve's replay host. No provider request, ever: see `warm`.
    async fn warm_metadata(&self, id: u64) -> Result<&'static str, String> {
        if self.cache.metadata_path(id).is_file() {
            return Ok("held");
        }
        let Some((bytes, source)) = self.local_metadata(id).await else {
            return Ok("no-salt");
        };
        let path = self.cache.metadata_path(id);
        self.cache
            .write_atomic(&path, &bytes)
            .await
            .map_err(|e| format!("writing metadata: {e}"))?;
        self.cache.set_source(id, source).await;
        // A document without a demo is a board that draws and a map that waits, and `/status` has a name for exactly
        // that: saying "unknown" over a document this process just wrote would read like a bug.
        self.cache
            .set_state(id, "metadata", "document only: the demo is not fetched")
            .await;
        Ok("wrote")
    }

    /// Whether a match from the last `window_s` seconds is still not complete — the one thing that outranks warming.
    ///
    /// `noted_at` is when this machine first heard of a match, which is the closest thing to "just played" that a match
    /// nobody has fetched can have. A match noted long ago and never finished is not a reason to stop forever: the
    /// window is three hours, which is longer than a queue lasts and shorter than a day.
    async fn has_unfinished_recent(&self, window_s: u64) -> bool {
        let now = now();
        for id in self.cache.match_ids() {
            if self.cache.is_complete_sync(id) {
                continue;
            }
            let Some(doc) = self.cache.state_doc(id).await else {
                continue;
            };
            let noted = doc.get("noted_at").and_then(Value::as_u64).unwrap_or(0);
            if noted > 0 && now.saturating_sub(noted) < window_s {
                return true;
            }
        }
        false
    }

    /// How many of the newest matches fit, which is the policy the owner asked for: thirty when the disk can hold them,
    /// fifteen when it is tight, five when it is tighter still. The estimate is this store's own measured average, not
    /// a number from a manual.
    async fn warm_count(&self, newest: &[u64], want: usize) -> (usize, String) {
        let per_match = self.average_match_bytes();
        let fit = |n: usize| (n as u64) * per_match <= WARM_MB * 1024 * 1024;
        for candidate in [want, want / 2, 5] {
            if candidate == 0 || candidate > newest.len() {
                continue;
            }
            if fit(candidate) {
                return (
                    candidate,
                    format!("{candidate} newest matches, about {} MB at {} MB each", (candidate as u64 * per_match) / (1024 * 1024), per_match / (1024 * 1024)),
                );
            }
        }
        (0, "nothing fits the warm budget".into())
    }

    /// What one match costs on this disk, measured, with 2 MB as the answer before anything is cached.
    fn average_match_bytes(&self) -> u64 {
        let mut bytes = 0u64;
        let mut count = 0u64;
        if let Ok(entries) = std::fs::read_dir(self.cache.root.join("matches")) {
            for entry in entries.flatten() {
                let mut here = 0u64;
                if let Ok(inner) = std::fs::read_dir(entry.path()) {
                    for file in inner.flatten() {
                        here += file.metadata().map(|m| m.len()).unwrap_or(0);
                    }
                }
                if here > 0 {
                    bytes += here;
                    count += 1;
                }
            }
        }
        if count == 0 {
            2 * 1024 * 1024
        } else {
            bytes / count
        }
    }

    /// The pass that keeps the store warm, on a slow tick: the newest matches are warmed once at start and once every
    /// half hour afterwards, and only while an account is known.
    pub fn start_warm(self: &Arc<Self>) {
        let app = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                let due = {
                    let held = *app.warmed_at.lock().expect("warm lock");
                    held == 0 || now().saturating_sub(held) >= WARM_EVERY
                };
                if due && app.account().await.is_some() {
                    // The background pass fills documents only: a provider job per match is not a courtesy.
                    let done = app.warm(WARM_COUNT, false).await;
                    eprintln!(
                        "[2dpsl] warm: {} of {} asked, {} kept, {} already here, {} not on the free sources",
                        done.count, done.rows, done.wrote.len(), done.held, done.skipped
                    );
                }
                tokio::time::sleep(WARM_TICK).await;
            }
        });
    }

    pub fn kick(self: &Arc<Self>, id: u64, force: bool) -> Kicked {
        if !force && self.cache.is_complete_sync(id) {
            return Kicked::Cached;
        }
        if self.inflight.lock().expect("inflight lock").contains(&id) {
            return Kicked::AlreadyFetching;
        }
        self.offer(id);
        match self.start_next() {
            Some(started) if started == id => Kicked::Started,
            // Someone newer was started instead: this match keeps its place for the next window.
            Some(_) => Kicked::Busy,
            None if self.up.gated() => Kicked::Gated,
            None => Kicked::Busy,
        }
    }

    /// Remember an announcement, newest last, and never twice: a match re-announced moves to the back
    /// rather than filling the queue with itself.
    fn offer(&self, id: u64) {
        let mut pending = self.pending.lock().expect("pending lock");
        pending.retain(|held| *held != id);
        pending.push(id);
        if pending.len() > PENDING_MAX {
            pending.remove(0);
        }
    }

    /// Start the newest announcement, if the window allows one at all.
    ///
    /// Nothing starts when the gate is shut and there is nothing local to read, when the window has
    /// already spent what the provider left, or when a run is in flight. Everything here is a decision
    /// made once: no queue thread, no timer, and no sleep waiting for a window to open — the next attempt
    /// is the next `/seen`.
    fn start_next(self: &Arc<Self>) -> Option<u64> {
        // The gate is the provider's. A match whose metadata is a body on this disk or a salt that names
        // one needs no request, so a shut window is not a reason to leave it alone — that is the whole
        // point of reading the replay host first.
        // WHILE THE WINDOW IS SHUT, THE QUEUE IS DRAINED FOR EVERY MATCH THIS MACHINE CAN FINISH, not for the
        // newest one alone. Reading only `pending.last()` stalled the queue behind a single match with no salt:
        // measured 2026-12-15, three `/seen` calls for matches whose salts were in the ledger, the first fetched
        // and the other two left in state `unknown` for minutes because a newer noted match with no salt was the
        // newest id and nothing behind it could start. So the pop below takes the newest *eligible* id instead,
        // and a shut window needs no pre-check at all.
        let window = self.up.may_start();
        // The swap is the decision: whoever takes it owns the window, and the loser starts nothing rather
        // than spending a request that the winner is about to need.
        if self.running.swap(true, Ordering::AcqRel) {
            return None;
        }
        let id = {
            let mut pending = self.pending.lock().expect("pending lock");
            let pick = if window {
                pending.len().checked_sub(1)
            } else {
                pending.iter().rposition(|id| self.local_possible(*id))
            };
            match pick.map(|i| pending.remove(i)) {
                Some(id) => id,
                None => {
                    self.running.store(false, Ordering::Release);
                    return None;
                }
            }
        };
        self.inflight.lock().expect("inflight lock").insert(id);
        let app = Arc::clone(self);
        tokio::spawn(async move {
            let outcome = app.run(id).await;
            app.inflight.lock().expect("inflight lock").remove(&id);
            app.running.store(false, Ordering::Release);
            let state = match &outcome {
                Ok(state) => *state,
                Err((state, _)) => *state,
            };
            match outcome {
                Ok(state) => {
                    app.cache.set_state(id, state, "").await;
                }
                // A refusal is not progress: the gate holds the numbers and the wait, so the match's own
                // record keeps whatever it last truthfully did. Writing "rate-limited" here would leave a
                // countdown on disk that is wrong the moment the window opens.
                Err(("rate-limited", _)) => {
                    eprintln!(
                        "[2dpsl] match {id}: {}",
                        app.up.quota().describe()
                    );
                }
                Err((state, detail)) => {
                    eprintln!("[2dpsl] match {id}: {state}: {detail}");
                    app.cache.set_state(id, state, &detail).await;
                }
            }
            // A noted match carries its pull schedule in the same document, so every outcome has to say what
            // it means for the next attempt.
            app.after_pull(id, state).await;
            // The run that held the window is done. The next announcement may start now — same window,
            // previous run finished — but only if `may_start` still agrees.
            app.start_next();
        });
        Some(id)
    }

    async fn run(&self, id: u64) -> Result<&'static str, (&'static str, String)> {
        let mut notes: Vec<String> = Vec::new();

        // The document, from this machine first: a body Steam's httpcache already holds, then Valve's
        // replay host behind a salt the ingest ledger already fetched. Neither is a provider request, so
        // the gate is not consulted for either — a match whose metadata is on this disk is finished work
        // whatever the window says.
        // `has_final_document` rather than "a file exists": our own capture is a file, and it is the one case
        // that must be replaced rather than trusted. See `Cache::board_only`.
        if !self.cache.has_final_document(id) {
            if let Some((bytes, source)) = self.local_metadata(id).await {
                let path = self.cache.metadata_path(id);
                if let Err(e) = self.cache.write_atomic(&path, &bytes).await {
                    return Err(("api-error", format!("writing metadata: {e}")));
                }
                self.cache.set_source(id, source).await;
                eprintln!("[2dpsl] match {id}: metadata {} B from {source}", bytes.len());
            }
        }

        let has_metadata = self.cache.has_final_document(id);
        // The gate, read only for the work that is the provider's. It used to be the first thing `run`
        // did, which meant a shut window stopped a match whose metadata had just been read off the disk.
        if !has_metadata && self.up.gated() {
            return Err(("rate-limited", String::new()));
        }
        if !has_metadata {
            // Before anything is written: a refused attempt must not stamp "metadata" over a match that
            // is already ready, and it must not pretend to have asked.
            self.cache.set_state(id, "metadata", "").await;
            match self.up.metadata(id).await {
                Ok(doc) => {
                    let path = self.cache.metadata_path(id);
                    if let Err(e) = self.cache.write_json(&path, &doc).await {
                        return Err(("api-error", format!("writing metadata: {e}")));
                    }
                    self.cache.set_source(id, "provider").await;
                    eprintln!("[2dpsl] match {id}: metadata {} B from provider", serde_json::to_vec(&doc).map(|v| v.len()).unwrap_or(0));
                }
                Err(e) if e.is_limited() => {
                    eprintln!("[2dpsl] match {id}: metadata: {e}");
                    return Err(("rate-limited", String::new()));
                }
                Err(e) => {
                    eprintln!("[2dpsl] match {id}: metadata: {e}");
                    notes.push(format!("metadata: {e}"));
                }
            }
        }

        // Replay sources, in the order that costs least: one already in our store, then one the game wrote
        // itself (a copy — no salt, no GC, no quota), then the CDN behind a salt, and the provider last.
        // All of it before the demo job on purpose: none of it spends quota, so a shut window would
        // otherwise skip the one half of the match this process can still finish on its own.
        self.adopt_game_replay(id).await;
        self.replay(id).await;

        // The demo set, from the replay on disk if there is one. Measured on match 144979884: 2,635 ms and
        // 471.9 MiB against a provider job that costs a submit, four polls and seven downloads. A failure
        // here is not an error — `demo()` below is the answer to every one of them.
        match self.local_demo(id).await {
            Some((families, rows)) => {
                notes.insert(0, format!("{families} families parsed locally, {rows} rows"));
            }
            None => {
                // A noted match with no metadata has not been ingested yet, and the demo endpoint would answer
                // the same 404 for a second request. One request per scheduled attempt is the difference
                // between five attempts costing five of an hour's quota and costing ten.
                let noted = self
                    .cache
                    .state_doc(id)
                    .await
                    .map(|doc| doc.get("noted_at").is_some())
                    .unwrap_or(false);
                // Re-read, not the snapshot taken before the fetch: `has_metadata` above is "did it exist
                // when the run started", and a metadata document fetched a moment ago satisfies this.
                let have = self.cache.metadata_path(id).is_file();
                if noted && !have {
                    return Err(("no-demo", notes.join("; ")));
                }
                // Not "demo" yet: that state is written by `demo()` once a job exists, so a refusal at
                // submit cannot leave a match looking like it got further than it did.
                match self.demo(id).await {
                    Ok(summary) => {
                        notes.insert(0, summary);
                    }
                    Err(UpErr::NoDemo) => {
                        return Err(("no-demo", notes.join("; ")));
                    }
                    Err(UpErr::RateLimited(q)) => {
                        eprintln!("[2dpsl] match {id}: demo: {}", q.describe());
                        return Err(("rate-limited", String::new()));
                    }
                    Err(e) => {
                        notes.push(format!("demo: {e}"));
                        return Err(("api-error", notes.join("; ")));
                    }
                }
            }
        }
        if self.cache.is_complete(id).await {
            Ok("ready")
        } else {
            Ok("partial")
        }
    }

    /// The metadata document from this machine or from Valve's replay host, with the word for which.
    ///
    /// Every failure returns `None` and a line on stderr: no salt, a 404 from the CDN (the ~30-day
    /// retention ran out, or the salt names a file that is not there), a body that is neither container, a
    /// protobuf that does not decode, a timeout. The caller then asks the provider as if none of this
    /// existed — which is also what a machine without the ingest does, having no salt to look up.
    async fn local_metadata(&self, id: u64) -> Option<(Vec<u8>, &'static str)> {
        let index = self.salts.index();
        // A body Steam already downloaded: no request at all, so it is tried before anything with a URL.
        if let Some(path) = index.body_for(id) {
            match tokio::fs::read(path).await {
                Ok(record) => match crate::valve::body_of(&record) {
                    Some(body) => match crate::valve::decode_metadata(body) {
                        Ok(bytes) => return Some((bytes, "local-cache")),
                        Err(e) => eprintln!("[2dpsl] match {id}: httpcache body: {e}"),
                    },
                    None => eprintln!("[2dpsl] match {id}: httpcache record holds no metadata body"),
                },
                Err(e) => eprintln!("[2dpsl] match {id}: httpcache record: {e}"),
            }
        }
        let salt = index.salt_for(id)?;
        if !salt.has_metadata() {
            return None;
        }
        match self.valve.metadata(id, &salt).await {
            Ok(bytes) => Some((bytes, "local-salt")),
            Err(e) => {
                eprintln!("[2dpsl] match {id}: replay host: {e}");
                None
            }
        }
    }

    /// Whether a run for this match could produce its document without the provider. Cheap in the steady
    /// state — a hash lookup against an index that is rebuilt at most once a minute.
    fn local_possible(&self, id: u64) -> bool {
        let index = self.salts.index();
        index.body_for(id).is_some() || index.salt_for(id).is_some_and(|s| s.has_metadata())
    }

    /// The 289 MiB file, when `POSTSTATS_LOCAL_REPLAYS` asks for it. Off by default: it is not what the
    /// page needs to draw anything, and it is two orders of magnitude larger than everything else here.
    /// A replay the game already wrote, taken into our store so the parse path is the same one a fetched
    /// replay takes.
    ///
    /// Copied, not parsed in place, for two reasons: `local_demo` writes the decompressed `.dec` twin
    /// beside the replay (476 MB for match 144979884), and that is not a file to put inside the game's own
    /// install directory; and the game prunes its folder whenever it likes, which must not take a match
    /// away from a parse that is reading it. Nothing in the game's folder is moved or deleted.
    ///
    /// No salt, no GC, no quota: the file is on this disk, which is what makes this source work on Windows
    /// and on a machine that never ran the ingest service.
    async fn adopt_game_replay(&self, id: u64) {
        let (part, done) = self.cache.replay_paths(id);
        if done.is_file() {
            return;
        }
        // The id comes from the caller and is matched against the file's name; see `steam.rs` for why the
        // demo's own header cannot supply it (measured: `CDemoFileInfo` carries no match id on this game).
        let Some(source) = crate::steam::Install::find().demo_for(id) else {
            return;
        };
        if let Some(parent) = part.parent() {
            if let Err(e) = tokio::fs::create_dir_all(parent).await {
                eprintln!("[2dpsl] match {id}: replay: creating {}: {e}", parent.display());
                return;
            }
        }
        // Blocking, because moving half a gigabyte is not something to do on the runtime thread.
        let from = source.clone();
        let to = part.clone();
        let copied = tokio::task::spawn_blocking(move || {
            std::fs::copy(&from, &to).map(|bytes| (bytes, from))
        })
        .await;
        match copied {
            Ok(Ok((bytes, from))) => match tokio::fs::rename(&part, &done).await {
                Ok(()) => eprintln!(
                    "[2dpsl] match {id}: replay taken from the game's folder ({bytes} B) from {}",
                    from.display()
                ),
                Err(e) => eprintln!("[2dpsl] match {id}: replay: renaming the copy: {e}"),
            },
            Ok(Err(e)) => eprintln!("[2dpsl] match {id}: replay: copying the game's demo: {e}"),
            Err(e) => eprintln!("[2dpsl] match {id}: replay: the copy task did not finish: {e}"),
        }
    }

    async fn replay(&self, id: u64) {
        if !self.valve.replays_enabled() {
            return;
        }
        let (part, done) = self.cache.replay_paths(id);
        if done.is_file() {
            return;
        }
        let Some(salt) = self.salts.salt_for(id) else {
            return;
        };
        if !salt.has_replay() {
            return;
        }
        match self.valve.ensure_replay(id, &salt, &part, &done).await {
            Ok(bytes) => eprintln!("[2dpsl] match {id}: replay {bytes} B on disk"),
            Err(e) => eprintln!("[2dpsl] match {id}: replay: {e}"),
        }
    }

    /// The demo set from a replay already on this disk, or `None` and the reason on stderr.
    ///
    /// Everything that can go wrong falls through to the provider, exactly as `local_metadata` does: no
    /// replay on disk, a container that is neither zstd nor `PBDEMS2`, a decompressed body that is not a
    /// demo, a parse that returns an error, a parse that **panics** — caught, because a parser crash must
    /// cost one match and not the process — and a parse that observed nothing at all.
    async fn local_demo(&self, id: u64) -> Option<(usize, usize)> {
        // A set under this stamp is left alone. A provider's seven-family set is already what the page
        // draws; replacing it with a local five-family one would be a silent downgrade of a match that
        // works.
        if self.cache.index_path(id).is_file() {
            return None;
        }
        let (_part, done) = self.cache.replay_paths(id);
        if !done.is_file() {
            return None;
        }
        // `{id}.dem.dec` beside the replay: the decompressed twin exists only for the length of the parse.
        let twin = done.with_file_name(format!("{id}.dem.dec"));
        let (replay, dec) = (done.clone(), twin.clone());
        // Blocking thread deliberately: measured on match 144979884 this is 2,635 ms and 471.9 MiB of peak
        // RSS, and on the runtime thread it would stop `/status` and the page for the length of a replay.
        let parsed = tokio::task::spawn_blocking(move || parse_replay(&replay, &dec)).await;
        let (families, names, cost) = match parsed {
            Ok(Ok(parsed)) => parsed,
            Ok(Err(why)) => {
                eprintln!("[2dpsl] match {id}: local demo: {why}");
                return None;
            }
            Err(e) => {
                eprintln!("[2dpsl] match {id}: local demo: the parse task did not finish: {e}");
                return None;
            }
        };
        match self
            .write_demo_set(id, &families, &names, None, "local-parse", &cost)
            .await
        {
            Ok(()) => {
                eprintln!(
                    "[2dpsl] match {id}: {} families parsed locally, {} rows, {} B demo, {} ms parse + {} ms decompress",
                    families.len(),
                    cost.rows.unwrap_or(0),
                    cost.decoded_bytes.unwrap_or(0),
                    cost.parse_ms.unwrap_or(0),
                    cost.decompress_ms.unwrap_or(0),
                );
                // The artifacts are on disk, so this replay has done its job. Retention runs here and only
                // here: a parse that failed leaves the only copy of the match where it is.
                self.cache.retain_replays(id);
                Some((families.len(), cost.rows.unwrap_or(0)))
            }
            Err(e) => {
                eprintln!("[2dpsl] match {id}: local demo: writing: {e}");
                None
            }
        }
    }

    /// The one place a demo set is written: `demo/{n}.parquet` under the stamp, and the `index.json` that
    /// names them. Both producers come through here — the provider's job and the local parse — so the
    /// layout has a single home and there is no second writer to build a mixed set with.
    ///
    /// **Five families is complete, not partial.** `replay.html:2136` declares
    /// `DEMO_DRAW = ["creeps", "creepCells", "creepsBoss", "neutrals", "objectives"]`, and its loader drops
    /// everything else — `if (!f || !f.artifact || DEMO_DRAW.indexOf(f.id) < 0) return;` — so those five are
    /// what the map draws and no other family is consulted. The provider's index carries seven because its
    /// job also produces `players` (5 s team centroid) and `kills` (15 s counts), which the map does not
    /// draw: it reads `match_paths` and `death_details` from the metadata document instead. So a local index
    /// lists five and stops, rather than merging the provider's two in — one match's artifacts from two
    /// producers is a set the next reader cannot attribute.
    ///
    /// **One known inexactness, not chased.** Of `objectives`' 241 rows, 3 differ from the provider's by a
    /// single observation: `b:20, kind:3, team:2, n:1870` locally against `n:1869` from the provider, at the
    /// same coordinates (`x -1075.39, y 1075.19`) — a mid-boss on one side of a bucket edge and not the
    /// other. Every other family matched the provider row for row on the measured match. So the set is exact
    /// to the observation everywhere except those 3 rows, and a reader comparing the two should expect
    /// exactly this much and no more.
    /// `names` is the replay's own twelve, from the same parse as `families`; it is empty for a provider job, which
    /// parses nothing.
    async fn write_demo_set(
        &self,
        id: u64,
        families: &[(String, Vec<u8>)],
        names: &[localdemo::PlayerName],
        job_id: Option<&str>,
        source: &str,
        cost: &DemoCost,
    ) -> Result<(), String> {
        let mut named: Vec<Value> = Vec::new();
        for (idx, (family, bytes)) in families.iter().enumerate() {
            let (s, est) = queries::FAMILIES
                .iter()
                .find(|f| f.id == family)
                .map(|f| (f.s, f.est))
                .unwrap_or((0, 0));
            let path = self.cache.artifact_path(id, idx);
            self.cache
                .write_atomic(&path, bytes)
                .await
                .map_err(|e| format!("writing artifact {idx}: {e}"))?;
            named.push(json!({
                "id": family,
                "s": s,
                "est": est,
                "artifact": format!("/match/{id}/demo/{idx}.parquet"),
                "bytes": bytes.len(),
            }));
        }
        // The index the page reads. Key order is alphabetical either way (`serde_json::Map` is a `BTreeMap`
        // without the `preserve_order` feature), so a locally written index and a fetched one differ only
        // in `job_id`: present for a job, absent for a parse that had none — and in `players`, which only a parse can
        // fill, because a provider job's artifacts name nobody.
        let mut index = json!({
            "v": 2,
            "q": queries::STAMP,
            "mid": id,
            "cell": queries::CELL,
            "off": queries::ORIGIN,
            "radius": queries::RADIUS,
            // the frame the rows are in (`world + this pair`). `off` is the translation the SQL applies and is a
            // different number by WORLD_HALF, so a reader that had only `off` drew an artifact coordinate as a world
            // coordinate — 1 075 units out on both axes.
            "shift": crate::localdemo::frame(),
            "fetched_at": now(),
            "families": named,
        });
        if let (Some(job), Some(map)) = (job_id, index.as_object_mut()) {
            map.insert("job_id".into(), json!(job));
        }
        // THE NAMES THE REPLAY CARRIES, beside the frame shift and for the same reason: one answer per match, not a
        // column. Only a parse has them, so a job's index keeps the shape it had and a reader decides by presence.
        if !names.is_empty() {
            if let Some(map) = index.as_object_mut() {
                map.insert("players".into(), json!(names));
            }
        }
        self.cache
            .write_json(&self.cache.index_path(id), &index)
            .await
            .map_err(|e| format!("writing index: {e}"))?;
        self.cache
            .set_demo_record(
                id,
                &json!({
                    "source": source,
                    "families": families.len(),
                    "rows": cost.rows,
                    "decoded_bytes": cost.decoded_bytes,
                    "decompress_ms": cost.decompress_ms,
                    "parse_ms": cost.parse_ms,
                    "at": now(),
                }),
            )
            .await;
        Ok(())
    }

    /// Submit the eight queries, poll, and download what comes back. Returns a one-line summary.
    ///
    /// No sleep and no retry anywhere in here: the only retry loop left is for a plan the demo's schema
    /// rejects, which is a different family count and not a refusal. A 429 leaves through the caller with
    /// the gate closed, and nothing in this process asks again until someone opens a match after the window.
    async fn demo(&self, id: u64) -> Result<String, UpErr> {
        let mut families: Vec<(&'static str, i64, i64, String)> = queries::demo_queries();
        let mut drops = 0usize;

        let (job_id, mut status) = loop {
            let sql: Vec<String> = families.iter().map(|f| f.3.clone()).collect();
            match self.up.submit(id, &sql).await {
                Ok(job) => break (job.job_id, job.status),
                Err(UpErr::DropQuery(at)) => {
                    if drops >= RESUBMITS || families.len() <= 1 || at >= families.len() {
                        return Err(UpErr::Api(format!("plan rejected at query {}", at + 1)));
                    }
                    let dropped = families.remove(at).0;
                    eprintln!("[2dpsl] match {id}: dropping family {dropped} and resubmitting");
                    drops += 1;
                }
                Err(e) => return Err(e),
            }
        };
        eprintln!("[2dpsl] match {id}: job {job_id} {status}");
        self.cache.set_state(id, "demo", "").await;

        let mut polls = 0usize;
        let urls = loop {
            match self.up.poll(&job_id).await {
                Ok(reply) => {
                    status = reply.status;
                    if status == "done" {
                        if reply.urls.is_empty() {
                            return Err(UpErr::Api("job finished with no artifacts".into()));
                        }
                        eprintln!(
                            "[2dpsl] match {id}: {} artifacts, {} units",
                            reply.urls.len(),
                            reply.cost_units
                        );
                        break reply.urls;
                    }
                    if status == "failed" {
                        return Err(UpErr::Api("job failed".into()));
                    }
                }
                // Including a 429: the gate is already closed by the time this returns, so sleeping here
                // would be the loop that kept the counter at the cap.
                Err(e) => return Err(e),
            }
            polls += 1;
            if polls > POLL_LIMIT {
                return Err(UpErr::Api(format!("job still {status} after {} polls", polls)));
            }
            tokio::time::sleep(POLL_EVERY).await;
        };

        if urls.len() != families.len() {
            eprintln!(
                "[2dpsl] match {id}: {} artifacts for {} families; the index keeps the families it can pair",
                urls.len(),
                families.len()
            );
        }
        let mut set: Vec<(String, Vec<u8>)> = Vec::new();
        for (idx, url) in urls.iter().enumerate() {
            let Some((family, _, _, _)) = families.get(idx) else { break };
            let bytes = self.up.bytes(url).await?;
            set.push((family.to_string(), bytes));
        }

        self.write_demo_set(id, &set, &[], Some(&job_id), "provider", &DemoCost::default())
            .await
            .map_err(UpErr::Api)?;
        Ok(format!("{} families cached", set.len()))
    }
}

/// The blocking half of `local_demo`: decompress if the file is a frame, parse, count rows, and leave no
/// 476 MB twin behind on any way out of here.
///
/// A free function rather than a method so it owns nothing but its two paths — everything it touches is
/// plain files, which is what makes it safe to run on a blocking thread while the runtime keeps serving.
fn parse_replay(
    replay: &Path,
    twin: &Path,
) -> Result<(Vec<(String, Vec<u8>)>, Vec<localdemo::PlayerName>, DemoCost), String> {
    let decoded = crate::valve::decode_replay(replay, twin).map_err(|e| e.to_string())?;
    let shown = decoded.path.display().to_string();
    let started = Instant::now();
    // A parser crash is one match's problem. This is the whole reason the call is wrapped: a panic in the
    // parser must leave the provider as the fallback, not take the helper down with it.
    let outcome = std::panic::catch_unwind(AssertUnwindSafe(|| {
        localdemo::families_and_names(&decoded.path)
    }));
    let parse_ms = started.elapsed().as_millis();
    if decoded.temp {
        // Whatever happened next: the twin is 310 MB in and 476 MB out, and it is remade in about a second.
        if let Err(e) = std::fs::remove_file(&decoded.path) {
            eprintln!("[2dpsl] leaving {shown}: {e}");
        }
    }
    let (families, names) = match outcome {
        Ok(Ok(parsed)) => parsed,
        Ok(Err(e)) => return Err(format!("parsing {shown}: {e}")),
        Err(_) => return Err(format!("the parser panicked on {shown}")),
    };
    let mut rows = 0usize;
    for (family, bytes) in &families {
        match rows_of(bytes) {
            Some(n) => rows += n,
            None => return Err(format!("{family} is not a readable parquet file")),
        }
    }
    // Five families with nothing in them is not a match this reader understood: a wrong file, a truncated
    // one, or a replay whose entity classes are none of the ones `localdemo` watches. The provider answers
    // all three, so an empty set is a failure here rather than a document the page has to make sense of.
    if rows == 0 {
        return Err("the parse observed nothing".to_string());
    }
    Ok((
        families,
        names,
        DemoCost {
            rows: Some(rows),
            decoded_bytes: Some(decoded.bytes),
            decompress_ms: Some(decoded.ms),
            parse_ms: Some(parse_ms),
        },
    ))
}

/// Rows in a parquet artifact, from its footer: the bytes are read for their metadata, not their rows.
fn rows_of(bytes: &[u8]) -> Option<usize> {
    use parquet::file::reader::{FileReader, SerializedFileReader};
    let reader = SerializedFileReader::new(bytes::Bytes::copy_from_slice(bytes)).ok()?;
    Some(reader.metadata().file_metadata().num_rows() as usize)
}

/// The match whose `state.json` was written last: the pak's trigger is what puts one there, so this is the
/// last match announced on this machine — measured: 153692875 at 1797186076 while the throttled page never
/// named it.
/// The newest match the store holds, dated by *the match*, not by the last time a file under it was written.
///
/// `noted_at` when the HUD recorded a sighting, otherwise the mtime of the match's own `metadata.json`. The
/// state document's mtime is deliberately not used: that file is rewritten by a scheduled pull, by a note and
/// by a status refresh, so ranking on it would let a match from last week that got re-fetched this evening
/// outrank the match that was just played — the one case this lookup exists to get right.
/// The match a person last **pointed at**, if they pointed at one in the last few minutes.
///
/// `/recent` ranks by when the helper first saw a match, which is the right question for "the match you just played"
/// and the wrong one for "the match I clicked": a click lands on a match that may be a week old, so its `noted_at` is
/// ancient and an unrelated ledger sighting from this afternoon outranks it — measured, exactly that, before this
/// function existed. Intent is recorded in `updated_at` (a note merges rather than replaces, so `noted_at` stays the
/// first sighting on purpose), which is what this reads.
///
/// THE WINDOW IS SHORT AND THAT IS THE POINT. The path this serves is click -> the game opens the post-game page ->
/// the pak opens the panel -> the page asks once, all inside a minute. Ten minutes covers that with room for a slow
/// match load and cannot resurrect a click from last week as "the match you are looking at" the next time the page is
/// opened on a throttled screen.
fn newest_click(cache: &Cache) -> Option<(u64, u64)> {
    const WINDOW: u64 = 600;
    let entries = std::fs::read_dir(cache.root.join("matches")).ok()?;
    let now = crate::cache::now();
    let mut best: Option<(u64, u64)> = None;
    for entry in entries.flatten() {
        let Some(id) = entry.file_name().to_str().and_then(|n| n.parse::<u64>().ok()) else {
            continue;
        };
        let doc = std::fs::read(entry.path().join("state.json"))
            .ok()
            .and_then(|raw| serde_json::from_slice::<Value>(&raw).ok());
        let Some(doc) = doc else { continue };
        if doc.get("source").and_then(Value::as_str) != Some("click") {
            continue;
        }
        let Some(at) = doc.get("updated_at").and_then(Value::as_u64).filter(|at| *at > 0) else {
            continue;
        };
        if now.saturating_sub(at) > WINDOW {
            continue;                       // a click that old is history, not what is on screen
        }
        if best.map(|(_, held)| at > held).unwrap_or(true) {
            best = Some((id, at));
        }
    }
    best
}

fn newest_state(cache: &Cache) -> Option<(u64, u64)> {
    let entries = std::fs::read_dir(cache.root.join("matches")).ok()?;
    let mut best: Option<(u64, u64)> = None;
    for entry in entries.flatten() {
        let Some(id) = entry.file_name().to_str().and_then(|n| n.parse::<u64>().ok()) else {
            continue;
        };
        let noted = std::fs::read(entry.path().join("state.json"))
            .ok()
            .and_then(|raw| serde_json::from_slice::<Value>(&raw).ok())
            .and_then(|doc| doc.get("noted_at").and_then(Value::as_u64))
            .filter(|at| *at > 0);
        let at = match noted {
            Some(noted) => Some(noted),
            // Fetched by other means (the post-game page, a manual open, a replay parse): the moment its
            // metadata arrived is the closest thing to when it was played that the store holds.
            None => std::fs::metadata(entry.path().join("metadata.json"))
                .ok()
                .and_then(|m| m.modified().ok())
                .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                .map(|d| d.as_secs())
                .filter(|at| *at > 0),
        };
        let Some(at) = at else { continue };
        if best.map(|(_, held)| at > held).unwrap_or(true) {
            best = Some((id, at));
        }
    }
    best
}

/// The newest `ingested_at` in the ingest service's ledger. Read whole: it is 73 KB, and a lookup that runs
/// when a page asks which match it just played is not worth an index of its own.
fn newest_ledger(path: &std::path::Path) -> Option<(u64, u64)> {
    let raw = std::fs::read(path).ok()?;
    let mut best: Option<(u64, u64)> = None;
    for line in raw.split(|b| *b == b'\n') {
        if line.is_empty() {
            continue;
        }
        let Ok(doc) = serde_json::from_slice::<Value>(line) else {
            continue;
        };
        let Some(id) = doc.get("match_id").and_then(Value::as_u64) else {
            continue;
        };
        let Some(at) = doc.get("ingested_at").and_then(Value::as_u64) else {
            continue;
        };
        if best.map(|(_, held)| at > held).unwrap_or(true) {
            best = Some((id, at));
        }
    }
    best
}

/// The newest replay on disk, by the same naming rule the retention pass uses: `{id}.dem`.
fn newest_replay(dir: &std::path::Path) -> Option<(u64, u64)> {
    let entries = std::fs::read_dir(dir).ok()?;
    let mut best: Option<(u64, u64)> = None;
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        let Some(id) = name.strip_suffix(".dem").and_then(|stem| stem.parse::<u64>().ok()) else {
            continue;
        };
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        let at = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|d| d.as_secs())
            .unwrap_or(0);
        if at > 0 && best.map(|(_, held)| at > held).unwrap_or(true) {
            best = Some((id, at));
        }
    }
    best
}
