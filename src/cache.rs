//! Where a match's data lives on disk, and the rule that makes it an archive: whatever was fetched
//! once is served from here without asking the network again.
//!
//! A match is laid out as `matches/<id>/metadata.json`, `matches/<id>/state.json` and
//! `matches/<id>/<stamp>/` — the demo index and its artifacts sit under the contract stamp that wrote
//! them, because an artifact is only readable by the query grammar that produced it. The stamp is in
//! the path so a bump cannot be served a previous grammar's rows: a dm3 reader looks in
//! `matches/<id>/dm3/`, finds nothing, and refetches, instead of decoding dm2's cells with dm3's
//! arity. Metadata keeps its place at the top: it is the page's own document and does not depend on
//! the query set, so a bump re-runs the job rather than the ~1.4 MB fetch.

use anyhow::{Context, Result};
use serde_json::Value;
use std::path::{Path, PathBuf};

#[derive(Clone)]
pub struct Cache {
    pub root: PathBuf,
    /// The contract stamp this reader speaks. Part of the path, so two stamps cannot collide.
    pub stamp: String,
}

/// The directory dm2 wrote its index and artifacts into, before a stamp became a path segment. Read
/// only to name it: nothing is served out of it by this build.
const LEGACY_DEMO_DIR: &str = "demo";
/// What that directory was: the stamp dm3 replaced.
const LEGACY_STAMP: &str = "dm2";

fn default_root() -> PathBuf {
    if let Ok(v) = std::env::var("POSTSTATS_LOCAL_DIR") {
        if !v.is_empty() {
            return PathBuf::from(v);
        }
    }
    #[cfg(windows)]
    if let Ok(v) = std::env::var("LOCALAPPDATA") {
        if !v.is_empty() {
            return PathBuf::from(v).join("poststats-local");
        }
    }
    if let Ok(v) = std::env::var("XDG_DATA_HOME") {
        if !v.is_empty() {
            return PathBuf::from(v).join("poststats-local");
        }
    }
    let home = std::env::var("HOME").unwrap_or_else(|_| ".".to_string());
    PathBuf::from(home)
        .join(".local")
        .join("share")
        .join("poststats-local")
}

impl Cache {
    pub async fn open() -> Result<Self> {
        let root = default_root();
        let matches = root.join("matches");
        tokio::fs::create_dir_all(&matches)
            .await
            .with_context(|| format!("creating {}", matches.display()))?;
        let cache = Self {
            root,
            stamp: crate::queries::STAMP.to_string(),
        };
        // Where the 310 MB replays go, created here rather than at the first write: `POSTSTATS_REPLAY_DIR`
        // points at another disk (the store is a 237 GB NVMe with 31 GB free, the HDD holding the game has
        // 225 GB), and a missing directory must be an error at boot, not a surprise mid-match.
        let replays = cache.replay_dir();
        tokio::fs::create_dir_all(&replays)
            .await
            .with_context(|| format!("creating {}", replays.display()))?;
        Ok(cache)
    }

    pub fn match_dir(&self, id: u64) -> PathBuf {
        self.root.join("matches").join(id.to_string())
    }
    /// Everything written under one contract stamp: the demo index and the artifacts it indexes.
    pub fn stamp_dir(&self, id: u64) -> PathBuf {
        self.match_dir(id).join(&self.stamp)
    }
    pub fn metadata_path(&self, id: u64) -> PathBuf {
        self.match_dir(id).join("metadata.json")
    }
    pub fn demo_dir(&self, id: u64) -> PathBuf {
        self.stamp_dir(id).join("demo")
    }
    pub fn index_path(&self, id: u64) -> PathBuf {
        self.stamp_dir(id).join("index.json")
    }
    pub fn artifact_path(&self, id: u64, idx: usize) -> PathBuf {
        self.demo_dir(id).join(format!("{idx}.parquet"))
    }
    pub fn state_path(&self, id: u64) -> PathBuf {
        self.match_dir(id).join("state.json")
    }

    /// The game's own post-game screen, as one document. Separate from `metadata.json` on purpose: a
    /// capture is what the panels showed and a metadata document is what a provider said, and the
    /// difference decides who owns the file — see `App::capture_part`.
    pub fn capture_path(&self, id: u64) -> PathBuf {
        self.match_dir(id).join("capture.json")
    }

    /// One file per part while a capture is arriving. Parts are indexed rather than appended so a part
    /// the game sent twice overwrites itself instead of corrupting the document behind it.
    pub fn capture_parts_dir(&self, id: u64) -> PathBuf {
        self.match_dir(id).join("capture.parts")
    }

    /// Which path produced `metadata.json`: `local-salt`, `local-cache` or `provider`.
    ///
    /// One word, so a plain file rather than a document — and separate from `state.json`, which is
    /// rewritten by every run and would erase it. A match with no file here was written before this
    /// helper could produce a document any other way, which is the same fact as `provider`: the local
    /// paths can only exist in a build that writes this file.
    pub fn source_path(&self, id: u64) -> PathBuf {
        self.match_dir(id).join("metadata.source")
    }

    pub async fn set_source(&self, id: u64, source: &str) {
        let _ = self.write_atomic(&self.source_path(id), source.as_bytes()).await;
    }

    pub fn read_source(&self, id: u64) -> Option<String> {
        let raw = std::fs::read(self.source_path(id)).ok()?;
        let text = String::from_utf8_lossy(&raw).trim().to_string();
        (!text.is_empty()).then_some(text)
    }

    /// Where a replay for `id` lives, and the file it is assembled in: `<root>/replays/{id}.dem.part`
    /// until it is whole, then `{id}.dem`. Outside `matches/` because a replay is not part of a match's
    /// document, and because 289 MiB should not turn up in the archive's own footprint unnoticed.
    pub fn replay_paths(&self, id: u64) -> (PathBuf, PathBuf) {
        replay_paths(&self.root, id)
    }

    /// Where this store's replays live, which is not necessarily under the store.
    pub fn replay_dir(&self) -> PathBuf {
        replay_dir_for(&self.root)
    }

    /// `(files, bytes)` in the replay directory, for `/health`: the answer to "where did my 3 GB go".
    pub fn replay_dir_stats(&self) -> (usize, u64) {
        let Ok(entries) = std::fs::read_dir(self.replay_dir()) else {
            return (0, 0);
        };
        let mut files = 0usize;
        let mut bytes = 0u64;
        for entry in entries.flatten() {
            if let Ok(meta) = entry.metadata() {
                if meta.is_file() {
                    files += 1;
                    bytes += meta.len();
                }
            }
        }
        (files, bytes)
    }

    /// Retention, with this store's two guards: the match being parsed now, and any match whose artifacts do
    /// not exist under this stamp. Logs one line, because a deletion nobody can see is a deletion nobody can
    /// audit.
    pub fn retain_replays(&self, current: u64) -> (usize, u64) {
        let keep = replay_keep();
        let dir = self.replay_dir();
        let (deleted, freed) = prune_replays(&dir, keep, current, |id| {
            self.index_path(id).is_file()
        });
        if deleted > 0 {
            eprintln!(
                "[2dpsl] replays: {deleted} deleted, {freed} B freed, keeping {keep} in {}",
                dir.display()
            );
        }
        (deleted, freed)
    }

    /// Which path produced the demo set under this stamp — `local-parse` or `provider` — and what the
    /// parse cost: families, rows, the bytes it decompressed, and how long each half took.
    ///
    /// A separate file for the same reason `metadata.source` is one: `state.json` is rewritten by every
    /// run, so a fact recorded once has to live somewhere a run cannot overwrite. [`read_demo_source`]
    /// says `""` when nothing was recorded, and that is a real answer rather than a gap — a set written
    /// before this build has no producer recorded, and guessing which one it was is the kind of
    /// inference that later reads as a measurement.
    pub fn demo_source_path(&self, id: u64) -> PathBuf {
        self.match_dir(id).join("demo.source.json")
    }

    pub async fn set_demo_record(&self, id: u64, doc: &serde_json::Value) {
        let _ = self.write_json(&self.demo_source_path(id), doc).await;
    }

    pub fn read_demo_record(&self, id: u64) -> Option<serde_json::Value> {
        let raw = std::fs::read(self.demo_source_path(id)).ok()?;
        serde_json::from_slice(&raw).ok()
    }

    /// `local-parse`, `provider`, or `""` when no build recorded one.
    pub fn read_demo_source(&self, id: u64) -> String {
        self.read_demo_record(id)
            .and_then(|doc| {
                doc.get("source")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_string)
            })
            .unwrap_or_default()
    }

    /// The stamps this match has a demo index for, sorted. What `/match/{id}/status` reports, so a
    /// mismatch is visible as "dm2 is on disk, this reader speaks dm3" rather than as a silent refetch.
    ///
    /// dm2 kept its index at `matches/<id>/demo/index.json`, and this layout reads every subdirectory of
    /// a match as a stamp, so that one directory would be reported as a stamp called "demo". It is dm2 —
    /// named for the contract that wrote it, because the only thing this list is good for is telling a
    /// reader which grammar the bytes belong to, and "demo" tells it nothing.
    pub fn stamps_on_disk(&self, id: u64) -> Vec<String> {
        let mut stamps: Vec<String> = Vec::new();
        let Ok(entries) = std::fs::read_dir(self.match_dir(id)) else {
            return stamps;
        };
        for entry in entries.flatten() {
            if !entry.path().join("index.json").is_file() {
                continue;
            }
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            stamps.push(if name == LEGACY_DEMO_DIR { LEGACY_STAMP } else { name }.to_string());
        }
        stamps.sort();
        stamps.dedup();
        stamps
    }

    /// Nothing on disk for this match at all: no metadata, no state, nothing under any stamp. The
    /// difference between "this helper has never heard of that match" and "it has the match under
    /// another contract" is the difference a caller reads as an absence or as a version problem.
    pub fn holds_nothing(&self, id: u64) -> bool {
        !self.metadata_path(id).is_file()
            && !self.state_path(id).is_file()
            && self.stamps_on_disk(id).is_empty()
    }
    /// The three tables that are not per match: the map art, the hero list, the item list. Cached once,
    /// because a match cannot be drawn offline without the art and the icons.
    pub fn asset_path(&self, name: &str) -> PathBuf {
        self.root.join("assets").join(format!("{name}.json"))
    }

    /// The provider's quota gate, beside the matches rather than inside one: the limit is per IP, so the
    /// gate belongs to the store and not to a match. It is written when the gate closes and read on start,
    /// because a restart is not a licence to spend the window again — measured: a restart at 17:24 came up
    /// open, four announcements were each refused, and each refusal pushed the window forward.
    pub fn quota_path(&self) -> PathBuf {
        self.root.join("quota.json")
    }

    /// The names behind the `account_id`s a match carries. Not per match and not per stamp: a player is
    /// the same person in every game, and a name changes far more slowly than a query set.
    pub fn players_path(&self) -> PathBuf {
        self.root.join("players.json")
    }

    /// The provider key a reader pasted: one line, in the store, because the installer generates the service unit
    /// and nobody should have to reinstall to change a key. Read at start-up only, so a change needs a restart.
    pub fn api_key_path(&self) -> PathBuf {
        self.root.join("api-key")
    }

    /// The key, when the file holds one. A blank file, a file of comments and an absent file all mean "no key" —
    /// the same answer, because a key that is not there must not read as a bad one.
    pub fn read_api_key(&self) -> Option<String> {
        let raw = std::fs::read_to_string(self.api_key_path()).ok()?;
        for line in raw.lines() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            return Some(line.to_string());
        }
        None
    }

    /// Written through a temporary file and renamed, so a reader never sees half a document.
    pub async fn write_atomic(&self, path: &Path, bytes: &[u8]) -> Result<()> {
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        let tmp = path.with_extension(format!(
            "{}.tmp",
            path.extension().and_then(|e| e.to_str()).unwrap_or("bin")
        ));
        tokio::fs::write(&tmp, bytes).await?;
        tokio::fs::rename(&tmp, path).await?;
        Ok(())
    }

    pub async fn write_json(&self, path: &Path, value: &Value) -> Result<()> {
        // Compact, not pretty: a metadata document is ~1.4 MB of JSON and pretty-printing it costs 4x on disk
        // and 4x in the page's JSON.parse. Nothing reads these files by eye.
        self.write_atomic(path, serde_json::to_vec(value)?.as_slice())
            .await
    }

    pub async fn read_json(&self, path: &Path) -> Option<Value> {
        let raw = tokio::fs::read(path).await.ok()?;
        serde_json::from_slice(&raw).ok()
    }

    pub async fn set_state(&self, id: u64, state: &str, detail: &str) {
        // Merged, not replaced. A run rewrites this document several times, and a noted match carries the
        // pull schedule in it: overwriting the file would lose `noted_at` and `next_pull_at` on the first
        // state change, which is exactly when they matter.
        let path = self.state_path(id);
        let mut doc = self
            .read_json(&path)
            .await
            .filter(serde_json::Value::is_object)
            .unwrap_or_else(|| serde_json::json!({}));
        doc["match_id"] = serde_json::json!(id);
        doc["state"] = serde_json::json!(state);
        doc["detail"] = serde_json::json!(detail);
        // The stamp that produced this state. "ready" written under another contract is not this
        // reader's ready: the artifacts behind it are a grammar it cannot decode.
        doc["stamp"] = serde_json::json!(self.stamp);
        doc["updated_at"] = serde_json::json!(now());
        let _ = self.write_json(&path, &doc).await;
    }

    /// Record a match id the HUD announced mid-match, and nothing else.
    ///
    /// Mid-match there is nothing to fetch: the provider ingests after the match and Valve publishes the
    /// replay after that, so a fetch now is 404s against a quota of three an hour. The note is the id, when
    /// it was seen, and the first slot of the pull schedule — `/recent` answers from it immediately, and the
    /// schedule is what fetches the match once it plausibly exists.
    /// Returns whether a pull schedule is armed.
    ///
    /// A note is a *sighting*, not a verdict. The HUD hook cannot know what the store already holds, so it
    /// repeats its note whenever the id it reads changes, and a match can be noted after it was fetched by
    /// other means (the post-game page, a manual open, a replay parse). Two consequences, both in the merge
    /// below rather than in the caller:
    ///
    /// - a match that is already complete keeps `state: "ready"` and schedules nothing — overwriting it with
    ///   `noted` would tell the page to wait for work that is already done;
    /// - the earliest sighting wins, so a repeated note does not push the first slot forward, and a schedule
    ///   that is already armed (or spent) is left alone.
    ///
    /// `from` is where the caller says the id came from (see [`claim`]), and it is merged into `source` by
    /// strength rather than written over it: a note is a sighting, and the parameter is a claim about *which*
    /// kind of sighting. A weaker claim never takes a stronger one away — the hook re-noting an id the page
    /// already reported as clicked must not turn "the person clicked this match" into "the hook saw it".
    pub async fn note(&self, id: u64, noted_at: u64, from: &str) -> Result<bool> {
        let path = self.state_path(id);
        let mut doc = self
            .read_json(&path)
            .await
            .filter(Value::is_object)
            .unwrap_or_else(|| serde_json::json!({ "match_id": id }));

        let seen = doc.get("noted_at").and_then(Value::as_u64).unwrap_or(0);
        let noted = if seen == 0 { noted_at } else { seen.min(noted_at) };
        doc["match_id"] = serde_json::json!(id);
        doc["noted_at"] = serde_json::json!(noted);
        doc["stamp"] = serde_json::json!(self.stamp);
        doc["updated_at"] = serde_json::json!(now());
        // Provenance, by strength: whatever the document already holds wins unless the caller's claim is
        // stronger. Read before the write because `stronger` needs both, and keep the held string rather than
        // the rank so a value this build does not know is preserved instead of being normalised away.
        let held = doc.get("source").and_then(Value::as_str).map(str::to_string);
        doc["source"] = serde_json::json!(stronger(held.as_deref(), from));

        let pulls = doc.get("pulls").and_then(Value::as_u64).unwrap_or(0);
        let scheduled = doc.get("next_pull_at").and_then(Value::as_u64).unwrap_or(0);
        // `is_complete_sync` reads this stamp's own artifacts: a match finished under another grammar is not
        // finished for this reader, and keeps its schedule.
        if self.is_complete_sync(id) || doc.get("state").and_then(Value::as_str) == Some("ready") {
            doc["state"] = serde_json::json!("ready");
            doc["next_pull_at"] = serde_json::json!(0);
            doc["pulls"] = serde_json::json!(pulls);
            self.write_json(&path, &doc).await?;
            return Ok(false);
        }

        let next = if scheduled > 0 {
            scheduled
        } else if (pulls as usize) < PULL_SLOTS.len() {
            next_slot(noted, pulls as usize).unwrap_or(0)
        } else {
            0
        };
        doc["state"] = serde_json::json!("noted");
        doc["detail"] = doc
            .get("detail")
            .cloned()
            .unwrap_or_else(|| serde_json::json!(""));
        doc["pulls"] = serde_json::json!(pulls);
        doc["next_pull_at"] = serde_json::json!(next);
        self.write_json(&path, &doc).await?;
        Ok(next > 0)
    }

    /// Record where a caller says a match id came from, and nothing else.
    ///
    /// `/seen` is the fetch trigger, not a note: arming a pull schedule there would change what the route
    /// does (every trigger would become a scheduled pull, and `/recent` would start answering from a
    /// schedule nobody asked for). So this writes `source` and leaves `state`, `noted_at`, `pulls` and
    /// `next_pull_at` exactly as they were. A document that does not exist yet is created with
    /// `state: "unknown"`, which is what `/match/{id}/status` already answers for an id with no document at
    /// all — so recording a claim changes precisely one key in the answer, and the merge below means it
    /// cannot take a stronger claim away.
    pub async fn set_origin(&self, id: u64, wanted: &str) {
        let path = self.state_path(id);
        let mut doc = self
            .read_json(&path)
            .await
            .filter(Value::is_object)
            .unwrap_or_else(|| serde_json::json!({ "match_id": id, "state": "unknown" }));
        let held = doc.get("source").and_then(Value::as_str).map(str::to_string);
        doc["match_id"] = serde_json::json!(id);
        doc["source"] = serde_json::json!(stronger(held.as_deref(), wanted));
        let _ = self.write_json(&path, &doc).await;
    }

    /// Move a noted match's schedule: `pulls` attempts spent, and the next slot (`None` = no more).
    ///
    /// Merged into the same document as the state, so a restart reads the schedule back from one file and a
    /// ready match cannot be re-pulled: `next_pull_at` 0 is "nothing to do".
    pub async fn set_schedule(&self, id: u64, pulls: u64, next: Option<u64>) {
        let path = self.state_path(id);
        let mut doc = self
            .read_json(&path)
            .await
            .filter(serde_json::Value::is_object)
            .unwrap_or_else(|| serde_json::json!({ "match_id": id }));
        doc["pulls"] = serde_json::json!(pulls);
        doc["next_pull_at"] = serde_json::json!(next.unwrap_or(0));
        let _ = self.write_json(&path, &doc).await;
    }

    /// Every match the store has a directory for, sorted. The scheduler asks once a tick.
    pub fn match_ids(&self) -> Vec<u64> {
        let Ok(entries) = std::fs::read_dir(self.root.join("matches")) else {
            return Vec::new();
        };
        let mut ids: Vec<u64> = entries
            .flatten()
            .filter_map(|entry| entry.file_name().to_str().and_then(|n| n.parse().ok()))
            .collect();
        ids.sort_unstable();
        ids
    }

    /// The state document as it is on disk, for the scheduler and for `/status`.
    pub async fn state_doc(&self, id: u64) -> Option<serde_json::Value> {
        self.read_json(&self.state_path(id)).await
    }

    /// Metadata plus *this stamp's* demo index: what the page needs before it can draw anything. A match
    /// that is complete under another stamp is not complete here, and that is the whole point of the
    /// layout — a bump reads as a miss, kicks a job, and never serves rows the query grammar changed
    /// under.
    /// Whether the document on disk is a placeholder this helper wrote from the game's own screen.
    ///
    /// A capture is a board and nothing else: the post-game screen publishes finals, not positions, so a
    /// document rebuilt from it has no `match_paths` and the map has nothing to draw. That makes it worth
    /// *less* than a document Valve's host can produce for the same match — and it must not be mistaken for
    /// finished work.
    ///
    /// Measured 2026-12-15, which is why this exists: match 154432237 was captured from the screen at 23:11
    /// (`metadata.source` = console-log, no `match_paths`), an ingest salt for it was recorded at 23:58, and
    /// the helper called it complete and never asked again. The owner reopened the match and the map still
    /// said "needs positions" for a match that could already be fetched in full.
    ///
    /// The source is the test rather than the contents, because the source is the one fact that says who
    /// wrote the file — and because the funnel is self-closing: once Valve's host or the provider produces a
    /// document, `set_source` replaces the word and this stops being true, so nothing loops.
    pub fn board_only(&self, id: u64) -> bool {
        matches!(
            self.read_source(id).as_deref(),
            Some("console-log") | Some("game-live")
        )
    }

    /// A document worth not asking for again: on disk, and not one of our own board-only captures.
    pub fn has_final_document(&self, id: u64) -> bool {
        self.metadata_path(id).is_file() && !self.board_only(id)
    }

    pub async fn is_complete(&self, id: u64) -> bool {
        self.has_final_document(id) && tokio::fs::metadata(self.index_path(id)).await.is_ok()
    }

    pub fn is_complete_sync(&self, id: u64) -> bool {
        self.has_final_document(id) && self.index_path(id).is_file()
    }

    /// `(matches, bytes)` for `/health`, so the size the archive is holding is a number, not a guess.
    pub fn footprint(&self) -> (usize, u64) {
        fn walk(dir: &Path, bytes: &mut u64) {
            let Ok(entries) = std::fs::read_dir(dir) else {
                return;
            };
            for entry in entries.flatten() {
                let Ok(meta) = entry.metadata() else { continue };
                if meta.is_dir() {
                    walk(&entry.path(), bytes);
                } else {
                    *bytes += meta.len();
                }
            }
        }
        let mut count = 0usize;
        let mut bytes = 0u64;
        let dir = self.root.join("matches");
        if let Ok(entries) = std::fs::read_dir(&dir) {
            for entry in entries.flatten() {
                if entry.path().is_dir() {
                    count += 1;
                    walk(&entry.path(), &mut bytes);
                }
            }
        }
        // the shared tables count too: they are megabytes, and a size that hides them is not the size
        walk(&self.root.join("assets"), &mut bytes);
        (count, bytes)
    }
}

/// The provenance values this helper understands, weakest first.
///
/// The order is the merge rule: a claim only replaces what is already in `source` when it is stronger, so a
/// page cannot report "the person clicked this match" and then have the HUD's own repeated note downgrade it
/// to "the hook noticed an id".
///
/// - `click`: a person pointed at this match. The strongest thing a caller can say, because it is the only
///   one that means somebody chose it rather than that it happened to be there.
/// - `hud`: the game's own hook saw the id mid-match — today's default, and the weakest sighting that is
///   still a sighting.
/// - `list`: the id came out of an enumeration (a history sweep, a batch), i.e. no one and nothing looked at
///   this match in particular.
/// - `state`: the id came out of a document this helper already held. That is no claim at all, so it ranks
///   lowest and any real claim beats it.
///
/// `ledger` is here and deliberately *not* in [`claim`]: the ingest service's own record outranks every claim
/// above it, so once a document says `ledger`, no query string can take it away — and no query string can
/// set it either. Ranking it in this array is what makes that structural rather than a promise kept by hand.
const ORIGINS: [&str; 5] = ["state", "list", "hud", "click", "ledger"];

/// The rank of a provenance value. `None` for a value this build does not know — a document written by a
/// later build, or a hand-edited one — which ranks below everything rather than beside something.
fn origin_rank(value: &str) -> Option<usize> {
    ORIGINS.iter().position(|known| *known == value)
}

/// Whichever of the two claims is stronger; `held` wins a tie, so an equal claim never rewrites the file.
fn stronger(held: Option<&str>, wanted: &str) -> String {
    let held_rank = held.and_then(origin_rank).unwrap_or(0);
    let wanted_rank = origin_rank(wanted).unwrap_or(0);
    match held {
        Some(value) if held_rank >= wanted_rank => value.to_string(),
        _ => wanted.to_string(),
    }
}

/// What a caller named with `from=`, canonicalised, or `None` when it named nothing this helper accepts.
///
/// Absent and unrecognised are both "no claim", and the fallback stays with the caller rather than here:
/// `/note` supplies `hud`, which is the value it recorded on every call before this parameter existed, and
/// `/seen` supplies nothing, which is what keeps it a fetch trigger that records nothing when it is not
/// told where an id came from. `ledger` is unrecognised on purpose — asking for it is asking for a
/// provenance only the ingest service can have — and the rank in [`stronger`] is the second guard: even a
/// `hud` this function does return cannot displace a `ledger` already on disk.
pub fn claim(raw: Option<&str>) -> Option<&'static str> {
    match raw?.trim() {
        "hud" => Some("hud"),
        "click" => Some("click"),
        "list" => Some("list"),
        "state" => Some("state"),
        _ => None,
    }
}

/// When a noted match is pulled, in seconds after it was noted: +3, +8, +15, +25 and +40 minutes.
///
/// Not a poll loop, and not a spend: with a salt on this machine an attempt is a request to Valve's own replay
/// host, which costs nothing and is answered the moment the file exists. So the slots can afford to be generous
/// about how long Valve takes — measured on match 153785024, the metadata was still `503`/`404` at +3, +8 and +15
/// minutes and only appeared after **63** minutes. The five slots this used to have were all spent before it was
/// published, so the match arrived only because a page happened to ask an hour later. +3, +8, +15, +25, +40, +60
/// and +90 minutes it is.
pub const PULL_SLOTS: [u64; 7] = [180, 480, 900, 1500, 2400, 3600, 5400];

/// The epoch second of slot `pulls` (0-based), or `None` once the schedule is spent.
pub fn next_slot(noted_at: u64, pulls: usize) -> Option<u64> {
    PULL_SLOTS.get(pulls).map(|offset| noted_at + offset)
}

pub fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// `<root>/replays/{id}.dem.part` and `<root>/replays/{id}.dem`, or the same pair under
/// `POSTSTATS_REPLAY_DIR` when it is set. Named here rather than in `valve` so the layout stays in one place;
/// `valve` writes the bytes and `cache` says where.
pub fn replay_paths(root: &Path, id: u64) -> (PathBuf, PathBuf) {
    let dir = replay_dir_for(root);
    (
        dir.join(format!("{id}.dem.part")),
        dir.join(format!("{id}.dem")),
    )
}

/// Where a replay lives: `POSTSTATS_REPLAY_DIR` when it is set and non-empty, else `<root>/replays`.
///
/// Split out from [`replay_paths`] so the choice can be read once (`/health` reports it) and tested without
/// the process-wide environment: a replay is the one file in this store that is worth putting on another
/// disk.
pub fn replay_dir_for(root: &Path) -> PathBuf {
    std::env::var("POSTSTATS_REPLAY_DIR")
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| root.join("replays"))
}

/// How many replays to keep after a parse. `POSTSTATS_REPLAY_KEEP`, default 3: a replay is only needed until
/// it has been parsed, the CDN keeps it for 30 days anyway, and 310 MB apiece is the difference between a
/// usable disk and a full one.
pub fn replay_keep() -> usize {
    std::env::var("POSTSTATS_REPLAY_KEEP")
        .ok()
        .and_then(|value| value.trim().parse::<usize>().ok())
        .unwrap_or(3)
}

/// Keep the newest `keep` replays in `dir` by mtime, and delete the rest.
///
/// `current` is the match being parsed right now and is never a candidate; `has_artifacts` says whether a
/// match's parse produced the five artifacts, because a replay whose match has none is the only copy of that
/// match on this machine. Returns `(deleted, bytes freed)`. Deletion is best effort: a file that will not go
/// is counted as gone from the candidate list but not from the byte total, and says so.
pub fn prune_replays(
    dir: &Path,
    keep: usize,
    current: u64,
    has_artifacts: impl Fn(u64) -> bool,
) -> (usize, u64) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return (0, 0);
    };
    // Only whole replays are candidates: a `.part` is a download in flight, and its `.dem` sibling is not
    // even there yet.
    let mut seen: Vec<(u64, std::time::SystemTime, u64)> = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        let Some(stem) = name.strip_suffix(".dem") else {
            continue;
        };
        let Ok(id) = stem.parse::<u64>() else {
            continue;
        };
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        let at = meta.modified().unwrap_or(std::time::SystemTime::UNIX_EPOCH);
        seen.push((id, at, meta.len()));
    }
    // Newest first, so the survivors are the head of the list.
    seen.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
    let mut deleted = 0usize;
    let mut freed = 0u64;
    for (rank, (id, _, bytes)) in seen.iter().enumerate() {
        if rank < keep {
            continue;
        }
        if *id == current {
            continue;
        }
        // A download in flight for this match: its `.part` is still growing, and deleting the finished file
        // beside it would only make the next attempt start over.
        if dir.join(format!("{id}.dem.part")).is_file() {
            continue;
        }
        if !has_artifacts(*id) {
            continue;
        }
        match std::fs::remove_file(dir.join(format!("{id}.dem"))) {
            Ok(()) => {
                deleted += 1;
                freed += bytes;
            }
            Err(e) => eprintln!("[2dpsl] replays: could not delete {id}.dem: {e}"),
        }
    }
    (deleted, freed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, SystemTime};

    /// A directory of replays with staggered mtimes, and the ids whose parse produced artifacts.
    fn replays(name: &str, ids: &[(u64, u64)]) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("poststats-replays-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        for (idx, (id, secs)) in ids.iter().enumerate() {
            let path = dir.join(format!("{id}.dem"));
            // Distinct sizes so a freed-bytes total is checkable.
            std::fs::write(&path, vec![b'x'; 100 * (idx + 1)]).unwrap();
            let when = SystemTime::UNIX_EPOCH + Duration::from_secs(*secs);
            std::fs::File::options()
                .write(true)
                .open(&path)
                .unwrap()
                .set_modified(when)
                .unwrap();
        }
        dir
    }

    fn left(dir: &Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .flatten()
            .map(|e| e.file_name().to_string_lossy().to_string())
            .collect();
        names.sort();
        names
    }

    #[test]
    fn keep_two_leaves_the_two_newest_and_reports_what_went() {
        // mtimes 1..4 by id; the newest are 4 and 3.
        let dir = replays("keep2", &[(1, 1_000), (2, 2_000), (3, 3_000), (4, 4_000)]);
        let (deleted, freed) = prune_replays(&dir, 2, 99, |_| true);
        assert_eq!(deleted, 2);
        // id 1 is 100 B, id 2 is 200 B: the two oldest went.
        assert_eq!(freed, 300);
        assert_eq!(left(&dir), vec!["3.dem".to_string(), "4.dem".to_string()]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_replay_whose_match_has_no_artifacts_is_never_deleted() {
        // The only copy of a match on this machine, even when the keep count would say otherwise.
        let dir = replays("artifacts", &[(1, 1_000), (2, 2_000), (3, 3_000)]);
        let (deleted, _) = prune_replays(&dir, 0, 99, |id| id != 2);
        assert_eq!(deleted, 2);
        assert_eq!(left(&dir), vec!["2.dem".to_string()], "the match with no artifacts stays");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn the_replay_being_parsed_and_one_being_downloaded_are_never_deleted() {
        let dir = replays("guards", &[(1, 1_000), (2, 2_000), (3, 3_000)]);
        // 3 is still arriving: its `.part` is beside it.
        std::fs::write(dir.join("3.dem.part"), b"partial").unwrap();
        // 2 is the match being parsed right now; 1 is fair game.
        let (deleted, _) = prune_replays(&dir, 0, 2, |_| true);
        assert_eq!(deleted, 1);
        let names = left(&dir);
        assert!(names.contains(&"2.dem".to_string()), "the current match stays: {names:?}");
        assert!(names.contains(&"3.dem".to_string()), "a download in flight stays: {names:?}");
        assert!(!names.contains(&"1.dem".to_string()), "{names:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn keep_zero_deletes_everything_but_the_current_replay() {
        let dir = replays("keep0", &[(1, 1_000), (2, 2_000), (3, 3_000)]);
        let (deleted, freed) = prune_replays(&dir, 0, 1, |_| true);
        assert_eq!(deleted, 2);
        // ids 2 and 3 are 200 B and 300 B.
        assert_eq!(freed, 500);
        assert_eq!(left(&dir), vec!["1.dem".to_string()]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_partial_download_is_not_a_replay_and_a_missing_directory_is_not_an_error() {
        let dir = replays("partial", &[(1, 1_000)]);
        std::fs::write(dir.join("2.dem.part"), b"partial").unwrap();
        // Only 1.dem counts as a replay, and with keep 1 it survives.
        let (deleted, _) = prune_replays(&dir, 1, 99, |_| true);
        assert_eq!(deleted, 0);
        let (deleted, freed) = prune_replays(&dir.join("nowhere"), 0, 1, |_| true);
        assert_eq!((deleted, freed), (0, 0));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn the_replay_directory_is_the_store_unless_told_otherwise() {
        // `replay_dir_for` reads the environment, so the value is checked through the hint that matters:
        // a root with no override is `<root>/replays`.
        let root = Path::new("/tmp/poststats-store");
        let dir = replay_dir_for(root);
        if std::env::var("POSTSTATS_REPLAY_DIR").is_ok() {
            return; // the integration test owns the override; this one pins the default
        }
        assert_eq!(dir, root.join("replays"));
        let (part, done) = replay_paths(root, 7);
        assert_eq!(done, dir.join("7.dem"));
        assert_eq!(part, dir.join("7.dem.part"));
    }
}
