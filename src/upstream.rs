//! The two upstream calls this app makes, and nothing else.
//!
//! `metadata` is the document the page already speaks. `demo/query` is a job: submit the eight
//! queries, poll, then download the parquet artifacts. Measured on 2026-12-13: 10 s in an empty
//! queue, 40 s behind two others, 2-3 of 2,500 units per hour, eight concurrent jobs, `job_id` is
//! derived from the query text so an identical resubmit returns the same job.
//!
//! Every call goes through one gate. The quota is per IP, not per match — measured on a 429 from this
//! machine: `{"type":"IP","quota":{"limit":3,"period":3600},"requests":20,"remaining":0,
//! "next_request_in":221}` — and a refused request counts, so asking again before the provider's own
//! number has passed is what held the counter at the cap (20 requests, 0 left). Nothing here sleeps and
//! retries: a 429 closes the gate, the caller stops, and the next attempt happens when someone opens a
//! match after the window.

use serde_json::Value;
use std::sync::Mutex;
use std::time::Duration;

pub const API: &str = "https://api.deadlock-api.com/v1";

/// What the provider said about its quota the last time it refused a request, plus when the gate it
/// implies reopens. One of these per process, because the limit is per IP.
#[derive(Clone, Debug, Default)]
pub struct Quota {
    /// Epoch seconds when the gate opens. 0 means open.
    pub until: u64,
    /// The wait the provider asked for, in seconds, as it was asked.
    pub wait: u64,
    pub limit: Option<i64>,
    pub period: Option<i64>,
    pub remaining: Option<i64>,
    /// When these numbers were learned, epoch seconds. The provider describes **one** window, so this is
    /// what `refresh` measures their age against: a `remaining: 0` from an hour ago is a statement about an
    /// hour ago, and a gate that keeps obeying it never asks again. 0 means "no idea when" — see `refresh`.
    pub said_at: u64,
}

impl Quota {
    pub fn open(&self) -> bool {
        self.until <= crate::cache::now()
    }

    /// Seconds until the gate opens, 0 when it is open. Recomputed, so a status document can count down
    /// instead of repeating the number it saw first.
    pub fn waiting(&self) -> u64 {
        self.until.saturating_sub(crate::cache::now())
    }

    /// The sentence `/match/{id}/status` carries, e.g.
    /// `provider quota: 3 per hour, 0 left, 221 s to wait`.
    pub fn describe(&self) -> String {
        let per = match self.period {
            Some(3600) => "hour".to_string(),
            Some(p) => format!("{p} s"),
            None => "window".to_string(),
        };
        let or_unknown = |v: Option<i64>| v.map(|n| n.to_string()).unwrap_or_else(|| "?".to_string());
        format!(
            "provider quota: {} per {per}, {} left, {} s to wait",
            or_unknown(self.limit),
            or_unknown(self.remaining),
            self.waiting()
        )
    }
}

#[derive(Debug)]
pub enum UpErr {
    /// 404 on submit: this match has no demo yet, and will not in the next second.
    NoDemo,
    /// 429, and the gate it closed. The caller must not ask again: this process is blocked until
    /// `quota.until`, and every other match with it.
    RateLimited(Quota),
    /// 400 naming one query: "Query 3 of 7". Carries the 0-based index to drop.
    DropQuery(usize),
    Api(String),
}

impl UpErr {
    pub fn is_limited(&self) -> bool {
        matches!(self, UpErr::RateLimited(_))
    }
}

impl std::fmt::Display for UpErr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            UpErr::NoDemo => write!(f, "no demo for this match"),
            UpErr::RateLimited(q) => write!(f, "rate limited: {}", q.describe()),
            UpErr::DropQuery(i) => write!(f, "the plan rejected query {}", i + 1),
            UpErr::Api(m) => write!(f, "{m}"),
        }
    }
}

pub struct Upstream {
    client: reqwest::Client,
    base: String,
    /// The reader's own provider key, when they pasted one. Sent as `X-API-KEY` and only to `base`: an artifact
    /// URL points at the provider's own bucket on another host, and a secret does not belong in that request.
    ///
    /// Why it matters here and not on the page: the provider's Steam-backed buckets are 2 requests an hour per IP
    /// and 20 an hour with a key. A fresh match's document is one of those requests, so three fresh matches in an
    /// hour is the whole allowance without one — which is exactly the wall this helper was built to stop hitting.
    key: Option<String>,
    quota: Mutex<Quota>,
    /// Where the gate is written, so a restart reads it back instead of starting open.
    quota_path: Option<std::path::PathBuf>,
    /// Requests started since this window opened. Not persisted: a restart before the window opens makes
    /// none at all, and a restart after it gets the one retry the provider asked for.
    spent: Mutex<u32>,
}

pub struct Submitted {
    pub job_id: String,
    pub status: String,
}

pub struct Polled {
    pub status: String,
    pub urls: Vec<String>,
    pub cost_units: i64,
}

/// One row of `/players/steam`, reduced to what the board draws: who it is, what they are called, and a
/// URL for the picture. The rest of the provider's fields (realname, country, profileurl) are not kept,
/// because nothing on this map renders them and a staler copy is worse than no copy.
pub struct Profile {
    pub account_id: u64,
    pub personaname: String,
    pub avatar: Option<String>,
}

/// The provider's numbers out of a 429, from the body it actually sends and falling back to
/// `Retry-After` and then to a minute.
///
/// The wait is read from `error.quota.next_request_in`, then `error.next_request_in` — where the measured
/// body puts it, nested one level above the quota object — and the old reader looked only at the top
/// level, so it always fell through to a hardcoded 20 s and re-asked the provider every 20 s inside a
/// window it had just been told lasted an hour. Clamped to one hour: a quota period is 3600 s, and a
/// shorter retry than the provider asked for spends the window it is trying to protect.
fn read_quota(retry_after: Option<u64>, text: &str) -> Quota {
    let doc: Value = serde_json::from_str(text).unwrap_or(Value::Null);
    let error = doc.get("error").cloned().unwrap_or(Value::Null);
    let quota = error
        .get("quota")
        .or_else(|| doc.get("quota"))
        .cloned()
        .unwrap_or(Value::Null);
    let number = |v: Option<&Value>| v.and_then(Value::as_u64);
    let wait = number(quota.get("next_request_in"))
        .or_else(|| number(error.get("next_request_in")))
        .or_else(|| number(doc.get("next_request_in")))
        .or(retry_after)
        .unwrap_or(60)
        .clamp(1, 3600);
    Quota {
        until: 0,
        wait,
        limit: quota.get("limit").and_then(Value::as_i64),
        period: quota.get("period").and_then(Value::as_i64),
        remaining: error
            .get("remaining")
            .and_then(Value::as_i64)
            .or_else(|| quota.get("remaining").and_then(Value::as_i64)),
        // The moment these numbers became true. Everything about them is scoped to the window they describe.
        said_at: crate::cache::now(),
    }
}

/// The key in the environment, if there is one worth sending. Trimmed, and an empty value is no key: a service
/// unit with `POSTSTATS_API_KEY=` and nothing after it must read as "none", not as a bad key.
fn env_key() -> Option<String> {
    let raw = std::env::var("POSTSTATS_API_KEY").ok()?;
    let key = raw.trim();
    if key.is_empty() {
        None
    } else {
        Some(key.to_string())
    }
}

impl Upstream {
    pub fn new() -> Self {
        // The one seam an acceptance run needs: point the helper at a dead port and prove a match still
        // finishes, because a local parse and a local document must not need the provider at all. Not a
        // knob for ordinary use — an unset or empty value is the real origin, as before.
        match std::env::var("POSTSTATS_API_BASE") {
            Ok(base) if !base.trim().is_empty() => Self::at(base.trim()),
            _ => Self::at(API),
        }
    }

    /// The same client pointed at another origin: the tests stand a stubbed provider on loopback, and a
    /// gate that can only be exercised by being refused for real cannot be tested at all.
    pub fn at(base: &str) -> Self {
        let client = reqwest::Client::builder()
            .user_agent(concat!("poststats-local/", env!("CARGO_PKG_VERSION")))
            .timeout(Duration::from_secs(60))
            .build()
            .expect("reqwest client");
        Self {
            client,
            base: base.trim_end_matches('/').to_string(),
            // The environment names one for a shell or a service unit; the store's `api-key` file is the one a
            // reader can paste into without editing a unit (see `App::over_all`).
            key: env_key(),
            quota: Mutex::new(Quota::default()),
            quota_path: None,
            spent: Mutex::new(0),
        }
    }

    /// Give the client a key, unless the environment already named one — an explicit variable outranks a file
    /// that may be older than it.
    pub fn keyed(mut self, key: Option<String>) -> Self {
        if self.key.is_none() {
            self.key = key.filter(|k| !k.trim().is_empty());
        }
        self
    }

    /// Whether a key is in use. Never the key itself: `/health` is a document a page and a screenshot read.
    pub fn has_key(&self) -> bool {
        self.key.is_some()
    }

    /// Keep the gate in this file, and read whatever is already there. The app wires this to
    /// `Cache::quota_path()`; `at()` alone leaves the gate in memory only, which is what a test wants.
    pub fn persisting(self, path: std::path::PathBuf) -> Self {
        self.reload(&path);
        Self {
            quota_path: Some(path),
            ..self
        }
    }

    /// Read the gate back. A deadline that has already passed loads as an open gate: the wait it carried
    /// was spent by the clock, not by a request.
    fn reload(&self, path: &std::path::Path) {
        let Ok(raw) = std::fs::read(path) else {
            return;
        };
        let Ok(doc) = serde_json::from_slice::<Value>(&raw) else {
            // A half-written or hand-edited file is not a reason to refuse to serve the map.
            return;
        };
        let number = |key: &str| doc.get(key).and_then(Value::as_u64);
        let signed = |key: &str| doc.get(key).and_then(Value::as_i64);
        let mut quota = Quota {
            until: number("until").unwrap_or(0),
            wait: number("wait").unwrap_or(0),
            limit: signed("limit"),
            period: signed("period"),
            remaining: signed("remaining"),
            said_at: number("said_at").unwrap_or(0),
        };
        if quota.open() {
            quota.until = 0;
            quota.wait = 0;
        }
        *self.quota.lock().expect("quota lock") = quota;
    }

    /// Written through a temporary file and renamed, like every other document in the store. Best effort:
    /// a gate that cannot be written still holds in memory for the life of the process.
    fn save(&self, quota: &Quota) {
        let Some(path) = &self.quota_path else {
            return;
        };
        let doc = serde_json::json!({
            "until": quota.until,
            "wait": quota.wait,
            "limit": quota.limit,
            "period": quota.period,
            "remaining": quota.remaining,
            "said_at": quota.said_at,
        });
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let tmp = path.with_extension("json.tmp");
        if std::fs::write(&tmp, serde_json::to_vec(&doc).unwrap_or_default()).is_ok() {
            let _ = std::fs::rename(&tmp, path);
        }
    }

    /// The origin this client speaks to, so callers that build a URL (the asset route) use the same one.
    pub fn base(&self) -> &str {
        &self.base
    }

    /// Notice that the window the provider described is over: zero the deadline and the wait, forget what it
    /// said about what was left, and let the new window spend its first request.
    ///
    /// Forgetting `remaining` is the whole point. It is the provider's word about *one* window, and keeping it
    /// past that window is not caution, it is a stall: `may_start` reads `remaining` before every start, so a
    /// `0` from an hour ago refused every request for the life of the process once `spent` had run once — which
    /// is exactly what happened here. Match `153824530` sat at `pulls: 0` for over an hour after its window
    /// reopened, and the helper answered "nothing to do" the whole time because it never asked.
    ///
    /// A `said_at` of 0 means the numbers' age is unknown — a gate file written before this field existed.
    /// Those are treated as expired: the only cost is the one retry the provider itself asked for, and the
    /// alternative is a gate that may never open again.
    fn refresh(&self) {
        let now = crate::cache::now();
        let opened = {
            let mut held = self.quota.lock().expect("quota lock");
            let mut opened = false;
            if held.until != 0 && held.until <= now {
                held.until = 0;
                held.wait = 0;
                opened = true;
            }
            let word_expired = match (held.remaining, held.said_at) {
                (Some(_), 0) => true,
                (Some(_), said_at) => now >= said_at.saturating_add(held.period.unwrap_or(3600).max(1) as u64),
                (None, _) => false,
            };
            if word_expired {
                held.remaining = None;
                held.limit = None;
                held.said_at = 0;
                opened = true;
            }
            opened
        };
        if opened {
            *self.spent.lock().expect("spend lock") = 0;
        }
    }

    /// What the gate looks like right now, with the wait recomputed.
    pub fn quota(&self) -> Quota {
        self.refresh();
        self.quota.lock().expect("quota lock").clone()
    }

    pub fn gated(&self) -> bool {
        !self.quota().open()
    }

    /// Whether one more request may be spent in this window.
    ///
    /// The first request of a window is always allowed: that is the retry the provider asked for. After
    /// that, only when the provider's last word leaves room — `remaining` above one. Unknown (it has not
    /// refused since this process started) does not veto, or four announcements would starve the queue;
    /// `0` does, because there is nothing left to spend, and `1` does, because a single request should not
    /// be gambled on a match that may need three.
    pub fn may_start(&self) -> bool {
        let quota = self.quota();
        if !quota.open() {
            return false;
        }
        if *self.spent.lock().expect("spend lock") == 0 {
            return true;
        }
        match quota.remaining {
            Some(left) => left > 1,
            None => true,
        }
    }

    /// Count a request that is about to be made, so the next `may_start` knows the window is in use.
    pub fn note_start(&self) {
        *self.spent.lock().expect("spend lock") += 1;
    }

    /// Refuse before the socket: while the gate is closed this process makes no request at all, not for
    /// this match and not for another one.
    fn guard(&self) -> Result<(), UpErr> {
        let quota = self.quota();
        if quota.open() {
            Ok(())
        } else {
            Err(UpErr::RateLimited(quota))
        }
    }

    fn close(&self, quota: Quota) {
        let held = {
            let mut held = self.quota.lock().expect("quota lock");
            held.until = crate::cache::now() + quota.wait;
            held.wait = quota.wait;
            held.limit = quota.limit.or(held.limit);
            held.period = quota.period.or(held.period);
            held.remaining = quota.remaining.or(held.remaining);
            held.said_at = crate::cache::now();
            held.clone()
        };
        // On disk before the next request can be attempted, so a crash between the refusal and the next
        // announcement cannot lose the window.
        self.save(&held);
    }

    /// One request, and the one place a 429 is recognised. Every method below differs only in what it
    /// does with a reply that arrived.
    async fn roundtrip(
        &self,
        req: reqwest::RequestBuilder,
        url: &str,
        what: &str,
    ) -> Result<reqwest::Response, UpErr> {
        // The key travels with the request that needed it and with nothing else: artifact downloads are signed
        // URLs on the provider's bucket, a different origin, and a secret has no business in that request.
        let req = match (&self.key, url.starts_with(&self.base)) {
            (Some(key), true) => req.header("X-API-KEY", key.as_str()),
            _ => req,
        };
        self.guard()?;
        // Counted here, where the socket is: a run that is answered from this machine's own copy never reaches
        // this function, so it never spends a window it did not use.
        self.note_start();
        let reply = req
            .send()
            .await
            .map_err(|e| UpErr::Api(format!("{what}: {e}")))?;
        if reply.status().as_u16() == 429 {
            let retry_after = reply
                .headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.trim().parse::<u64>().ok());
            let text = reply.text().await.unwrap_or_default();
            let quota = read_quota(retry_after, &text);
            self.close(quota.clone());
            return Err(UpErr::RateLimited(quota));
        }
        Ok(reply)
    }

    pub async fn metadata(&self, id: u64) -> Result<Value, UpErr> {
        let url = format!("{}/matches/{id}/metadata", self.base);
        let reply = self.roundtrip(self.client.get(&url), &url, "metadata").await?;
        let status = reply.status();
        if !status.is_success() {
            return Err(UpErr::Api(format!("metadata: HTTP {status}")));
        }
        reply
            .json::<Value>()
            .await
            .map_err(|e| UpErr::Api(format!("metadata: {e}")))
    }

    /// Many match *summaries* in one request.
    ///
    /// A summary is not a document: `match_id`, `start_time`, `duration_s`, the badges and the banned heroes, and no
    /// players — measured 2026-12-14 against this provider. `/matches/{id}/metadata` is the shape a board is drawn from,
    /// so this route cannot fill in a match for the page and is not used to (see [`crate::pipeline::App::prefetch`],
    /// which reads the free sources instead). It stays here because it is a truthful call with a real use: knowing which
    /// of a list of ids the provider holds.
    ///
    /// `limit` is set to the number of ids asked for, so an answer cannot carry matches nobody requested.
    pub async fn metadata_many(&self, ids: &[u64]) -> Result<Vec<Value>, UpErr> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let list: Vec<String> = ids.iter().map(u64::to_string).collect();
        let url = format!(
            "{}/matches/metadata?match_ids={}&limit={}",
            self.base,
            list.join(","),
            ids.len()
        );
        let reply = self.roundtrip(self.client.get(&url), &url, "metadata batch").await?;
        let status = reply.status();
        if !status.is_success() {
            return Err(UpErr::Api(format!("metadata batch: HTTP {status}")));
        }
        match reply.json::<Value>().await {
            Ok(Value::Array(rows)) => Ok(rows),
            Ok(_) => Err(UpErr::Api("metadata batch: not an array".into())),
            Err(e) => Err(UpErr::Api(format!("metadata batch: {e}"))),
        }
    }

    pub async fn submit(&self, id: u64, sql: &[String]) -> Result<Submitted, UpErr> {
        let body = serde_json::json!({ "match_id": id, "format": "parquet", "queries": sql });
        let reply = self
            .roundtrip(
                self.client
                    .post(format!("{}/matches/demo/query", self.base))
                    .json(&body),
                &format!("{}/matches/demo/query", self.base),
                "submit",
            )
            .await?;
        let status = reply.status();
        let text = reply.text().await.unwrap_or_default();

        if status.as_u16() == 404 {
            return Err(UpErr::NoDemo);
        }
        if status.as_u16() == 400 {
            // "Query 4 of 7: ..." names the family the demo's own schema refused.
            if let Some(at) = find_query_index(&text) {
                return Err(UpErr::DropQuery(at));
            }
        }
        if !(status.is_success()) {
            return Err(UpErr::Api(format!(
                "submit: HTTP {status} {}",
                first_chars(&text, 80)
            )));
        }
        let doc: Value = serde_json::from_str(&text)
            .map_err(|e| UpErr::Api(format!("submit: bad json: {e}")))?;
        let job_id = doc
            .get("job_id")
            .and_then(Value::as_str)
            .ok_or_else(|| UpErr::Api("submit: no job id".into()))?
            .to_string();
        let state = doc
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("queued")
            .to_string();
        Ok(Submitted { job_id, status: state })
    }

    pub async fn poll(&self, job_id: &str) -> Result<Polled, UpErr> {
        let reply = self
            .roundtrip(
                self.client
                    .get(format!("{}/matches/demo/query/{job_id}", self.base)),
                &format!("{}/matches/demo/query/{job_id}", self.base),
                "poll",
            )
            .await?;
        let status = reply.status();
        if !status.is_success() {
            return Err(UpErr::Api(format!("poll: HTTP {status}")));
        }
        let doc: Value = reply
            .json()
            .await
            .map_err(|e| UpErr::Api(format!("poll: {e}")))?;
        let state = doc
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let mut urls: Vec<String> = doc
            .get("result_urls")
            .and_then(Value::as_array)
            .map(|a| a.iter().filter_map(|v| v.as_str().map(str::to_string)).collect())
            .unwrap_or_default();
        if urls.is_empty() {
            if let Some(one) = doc.get("result_url").and_then(Value::as_str) {
                urls.push(one.to_string());
            }
        }
        let cost_units = doc.get("cost_units").and_then(Value::as_i64).unwrap_or(0);
        Ok(Polled { status: state, urls, cost_units })
    }

    /// Names for a whole board in one request. Repeated `account_ids` parameters are the provider's own
    /// batch spelling, and batching is not an optimisation here: the quota is three requests an hour, so
    /// one call per player would spend the window on a cosmetic lookup.
    pub async fn players(&self, ids: &[u64]) -> Result<Vec<Profile>, UpErr> {
        let params: Vec<(&str, String)> = ids
            .iter()
            .map(|id| ("account_ids", id.to_string()))
            .collect();
        let reply = self
            .roundtrip(
                self.client
                    .get(format!("{}/players/steam", self.base))
                    .query(&params),
                &format!("{}/players/steam", self.base),
                "players",
            )
            .await?;
        let status = reply.status();
        if !status.is_success() {
            return Err(UpErr::Api(format!("players: HTTP {status}")));
        }
        let rows: Value = reply
            .json()
            .await
            .map_err(|e| UpErr::Api(format!("players: {e}")))?;
        // A profile with no name is not a name: the caller keeps that id in `missing` rather than
        // painting an empty plate.
        Ok(rows
            .as_array()
            .map(|rows| {
                rows.iter()
                    .filter_map(|row| {
                        let account_id = row.get("account_id").and_then(Value::as_u64)?;
                        let personaname = row.get("personaname").and_then(Value::as_str)?;
                        if personaname.trim().is_empty() {
                            return None;
                        }
                        Some(Profile {
                            account_id,
                            personaname: personaname.to_string(),
                            avatar: row
                                .get("avatar")
                                .and_then(Value::as_str)
                                .map(str::to_string),
                        })
                    })
                    .collect()
            })
            .unwrap_or_default())
    }

    /// This account's own match history: `match_id`, `hero_id`, `start_time`, `match_duration_s`, `net_worth`, …
    ///
    /// One request for hundreds of rows, and the only source that can name a tile whose match this machine has never
    /// opened. It is billed against the provider's ClickHouse budget rather than the Steam bucket the single-match
    /// route draws on, and the caller keeps the answer on disk (`crate::pipeline::App::history`), so a page that walks
    /// a history does not spend a second request for the same rows.
    pub async fn history(&self, account_id: u64) -> Result<Vec<Value>, UpErr> {
        let url = format!("{}/players/{account_id}/match-history", self.base);
        let reply = self
            .roundtrip(self.client.get(&url), &url, "match-history")
            .await?;
        let status = reply.status();
        if !status.is_success() {
            return Err(UpErr::Api(format!("match-history: HTTP {status}")));
        }
        match reply.json::<Value>().await {
            Ok(Value::Array(rows)) => Ok(rows),
            Ok(_) => Err(UpErr::Api("match-history: not an array".into())),
            Err(e) => Err(UpErr::Api(format!("match-history: {e}"))),
        }
    }

    /// One GET that is not the API and not billed: art from the provider's asset bucket.
    ///
    /// It deliberately does not go through `roundtrip`, because that consults the quota gate — and the gate is about a
    /// match's *details*, not about a 3 KB hero portrait. An image that stopped loading because a metadata window was
    /// shut would be a bug with a confusing face. The caller whitelists the host; this only refuses non-https.
    pub async fn raw(&self, url: &str) -> Result<Vec<u8>, UpErr> {
        if !url.starts_with("https://") {
            return Err(UpErr::Api("raw: only https is fetched".into()));
        }
        let reply = self
            .client
            .get(url)
            .send()
            .await
            .map_err(|e| UpErr::Api(format!("image: {e}")))?;
        if !reply.status().is_success() {
            return Err(UpErr::Api(format!("image: HTTP {}", reply.status())));
        }
        reply
            .bytes()
            .await
            .map(|b| b.to_vec())
            .map_err(|e| UpErr::Api(format!("image: {e}")))
    }

    pub async fn bytes(&self, url: &str) -> Result<Vec<u8>, UpErr> {
        // The key is deliberately not attached: `url` is the provider's signed artifact host, not its API.
        let reply = self.roundtrip(self.client.get(url), url, "artifact").await?;
        if !reply.status().is_success() {
            return Err(UpErr::Api(format!("artifact: HTTP {}", reply.status())));
        }
        reply
            .bytes()
            .await
            .map(|b| b.to_vec())
            .map_err(|e| UpErr::Api(format!("artifact: {e}")))
    }
}

/// 1-based in the message, 0-based here.
fn find_query_index(text: &str) -> Option<usize> {
    let bytes = text.as_bytes();
    let needle = b"Query ";
    let at = bytes.windows(needle.len()).position(|w| w == needle)?;
    let rest = &text[at + needle.len()..];
    let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
    let n: usize = digits.parse().ok()?;
    Some(n.saturating_sub(1))
}

fn first_chars(text: &str, n: usize) -> String {
    text.chars().take(n).collect::<String>().replace('\n', " ")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The body this provider actually sent from this machine, copied verbatim.
    const MEASURED: &str = r#"{"status":429,"error":{"type":"IP","quota":{"limit":3,"period":3600},"requests":20,"remaining":0,"next_request_in":221}}"#;

    #[test]
    fn query_index_reads_the_providers_own_wording() {
        assert_eq!(find_query_index("Query 4 of 7: table not found"), Some(3));
        assert_eq!(find_query_index("Query 1 of 7: x"), Some(0));
        assert_eq!(find_query_index("no numbering here"), None);
    }

    #[test]
    fn the_measured_refusal_is_read_where_it_is_written() {
        // `next_request_in` sits under `error`, not at the top level. The reader before this one looked
        // only at the top level, found nothing, and used its 20 s fallback — inside a window the provider
        // had just said was 221 s. That is the tight loop that held `requests` at the cap.
        let quota = read_quota(None, MEASURED);
        assert_eq!(quota.wait, 221, "the provider's number, not the fallback");
        assert_eq!(quota.limit, Some(3));
        assert_eq!(quota.period, Some(3600));
        assert_eq!(quota.remaining, Some(0));
    }

    #[test]
    fn the_wait_falls_back_to_the_header_and_then_to_a_minute() {
        assert_eq!(read_quota(Some(40), "{}").wait, 40);
        assert_eq!(read_quota(None, "{}").wait, 60);
        assert_eq!(read_quota(None, "").wait, 60);
        // A number longer than a quota period is not a reason to ask sooner than asked.
        assert_eq!(read_quota(None, r#"{"error":{"next_request_in":86400}}"#).wait, 3600);
        // Nor is a zero.
        assert_eq!(read_quota(Some(0), "{}").wait, 1);
    }

    #[test]
    fn the_sentence_carries_the_numbers_a_page_would_otherwise_invent() {
        let mut quota = read_quota(None, MEASURED);
        quota.until = crate::cache::now() + quota.wait;
        let text = quota.describe();
        // The countdown is read one instant after it was set, so the number is pinned to its range and
        // the rest of the sentence exactly.
        let rest = text
            .strip_prefix("provider quota: 3 per hour, 0 left, ")
            .unwrap_or_else(|| panic!("not the expected sentence: {text}"));
        let seconds: u64 = rest
            .strip_suffix(" s to wait")
            .and_then(|n| n.parse().ok())
            .unwrap_or_else(|| panic!("no countdown in: {text}"));
        assert!((220..=221).contains(&seconds), "{text}");
    }

    #[test]
    fn a_quota_that_never_refused_is_an_open_gate() {
        let quota = Quota::default();
        assert!(quota.open());
        assert_eq!(quota.until, 0);
        assert!(quota.describe().starts_with("provider quota: ? per window, ? left,"));
    }
}
