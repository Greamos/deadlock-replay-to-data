//! Valve's replay host, read directly: the document the provider would have served, without the
//! provider, and the demo that sits under the same URL scheme.
//!
//! Measured on this machine and in the provider's own source:
//!
//!   * `http://replay{cluster}.valve.net/1422450/{match}_{metadata_salt}.meta.bz2` — no auth, no token.
//!     Every one of the 20 bodies Steam's httpcache holds here is 111 KB to 264 KB and loses nothing:
//!     decompressed it is the protobuf `CMsgMatchMetaData`, whose `match_details` is the
//!     `CMsgMatchMetaDataContents` the provider's `/v1/matches/{id}/metadata` returns.
//!   * Despite the name, the container is not bzip2 for newer matches. Valve kept the `.bz2` filename
//!     and switched to zstd; the provider's own `valve_replay.rs` dates the switch at 2026-07-20 19:00
//!     UTC and says older matches are still bzip2. All 20 cached bodies on this box are zstd
//!     (`28 b5 2f fd`), so the extension decides nothing and the magic bytes decide everything.
//!   * `.../{match}_{replay_salt}.dem.bz2` is the same host and ~289 MiB. zstd, `Range` supported, and
//!     the provider's demo route treats it as resumable: it keeps the compressed bytes and hands the
//!     frame to a bzip2/zstd sniff of its own rather than storing a decompressed twin.

use crate::salts::Salt;
use prost::Message;
use std::collections::BTreeMap;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

/// `28 b5 2f fd`: a zstd frame. The same four bytes for metadata and for demos.
pub const ZSTD_MAGIC: [u8; 4] = [0x28, 0xb5, 0x2f, 0xfd];
/// `BZh`: what `.bz2` used to mean here, and still means for matches before 2026-07-20 19:00 UTC.
pub const BZ2_MAGIC: [u8; 3] = [b'B', b'Z', b'h'];
/// `PBDEMS2`: the demo container `boon` reads. What is inside a zstd frame here, not what Valve ships.
pub const DEMO_MAGIC: &[u8] = b"PBDEMS2";

/// The largest demo worth decompressing onto the disk. Measured: 310,383,532 B of zstd is 475,620,752 B of
/// demo for match 144979884, so 2 GiB is slack on this game's own growth, not a limit anyone will hit.
const DECODED_CEILING: u64 = 2 * 1024 * 1024 * 1024;

/// A replay on disk, as a demo parser can read it.
#[derive(Debug)]
pub struct Decoded {
    /// The replay itself, or the decompressed twin.
    pub path: PathBuf,
    /// Whether `path` is a temporary this call created and the caller must delete.
    pub temp: bool,
    /// Bytes the parser will read: the frame's size, or the demo's.
    pub bytes: u64,
    /// How long the decompression took. 0 when there was nothing to decompress.
    pub ms: u128,
}

/// A replay on disk → a file a demo parser reads.
///
/// `ensure_replay` keeps what Valve serves, which is a zstd frame under a `.dem` name, and `boon` refuses
/// that outright: `magic bytes mismatch (expected PBDEMS2, got [40,181,47,253…])`. So a zstd frame is
/// streamed out to `dec` — streamed, not read into memory, because the two ends are 310 MB and 476 MB —
/// and the parser reads the twin. A file that already starts with `PBDEMS2` is passed through where it is.
///
/// The twin is not kept: measured on match 144979884, 310,383,532 B in and 475,620,752 B out, so keeping
/// both would be three quarters of a gigabyte per match for something that takes about a second to remake.
/// The caller deletes it; this only reports that it made one.
pub fn decode_replay(replay: &Path, dec: &Path) -> Result<Decoded, VErr> {
    use std::io::Write;
    let mut head = [0u8; 8];
    let mut file = std::fs::File::open(replay)
        .map_err(|e| VErr::Transport(format!("replay {}: {e}", replay.display())))?;
    let read = file
        .read(&mut head)
        .map_err(|e| VErr::Transport(format!("replay {}: {e}", replay.display())))?;
    let head = &head[..read];

    if head.starts_with(&ZSTD_MAGIC) {
        let started = std::time::Instant::now();
        let mut input = std::io::BufReader::new(
            std::fs::File::open(replay)
                .map_err(|e| VErr::Transport(format!("replay {}: {e}", replay.display())))?,
        );
        let mut output = std::io::BufWriter::new(
            std::fs::File::create(dec)
                .map_err(|e| write_err(format!("{}", dec.display()), e))?,
        );
        if let Err(e) = zstd::stream::copy_decode(&mut input, &mut output) {
            let _ = std::fs::remove_file(dec);
            // The failing side matters: `copy_decode` reports the *write* half too, and a full disk is not a
            // corrupt frame.
            if disk_full(&e) {
                return Err(VErr::Full(format!("decompressing {}: {e}", replay.display())));
            }
            return Err(VErr::Corrupt(format!("replay is not a readable zstd frame: {e}")));
        }
        if let Err(e) = output.flush() {
            let _ = std::fs::remove_file(dec);
            return Err(write_err(format!("{}", dec.display()), e));
        }
        drop(output);
        let bytes = std::fs::metadata(dec).map(|m| m.len()).unwrap_or(0);
        if bytes == 0 || bytes > DECODED_CEILING {
            let _ = std::fs::remove_file(dec);
            return Err(VErr::Refused("the frame decompresses to nothing usable"));
        }
        // A frame of something that is not a demo is caught here, in one read, instead of by the parser
        // halfway through 476 MB of it.
        let mut magic = [0u8; 8];
        let mut twin = std::fs::File::open(dec)
            .map_err(|e| VErr::Transport(format!("{}: {e}", dec.display())))?;
        let seen = twin.read(&mut magic).unwrap_or(0);
        if !magic[..seen].starts_with(DEMO_MAGIC) {
            let _ = std::fs::remove_file(dec);
            return Err(VErr::Corrupt(format!(
                "decompressed body is not a demo: starts {:02x?}",
                &magic[..seen.min(4)]
            )));
        }
        return Ok(Decoded {
            path: dec.to_path_buf(),
            temp: true,
            bytes,
            ms: started.elapsed().as_millis(),
        });
    }

    if head.starts_with(DEMO_MAGIC) {
        let bytes = std::fs::metadata(replay).map(|m| m.len()).unwrap_or(0);
        return Ok(Decoded {
            path: replay.to_path_buf(),
            temp: false,
            bytes,
            ms: 0,
        });
    }

    Err(VErr::Corrupt(format!(
        "neither a zstd frame nor PBDEMS2: starts {:02x?}",
        &head[..head.len().min(4)]
    )))
}

/// How far into a Steam httpcache record the body can start. Measured across the 20 records here: the
/// header is ~1.1 KB, so 8 KiB is slack, not a guess that has to grow.
const RECORD_HEAD: usize = 8192;

/// The largest metadata body worth decompressing. Measured: 360 KB to 426 KB of protobuf out of a file
/// of 111 KB to 264 KB. A frame that expands past this is not a match's metadata and is dropped rather
/// than held in memory.
const METADATA_CEILING: usize = 64 * 1024 * 1024;

/// The largest replay this will write. 289 MiB is the measured size; the cap exists so a wrong URL or a
/// hostile reply cannot fill the disk.
const REPLAY_CEILING: u64 = 400 * 1024 * 1024;

/// One download at a time, process-wide. A replay is 289 MiB; two at once is a disk and a link arguing
/// over nothing, and a page that announces four matches does not want four of them.
static DOWNLOADING: AtomicBool = AtomicBool::new(false);

#[derive(Debug)]
pub enum VErr {
    /// The CDN does not have it: a 404 means this match is past its ~30-day retention, or the salt is
    /// not the one that names a file there.
    NotFound,
    /// The bytes came back and are not what a `.meta.bz2` is: neither container's magic, or a protobuf
    /// that does not decode.
    Corrupt(String),
    /// The body is there but is not a document this reader can produce.
    Refused(&'static str),
    /// No answer, a timeout, a 5xx: anything that is not a statement about the match itself.
    Transport(String),
    /// The write end failed because the device has no room. Its own variant because it is the one failure
    /// that says nothing about the match: the same request works once space is freed, and reporting it as a
    /// corrupt body or a transport fault sends the reader looking in the wrong place.
    Full(String),
    /// Another replay is downloading. Not an error to report, a reason to come back.
    Busy,
    /// The replay path is off. 289 MiB per match is not a thing to do by default.
    NotEnabled,
}

impl std::fmt::Display for VErr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            VErr::NotFound => write!(f, "the CDN has no such file"),
            VErr::Corrupt(what) => write!(f, "unreadable body: {what}"),
            VErr::Refused(why) => write!(f, "{why}"),
            VErr::Transport(why) => write!(f, "{why}"),
            VErr::Full(why) => write!(f, "no space left: {why}"),
            VErr::Busy => write!(f, "another replay is downloading"),
            VErr::NotEnabled => write!(f, "replay downloads are off"),
        }
    }
}

/// Whether an I/O error is the device saying it has no room: `ENOSPC` (28) on Linux, `ERROR_DISK_FULL` (112) on
/// Windows, plus the kinds std already normalises. Measured need: a full disk while decompressing a replay used
/// to surface as `replay is not a readable zstd frame: No space left on device` — a corrupt-frame report for a
/// frame that was perfectly good — because the failing write was the twin's, not the decoder's.
pub fn disk_full(e: &std::io::Error) -> bool {
    matches!(
        e.kind(),
        std::io::ErrorKind::StorageFull | std::io::ErrorKind::QuotaExceeded
    ) || matches!(e.raw_os_error(), Some(28) | Some(112))
}

/// An I/O error on the write side, classified: a full disk is [`VErr::Full`], anything else is transport.
fn write_err(what: String, e: std::io::Error) -> VErr {
    if disk_full(&e) {
        VErr::Full(format!("{what}: {e}"))
    } else {
        VErr::Transport(format!("{what}: {e}"))
    }
}

pub struct Valve {
    /// Metadata and the small reads: a 60 s cap, because a `.meta.bz2` is a quarter of a megabyte.
    client: reqwest::Client,
    /// Demos: no total timeout, because 289 MiB at a bad moment is minutes and a half-read file is not
    /// a failure as long as `Range` can pick it up again.
    bulk: reqwest::Client,
    /// Set only by `at()`: the tests stand a stub in for `replay{cluster}.valve.net`.
    stub: Option<String>,
    /// Set only by `allowing_replays()`: `Some(true)` skips the environment flag, `Some(false)` refuses
    /// regardless of it. `None` is the helper's rule — the environment decides.
    allow: Option<bool>,
}

impl Valve {
    pub fn new() -> Self {
        Self::over(None)
    }

    /// Every cluster on one origin. A test cannot resolve `replay435.valve.net`, and the URL shape is
    /// the one thing worth keeping identical, so only the host is replaced.
    pub fn at(base: &str) -> Self {
        Self::over(Some(base.trim_end_matches('/').to_string()))
    }

    fn over(stub: Option<String>) -> Self {
        let client = reqwest::Client::builder()
            .user_agent(concat!("poststats-local/", env!("CARGO_PKG_VERSION")))
            .timeout(Duration::from_secs(60))
            .build()
            .expect("reqwest client");
        let bulk = reqwest::Client::builder()
            .user_agent(concat!("poststats-local/", env!("CARGO_PKG_VERSION")))
            .connect_timeout(Duration::from_secs(15))
            .build()
            .expect("reqwest bulk client");
        Self { client, bulk, stub, allow: None }
    }

    fn url(&self, cluster: u32, id: u64, salt: u32, extension: &str) -> String {
        match &self.stub {
            Some(base) => format!("{base}/{id}_{salt}.{extension}.bz2"),
            None => format!("http://replay{cluster}.valve.net/1422450/{id}_{salt}.{extension}.bz2"),
        }
    }

    /// Download replays without consulting `POSTSTATS_LOCAL_REPLAYS`.
    ///
    /// The flag exists because the *helper* must not start 289 MiB downloads on its own; `replay-fetch` is the
    /// program whose entire purpose is that download, and making it depend on an environment variable would
    /// mean `cargo run --bin replay-fetch -- 154432237` silently did nothing until someone exported one. Set
    /// explicitly rather than by the binary mutating its own environment, which is process-wide state a test
    /// in the same process would inherit.
    pub fn allowing_replays(mut self, on: bool) -> Self {
        self.allow = Some(on);
        self
    }

    /// The provider's `/v1/matches/{id}/metadata` document, produced from the CDN's own file.
    pub async fn metadata(&self, id: u64, salt: &Salt) -> Result<Vec<u8>, VErr> {
        let Some(metadata_salt) = salt.metadata_salt else {
            return Err(VErr::Refused("no metadata salt for this match"));
        };
        let url = self.url(salt.cluster, id, metadata_salt, "meta");
        let reply = self
            .client
            .get(&url)
            .send()
            .await
            .map_err(|e| VErr::Transport(format!("metadata: {e}")))?;
        if reply.status().as_u16() == 404 {
            return Err(VErr::NotFound);
        }
        if !reply.status().is_success() {
            return Err(VErr::Transport(format!("metadata: HTTP {}", reply.status())));
        }
        let frame = reply
            .bytes()
            .await
            .map_err(|e| VErr::Transport(format!("metadata: {e}")))?;
        decode_metadata(&frame)
    }

    /// Whether a replay may be downloaded at all. Off unless asked for: the file is 289 MiB, it is not
    /// what the page needs to draw anything, and a helper that quietly fills a disk is a bug.
    pub fn replays_enabled(&self) -> bool {
        if let Some(on) = self.allow {
            return on;
        }
        match std::env::var("POSTSTATS_LOCAL_REPLAYS") {
            Ok(v) => matches!(v.trim(), "1" | "true" | "yes"),
            Err(_) => false,
        }
    }

    /// Fetch `{id}.dem.bz2` into `done`, keeping what already arrived as `part` so `Range` can continue.
    ///
    /// The bytes are kept as Valve served them — a zstd frame under a `.dem` name — because that is the
    /// smaller file (289 MiB compressed, ~390 MiB decompressed), because `Range` resumes a compressed
    /// stream as easily as any other, and because the container is already sniffed by everything that
    /// reads a demo. Storing a decompressed twin would double the disk to save a decode.
    pub async fn ensure_replay(
        &self,
        id: u64,
        salt: &Salt,
        part: &Path,
        done: &Path,
    ) -> Result<u64, VErr> {
        if !self.replays_enabled() {
            return Err(VErr::NotEnabled);
        }
        let Some(replay_salt) = salt.replay_salt else {
            return Err(VErr::Refused("no replay salt for this match"));
        };
        if done.is_file() {
            let size = std::fs::metadata(done).map(|m| m.len()).unwrap_or(0);
            if starts_with_container(done) {
                return Ok(size);
            }
            // A file that does not begin with a container magic is a half-write from an older attempt.
            let _ = std::fs::remove_file(done);
        }
        if DOWNLOADING.swap(true, Ordering::AcqRel) {
            return Err(VErr::Busy);
        }
        let outcome = self.download(id, replay_salt, salt.cluster, part, done).await;
        DOWNLOADING.store(false, Ordering::Release);
        outcome
    }

    async fn download(
        &self,
        id: u64,
        replay_salt: u32,
        cluster: u32,
        part: &Path,
        done: &Path,
    ) -> Result<u64, VErr> {
        let url = self.url(cluster, id, replay_salt, "dem");
        if let Some(parent) = part.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|e| VErr::Transport(format!("replay: {e}")))?;
        }
        // Two attempts: one to resume, and one to start over when the server says the range it was
        // asked for is not the file it has (a 416 from a stale part).
        for attempt in 0..2 {
            let have = tokio::fs::metadata(part).await.map(|m| m.len()).unwrap_or(0);
            let mut request = self.bulk.get(&url);
            if have > 0 {
                request = request.header(reqwest::header::RANGE, format!("bytes={have}-"));
            }
            let reply = match request.send().await {
                Ok(reply) => reply,
                Err(e) => {
                    // A part with bytes in it is worth keeping: the next ask resumes from it.
                    return Err(VErr::Transport(format!("replay: {e}")));
                }
            };
            let status = reply.status();
            if status.as_u16() == 404 {
                return Err(VErr::NotFound);
            }
            if status.as_u16() == 416 && attempt == 0 {
                let _ = tokio::fs::remove_file(part).await;
                continue;
            }
            if !status.is_success() {
                return Err(VErr::Transport(format!("replay: HTTP {status}")));
            }
            // 206 continues the part; a 200 means the server ignored the range and is sending the whole
            // file, so the part is discarded rather than appended to.
            let append = status.as_u16() == 206 && have > 0;
            let mut file = if append {
                tokio::fs::OpenOptions::new()
                    .append(true)
                    .open(part)
                    .await
                    .map_err(|e| write_err("replay".into(), e))?
            } else {
                tokio::fs::File::create(part)
                    .await
                    .map_err(|e| write_err("replay".into(), e))?
            };
            let mut written = if append { have } else { 0 };
            let mut verified = append;
            let mut reply = reply;
            loop {
                let chunk = match reply.chunk().await {
                    Ok(Some(chunk)) => chunk,
                    Ok(None) => break,
                    Err(e) => return Err(VErr::Transport(format!("replay: body: {e}"))),
                };
                if !verified {
                    // The first bytes of the file decide whether this is a demo at all, before 289 MiB
                    // of it land on the disk.
                    verified = true;
                    if !chunk.starts_with(&ZSTD_MAGIC) {
                        drop(file);
                        let _ = tokio::fs::remove_file(part).await;
                        return Err(VErr::Corrupt("a .dem.bz2 that is not zstd".into()));
                    }
                }
                written += chunk.len() as u64;
                if written > REPLAY_CEILING {
                    drop(file);
                    let _ = tokio::fs::remove_file(part).await;
                    return Err(VErr::Refused("the reply is larger than a replay can be"));
                }
                use tokio::io::AsyncWriteExt;
                file.write_all(&chunk)
                    .await
                    .map_err(|e| write_err("replay".into(), e))?;
            }
            use tokio::io::AsyncWriteExt;
            file.flush()
                .await
                .map_err(|e| write_err("replay".into(), e))?;
            drop(file);
            if !verified {
                return Err(VErr::Corrupt("an empty reply".into()));
            }
            tokio::fs::rename(part, done)
                .await
                .map_err(|e| VErr::Transport(format!("replay: rename: {e}")))?;
            eprintln!("[2dpsl] match {id}: replay {written} B");
            return Ok(written);
        }
        Err(VErr::Transport("replay: the server would not continue or restart the file".into()))
    }
}

/// The bytes from a Steam httpcache record's body, or `None` if the record holds no container.
///
/// The record is a header of NUL-terminated strings (host, path, request headers, response headers)
/// followed by the body, and the body begins at the container magic. Measured across the 20 records
/// here, that is 1,095 to 1,111 bytes in — so the search is over the first [`RECORD_HEAD`] and not the
/// whole 111 KB to 264 KB.
pub fn body_of(record: &[u8]) -> Option<&[u8]> {
    let head = &record[..record.len().min(RECORD_HEAD)];
    let zstd = head.windows(4).position(|w| w == ZSTD_MAGIC);
    let bz2 = head.windows(3).position(|w| w == BZ2_MAGIC);
    let at = match (zstd, bz2) {
        (Some(z), _) => z,
        (None, Some(b)) => b,
        (None, None) => return None,
    };
    Some(&record[at..])
}

fn starts_with_container(path: &Path) -> bool {
    use std::io::Read;
    let Ok(mut file) = std::fs::File::open(path) else {
        return false;
    };
    let mut magic = [0u8; 4];
    matches!(file.read_exact(&mut magic), Ok(())) && magic == ZSTD_MAGIC
}

/// A `.meta.bz2` body → the JSON document the provider returns for `/v1/matches/{id}/metadata`.
///
/// Pure on purpose: the fixture tests hand it a real captured body and no network is involved.
pub fn decode_metadata(frame: &[u8]) -> Result<Vec<u8>, VErr> {
    let raw = decompress(frame)?;
    let wrapper = valveprotos::deadlock::CMsgMatchMetaData::decode(raw.as_slice())
        .map_err(|e| VErr::Corrupt(format!("CMsgMatchMetaData: {e}")))?;
    // The file is a wrapper, not the document: `match_details` holds the serialised
    // CMsgMatchMetaDataContents, one nesting level below what the provider serves.
    let details = wrapper
        .match_details
        .ok_or(VErr::Corrupt("CMsgMatchMetaData without match_details".into()))?;
    let contents = valveprotos::deadlock::CMsgMatchMetaDataContents::decode(details.as_slice())
        .map_err(|e| VErr::Corrupt(format!("CMsgMatchMetaDataContents: {e}")))?;
    let document = MetadataDocument {
        contents,
        hero_build_ids: BTreeMap::new(),
        pregame_hero_ids: BTreeMap::new(),
        banned_hero_ids: Vec::new(),
    };
    // Serialised from the struct, not from a `serde_json::Value`. `to_value` widens an `f32` to `f64`,
    // and the provider's document is then not reproduced: it writes `x_max: 9098.344` where a Value
    // round-trip writes `9098.34375` for the same float. Measured against the provider's own copy of
    // match 153386736: struct → 0 differences, Value → differences in every float.
    serde_json::to_vec(&document).map_err(|e| VErr::Corrupt(format!("serialising: {e}")))
}

/// What the provider returns: the contents flattened, plus three maps it joins from its own database.
///
/// The three extras are ClickHouse columns this helper has no way to compute — `hero_build_ids` and
/// `pregame_hero_ids` are `account_id → id` maps derived from demo analysis, and `banned_hero_ids` comes
/// from the demo's picks. They come back empty, which is a fact about this helper and not about the
/// match: the page reads them for cosmetics and no map path depends on them.
#[derive(serde::Serialize)]
struct MetadataDocument {
    #[serde(flatten)]
    contents: valveprotos::deadlock::CMsgMatchMetaDataContents,
    hero_build_ids: BTreeMap<u32, u64>,
    pregame_hero_ids: BTreeMap<u32, u32>,
    banned_hero_ids: Vec<u8>,
}

fn decompress(frame: &[u8]) -> Result<Vec<u8>, VErr> {
    let mut out = Vec::new();
    if frame.starts_with(&ZSTD_MAGIC) {
        let mut decoder = zstd::stream::read::Decoder::new(frame)
            .map_err(|e| VErr::Corrupt(format!("zstd: {e}")))?;
        (&mut decoder)
            .take(METADATA_CEILING as u64)
            .read_to_end(&mut out)
            .map_err(|e| VErr::Corrupt(format!("zstd: {e}")))?;
    } else if frame.starts_with(&BZ2_MAGIC) {
        bzip2::read::BzDecoder::new(frame)
            .take(METADATA_CEILING as u64)
            .read_to_end(&mut out)
            .map_err(|e| VErr::Corrupt(format!("bzip2: {e}")))?;
    } else {
        return Err(VErr::Corrupt(format!(
            "neither zstd nor bzip2: starts {:02x?}",
            &frame[..frame.len().min(4)]
        )));
    }
    if out.is_empty() {
        return Err(VErr::Corrupt("an empty body".into()));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("poststats-valve-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn a_zstd_magic_replay_is_decompressed_before_a_parser_sees_it() {
        // The 310 MB replay is not a fixture, but the container question is the whole function: a frame
        // whose payload is a demo has to come out as the demo, because `boon` refuses the frame itself
        // (`magic bytes mismatch (expected PBDEMS2, got [40,181,47,253…])`).
        let dir = scratch("decode");
        let replay = dir.join("7.dem");
        let twin = dir.join("7.dem.dec");
        let mut demo = DEMO_MAGIC.to_vec();
        demo.extend_from_slice(&[0u8; 64]);
        let frame = zstd::encode_all(&demo[..], 1).unwrap();
        std::fs::write(&replay, &frame).unwrap();
        assert_eq!(
            &std::fs::read(&replay).unwrap()[..4],
            &ZSTD_MAGIC[..],
            "valve.rs stores the frame as Valve serves it"
        );

        let decoded = decode_replay(&replay, &twin).expect("the frame decompresses");
        assert!(decoded.temp, "the twin is this call's to delete");
        assert_eq!(decoded.path, twin);
        assert_eq!(decoded.bytes, demo.len() as u64, "the demo's bytes, not the frame's");
        // No size relation is asserted here: 72 zero bytes compress to a dozen, so this frame is smaller
        // than its payload. On a real replay it is the other way round (310,383,532 B in, 475,620,752 B
        // out for match 144979884) — measured, and not something this toy frame can stand in for.
        let twin_bytes = std::fs::read(&decoded.path).unwrap();
        assert_eq!(
            &twin_bytes[..DEMO_MAGIC.len()],
            DEMO_MAGIC,
            "what the parser is handed is the demo"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_replay_that_is_already_a_demo_is_read_where_it_is() {
        // A file someone decompressed themselves is not copied again: the parser reads the original and
        // nothing is left behind on the way out.
        let dir = scratch("passthrough");
        let replay = dir.join("7.dem");
        let twin = dir.join("7.dem.dec");
        let mut demo = DEMO_MAGIC.to_vec();
        demo.extend_from_slice(&[1u8; 32]);
        std::fs::write(&replay, &demo).unwrap();

        let decoded = decode_replay(&replay, &twin).expect("a demo is readable as it is");
        assert!(!decoded.temp, "there is nothing to delete");
        assert_eq!(decoded.path, replay);
        assert_eq!(decoded.bytes, demo.len() as u64);
        assert_eq!(decoded.ms, 0);
        assert!(!twin.exists(), "no twin was made");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_frame_that_decompresses_to_something_else_leaves_no_twin() {
        // The dangerous case: valid zstd, not a demo. Caught in one read at the head of the twin instead
        // of by the parser halfway through 476 MB, and the twin does not survive the refusal.
        let dir = scratch("not-a-demo");
        let replay = dir.join("7.dem");
        let twin = dir.join("7.dem.dec");
        std::fs::write(&replay, zstd::encode_all(&b"not a demo at all"[..], 1).unwrap()).unwrap();

        let refused = decode_replay(&replay, &twin);
        assert!(matches!(refused, Err(VErr::Corrupt(_))), "{refused:?}");
        assert!(!twin.exists(), "a refused twin is removed, not left at 476 MB");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_file_that_is_neither_container_is_refused() {
        let dir = scratch("neither");
        let replay = dir.join("7.dem");
        std::fs::write(&replay, b"BZh9 this is bzip2, which no replay here is").unwrap();
        let refused = decode_replay(&replay, &dir.join("7.dem.dec"));
        assert!(matches!(refused, Err(VErr::Corrupt(_))), "{refused:?}");
        // And a file that is not there at all is a transport complaint, not a corrupt one.
        assert!(matches!(
            decode_replay(&dir.join("missing.dem"), &dir.join("x.dec")),
            Err(VErr::Transport(_))
        ));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn neither_container_magic_is_a_corrupt_body_and_not_a_panic() {
        assert!(matches!(decode_metadata(b"not a frame"), Err(VErr::Corrupt(_))));
        assert!(matches!(decode_metadata(b""), Err(VErr::Corrupt(_))));
    }

    #[test]
    fn a_zstd_frame_that_is_not_a_match_is_refused_rather_than_served() {
        // Valid zstd, invalid protobuf: the failure has to be a `Corrupt`, because that is what makes the
        // pipeline fall through to the provider instead of writing a broken document.
        let frame = zstd::encode_all(&b"\xff\xff\xff\xff"[..], 1).unwrap();
        assert!(matches!(decode_metadata(&frame), Err(VErr::Corrupt(_))));
    }

    #[test]
    fn the_container_is_found_in_a_record_by_its_magic_not_its_offset() {
        let mut record = vec![0u8; 1111];
        record.extend_from_slice(&ZSTD_MAGIC);
        record.extend_from_slice(&[1, 2, 3]);
        assert_eq!(body_of(&record).unwrap(), &[0x28, 0xb5, 0x2f, 0xfd, 1, 2, 3]);
        let mut bz = vec![0u8; 40];
        bz.extend_from_slice(b"BZh9payload");
        assert_eq!(body_of(&bz).unwrap(), b"BZh9payload");
        assert_eq!(body_of(b"a record with no body in it"), None);
    }

    #[test]
    fn the_replay_answers_no_to_a_match_without_a_salt_and_to_a_disabled_helper() {
        // No environment is set in the test process, so the replay path is off: the 289 MiB download is
        // not attempted by `cargo test` under any spelling.
        let valve = Valve::new();
        assert!(!valve.replays_enabled());
        let salt = Salt {
            cluster: 183,
            metadata_salt: Some(1),
            replay_salt: Some(2),
        };
        let dir = std::env::temp_dir().join(format!("poststats-replay-{}", std::process::id()));
        let (part, done) = crate::cache::replay_paths(&dir, 5);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let off = runtime.block_on(valve.ensure_replay(5, &salt, &part, &done));
        assert!(matches!(off, Err(VErr::NotEnabled)));
        assert!(!done.exists(), "nothing was written");

        let bare = Salt::default();
        assert!(matches!(
            runtime.block_on(valve.metadata(5, &bare)),
            Err(VErr::Refused(_))
        ));
    }

    #[test]
    fn the_url_is_the_one_measured() {
        let valve = Valve::new();
        assert_eq!(
            valve.url(183, 146_599_364, 476_647_888, "meta"),
            "http://replay183.valve.net/1422450/146599364_476647888.meta.bz2"
        );
        assert_eq!(
            valve.url(435, 153_265_357, 433_162_817, "dem"),
            "http://replay435.valve.net/1422450/153265357_433162817.dem.bz2"
        );
        // A test's stub replaces the host and keeps the path.
        assert_eq!(
            Valve::at("http://127.0.0.1:9/").url(183, 7, 8, "meta"),
            "http://127.0.0.1:9/7_8.meta.bz2"
        );
    }
}
