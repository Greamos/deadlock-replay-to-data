//! Where Steam and Deadlock are on *this* machine, and the demos the game writes itself.
//!
//! **What this module does not do, and will not:** there is no GC client here, no Steam login, no game
//! memory read. Those are the ingest service's job, they are Linux-only, and they are the account exposure
//! the owner does not want. A demo that a player already downloaded is a file on disk, and reading a file
//! needs none of it — which is what makes this source work on Windows, where the ingest tool does not run
//! at all and the salt it would have fetched cannot exist.
//!
//! The install is found rather than assumed. It used to be the literal `~/.local/share/Steam/appcache/
//! httpcache`, which is wrong on this very machine: measured 2026-12-13, Steam's own library list puts
//! Deadlock in `/mnt/data/Games` (app `1422450`, 39,368,005,050 B) and `~/.local/share/Steam` holds only
//! the client. So: `$STEAM_ROOT`, else the first of `~/.steam/steam`, `~/.local/share/Steam`,
//! `~/.steam/root` that exists, then `steamapps/libraryfolders.vdf` for every library a game can live in.
//!
//! **A demo carries no match id.** The task that asked for this source assumed `localdemo::match_id()`
//! read the demo's header; it parses the file name instead, and the header does not have the id to read.
//! Measured on the real 475,620,752 B demo for match 144979884: `CDemoFileInfo.game_info` has neither the
//! `dota` nor the `cs` sub-message (`dota_match_id=None cs=false`), and the id appears **once** in the whole
//! 476 MB — as a protobuf varint at byte 242,771,135 inside `CCitadelUserMsgPostMatchDetails.match_details`,
//! which the demo crate exposes as an opaque `bytes` blob with no schema. A value you can only find by
//! already knowing it is not a way to identify a file. So this module matches a *known* id against the
//! file's name and never invents an id from one.

use std::path::{Path, PathBuf};
use std::sync::OnceLock;

/// The demo container `boon` reads, and the frame the game wraps it in: `ensure_replay` keeps what Valve
/// serves, which is zstd under a `.dem` name (measured: the store's own `144979884.dem` starts `28 b5 2f fd`).
pub const DEMO_MAGIC: &[u8] = b"PBDEMS2";
pub const ZSTD_MAGIC: [u8; 4] = [0x28, 0xb5, 0x2f, 0xfd];

/// How much of a file is read to decide whether it is a demo at all.
const HEAD: usize = 8;

/// What was found. Every field is optional because "Steam is not installed" is an ordinary answer, not a
/// failure — the helper still serves every cached match on a machine with no game on it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Install {
    /// The Steam client's own directory: the one whose `steamapps/libraryfolders.vdf` lists the libraries.
    pub root: Option<PathBuf>,
    /// Every library that file names, the root included.
    pub libraries: Vec<PathBuf>,
    /// `<library>/steamapps/common/Deadlock`.
    pub deadlock_root: Option<PathBuf>,
    /// `<deadlock_root>/game/citadel/replays`, resolved through the symlink the game ships.
    pub replays_dir: Option<PathBuf>,
    /// `<root>/appcache/httpcache`: Steam's record of the requests the game made.
    pub httpcache: Option<PathBuf>,
}

impl Install {
    /// The install of this process, found once. The answer cannot change while the helper runs, and the
    /// scan touches a handful of directories, so it is cached for the lifetime of the process.
    pub fn find() -> &'static Install {
        static FOUND: OnceLock<Install> = OnceLock::new();
        FOUND.get_or_init(|| {
            let hint = std::env::var("STEAM_ROOT")
                .ok()
                .filter(|v| !v.trim().is_empty())
                .map(PathBuf::from);
            locate(hint.as_deref())
        })
    }

    /// The demo files the game has written, by magic rather than by name: the names are the game's.
    pub fn replay_files(&self) -> Vec<PathBuf> {
        let Some(dir) = &self.replays_dir else {
            return Vec::new();
        };
        demos_in(dir)
    }

    /// The demo the game wrote for a known match, if it is there.
    ///
    /// The id comes from the caller, never from the file: see the module comment for why the header cannot
    /// supply it. A name is matched only when it carries the id as a whole number — `144979884.dem`,
    /// `144979884.dem.bz2`, `1422450_144979884.dem.bz2` — so a salt that happens to contain the digits is
    /// not mistaken for a match.
    pub fn demo_for(&self, id: u64) -> Option<PathBuf> {
        let dir = self.replays_dir.as_ref()?;
        demos_in(dir).into_iter().find(|path| name_carries(path, id))
    }
}

/// `name_carries` and nothing looser: the id as a run of digits bounded by non-digits.
fn name_carries(path: &Path, id: u64) -> bool {
    let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
        return false;
    };
    let wanted = id.to_string();
    let bytes = name.as_bytes();
    let mut from = 0usize;
    while let Some(at) = name[from..].find(&wanted) {
        let start = from + at;
        let end = start + wanted.len();
        let before_ok = start == 0 || !bytes[start - 1].is_ascii_digit();
        let after_ok = end >= bytes.len() || !bytes[end].is_ascii_digit();
        if before_ok && after_ok {
            return true;
        }
        from = end;
    }
    false
}

/// Every file in `dir` that starts with a demo's magic, in a stable order. A file that is neither
/// `PBDEMS2` nor a zstd frame is not a demo and is not returned — the caller logs it once.
pub fn demos_in(dir: &Path) -> Vec<PathBuf> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut out: Vec<PathBuf> = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        if looks_like_demo(&path) {
            out.push(path);
        } else if named_like_demo(&path) {
            // A file the game (or a player) named as a demo and that does not start with a demo's magic is
            // skipped rather than handed to a parser, and said so once: a folder scanned by a `/health`
            // poll would otherwise either hide the problem or fill the log with it.
            warn_once(&path);
        }
    }
    out.sort();
    out
}

/// Whether a name claims to be a demo: the two extensions Valve and the game use. A junk file called
/// `notes.txt` is not worth a line in the log; `144979884.dem` that fails the magic check is.
fn named_like_demo(path: &Path) -> bool {
    let name = path.file_name().and_then(|n| n.to_str()).unwrap_or_default();
    name.ends_with(".dem") || name.ends_with(".dem.bz2")
}

fn warn_once(path: &Path) {
    use std::collections::HashSet;
    use std::sync::Mutex;
    use std::sync::OnceLock;
    static SAID: OnceLock<Mutex<HashSet<PathBuf>>> = OnceLock::new();
    let said = SAID.get_or_init(|| Mutex::new(HashSet::new()));
    let mut said = said.lock().expect("steam warning lock");
    if said.insert(path.to_path_buf()) {
        eprintln!(
            "[2dpsl] steam: {} is named like a demo but does not start with one, skipped",
            path.display()
        );
    }
}

/// Whether a file a player downloaded is a demo: the container itself, or the zstd frame the game and
/// Valve both put under a `.dem` name. Anything else — a thumbnail, a half-written download, a text file
/// someone dropped in — is refused here rather than handed to a parser that would read 476 MB to find out.
pub fn looks_like_demo(path: &Path) -> bool {
    use std::io::Read;
    let Ok(mut file) = std::fs::File::open(path) else {
        return false;
    };
    let mut head = [0u8; HEAD];
    let read = file.read(&mut head).unwrap_or(0);
    let head = &head[..read];
    head.starts_with(DEMO_MAGIC) || head.starts_with(&ZSTD_MAGIC)
}

/// The roots a Steam client can be at, in the order they are tried, for one platform.
fn candidates() -> Vec<PathBuf> {
    let mut out = Vec::new();
    if cfg!(windows) {
        for key in ["PROGRAMFILES(X86)", "PROGRAMFILES", "LOCALAPPDATA"] {
            if let Ok(base) = std::env::var(key) {
                if !base.trim().is_empty() {
                    out.push(PathBuf::from(base).join("Steam"));
                }
            }
        }
    }
    let home = PathBuf::from(std::env::var("HOME").or_else(|_| std::env::var("USERPROFILE")).unwrap_or_else(|_| ".".into()));
    out.push(home.join(".steam").join("steam"));
    out.push(home.join(".local").join("share").join("Steam"));
    out.push(home.join(".steam").join("root"));
    out
}

/// Find the install, given an optional root the caller already knows (`$STEAM_ROOT`, or a test's tree).
pub fn locate(hint: Option<&Path>) -> Install {
    let root = match hint {
        // An explicit root is honoured even if it does not exist: a wrong `$STEAM_ROOT` should show up as
        // an install with paths and no demos, not as a silent fallback to a different Steam.
        Some(path) => Some(path.to_path_buf()),
        None => candidates().into_iter().find(|path| path.is_dir()),
    };
    let mut libraries = Vec::new();
    let mut httpcache = None;
    if let Some(root) = &root {
        httpcache = Some(root.join("appcache").join("httpcache")).filter(|path| path.is_dir());
        let vdf = root.join("steamapps").join("libraryfolders.vdf");
        libraries = library_paths(&vdf);
        if !libraries.iter().any(|library| library == root) {
            libraries.insert(0, root.clone());
        }
    }

    let mut deadlock_root = None;
    for library in &libraries {
        let candidate = library.join("steamapps").join("common").join("Deadlock");
        if candidate.is_dir() {
            deadlock_root = Some(candidate);
            break;
        }
    }
    let replays_dir = deadlock_root.as_ref().and_then(|root| replays_dir(root));

    Install {
        root,
        libraries,
        deadlock_root,
        replays_dir,
        httpcache,
    }
}

/// `<deadlock>/game/citadel/replays`, or the directory it points at.
///
/// The game ships `replays` as a symlink to `addons/replays` (measured on this machine: a 69-byte link at
/// `game/citadel/replays` → `game/citadel/addons/replays`). Both are accepted, and the resolved one is
/// returned when it exists, because a symlink that survives Steam's file checks today may not tomorrow.
pub fn replays_dir(deadlock_root: &Path) -> Option<PathBuf> {
    let citadel = deadlock_root.join("game").join("citadel");
    let link = citadel.join("replays");
    if let Ok(resolved) = std::fs::canonicalize(&link) {
        if resolved.is_dir() {
            return Some(resolved);
        }
    }
    let addons = citadel.join("addons").join("replays");
    if addons.is_dir() {
        return Some(addons);
    }
    // An empty replays directory is a real answer — the game creates it on first download — but a path
    // that does not exist at all is not a place to look.
    None
}

/// Every `"path"` in Valve's KeyValues text.
///
/// A small tolerant reader rather than a VDF dependency: the file is one quoted key and one quoted value
/// per line, with tabs and braces, and the only thing needed is the value after a `path` key. Measured on
/// this machine: 3 libraries, 1,209 B, one of them (`/mnt/data/Games`) never mentioned in the client's own
/// directory — which is exactly the library a hardcoded path misses.
pub fn library_paths(vdf: &Path) -> Vec<PathBuf> {
    let Ok(text) = std::fs::read_to_string(vdf) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    let mut lines = text.lines();
    while let Some(line) = lines.next() {
        let line = line.trim();
        // `"path"\t\t"/mnt/data/Games"` — one line, two quoted strings.
        let Some(rest) = line.strip_prefix('"') else {
            continue;
        };
        let Some((key, after)) = rest.split_once('"') else {
            continue;
        };
        if key != "path" {
            continue;
        }
        let after = after.trim_start();
        let Some(after) = after.strip_prefix('"') else {
            continue;
        };
        let Some((value, _)) = after.split_once('"') else {
            continue;
        };
        if !value.is_empty() {
            out.push(PathBuf::from(value));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn scratch(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("poststats-steam-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// A Steam root whose VDF points at a second library, which is where the game lives — the shape of this
    /// very machine, and the case a hardcoded client path gets wrong.
    fn tree(root: &Path, name: &str) {
        let library = root.join("elsewhere").join("games");
        let deadlock = library.join("steamapps").join("common").join("Deadlock");
        let addons = deadlock.join("game").join("citadel").join("addons").join("replays");
        fs::create_dir_all(&addons).unwrap();
        fs::create_dir_all(root.join("steamapps")).unwrap();
        fs::write(
            root.join("steamapps").join("libraryfolders.vdf"),
            format!(
                "\"libraryfolders\"\n{{\n\t\"0\"\n\t{{\n\t\t\"path\"\t\t\"{}\"\n\t}}\n\t\"1\"\n\t{{\n\t\t\"path\"\t\t\"{}\"\n\t}}\n}}\n",
                root.display(),
                library.display()
            ),
        )
        .unwrap();
        // The game's own layout: `replays` is a link to `addons/replays`.
        #[cfg(unix)]
        std::os::unix::fs::symlink(&addons, deadlock.join("game").join("citadel").join("replays"))
            .unwrap();
        fs::write(addons.join(name), b"PBDEMS2\0").unwrap();
        let _ = name;
    }

    #[test]
    fn the_library_file_is_read_for_every_path() {
        let root = scratch("vdf");
        tree(&root, "1.dem");
        let paths = library_paths(&root.join("steamapps").join("libraryfolders.vdf"));
        assert_eq!(paths.len(), 2, "{paths:?}");
        assert!(paths[1].ends_with("elsewhere/games"), "{paths:?}");
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn the_game_is_found_in_a_second_library_through_the_symlink() {
        let root = scratch("locate");
        tree(&root, "144979884.dem");
        let found = locate(Some(&root));
        assert_eq!(found.root.as_deref(), Some(root.as_path()));
        assert_eq!(found.libraries.len(), 2, "{:?}", found.libraries);
        let deadlock = found.deadlock_root.clone().expect("the game is in library 1");
        assert!(deadlock.ends_with("Deadlock"));
        let replays = found.replays_dir.clone().expect("the replays directory");
        assert!(replays.ends_with("addons/replays"), "resolved through the link: {replays:?}");
        assert_eq!(found.replay_files().len(), 1);
        assert!(found.demo_for(144979884).is_some(), "the id in the name is found");
        assert!(found.demo_for(1449798).is_none(), "a prefix of the id is not the id");
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn a_file_that_is_not_a_demo_is_not_a_replay() {
        let root = scratch("magic");
        tree(&root, "real.dem");
        let replays = locate(Some(&root)).replays_dir.unwrap();
        fs::write(replays.join("144979884.dem"), b"not a demo at all").unwrap();
        fs::write(replays.join("framed.dem"), ZSTD_MAGIC).unwrap();
        let files = demos_in(&replays);
        assert_eq!(
            files.len(),
            2,
            "the fake is skipped, the raw and the framed demos are not: {files:?}"
        );
        assert!(!files.iter().any(|p| p.ends_with("144979884.dem")));
        // And the wrong-magic file can never be adopted for that match, so a run is never handed it: the
        // match simply finds no demo and carries on to the next source.
        assert!(locate(Some(&root)).demo_for(144979884).is_none());
        assert!(locate(Some(&root)).demo_for(999).is_none());
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn no_steam_at_all_is_an_answer_not_a_failure() {
        let root = scratch("empty");
        let found = locate(Some(&root.join("nowhere")));
        assert!(found.deadlock_root.is_none());
        assert!(found.replays_dir.is_none());
        assert!(found.replay_files().is_empty());
        assert!(found.demo_for(1).is_none());
        let _ = fs::remove_dir_all(&root);
    }
}
