# replay → data — one Deadlock replay in, compact data out

`localdemo.exe` parses one Deadlock replay file (`.dem`) and writes thirteen parquet artifacts plus a `demo.json`
index: about **2.1 MB out of a 309 MiB replay, in about 5 seconds**. It runs offline, needs no install, and talks
to nothing. Two flags extend that: `--raw` writes every observation and every event the parse sees, and `--raw=all`
writes **every field of every entity of every class** in the match — 65.7 million rows of it.

Two files are enough: **`replay-to-data.cmd`** and **`localdemo.exe`** (both in this folder).

## What you need installed

Windows 10/11 on x64, and nothing else. No Python, no .NET runtime, no Rust, no Deadlock install, no companion
helper, no network. The exe is statically linked: the only DLLs it imports are Windows' own (`kernel32`,
`bcryptprimitives`, `ntdll`, the API-set CRT) — verified with `objdump -p`, not assumed from a build log.

To hand this to someone else: zip this folder (two files, 3 MiB), or attach `localdemo.exe` to a GitHub Release
next to a link to this README. There is nothing to install and nothing to configure on their machine.

## Get a replay file

In Deadlock: **Watch → open the match → Download Replay**. The game writes

```
...\steamapps\common\Deadlock\game\citadel\addons\replays\<match id>.dem      (a few hundred MB, starts with PBDEMS2)
```

A **compressed** copy (`.dem.bz2`, `.dem.zst`, e.g. what Steam's download cache holds) is not accepted — this
tool reads the plain file the game itself downloads. Fed one anyway, the parser says exactly that:

```
Error: checking the demo's magic bytes

Caused by:
    invalid demo file: magic bytes mismatch (expected PBDEMS2\0, got [40, 181, 47, 253, 164, 64, 13, 3])
```

`40 b5 2f fd` is zstd, `42 5a 68` (`BZh`) is bzip2. Unpack it first.

## Run it

Drag a `.dem` onto `replay-to-data.cmd`. Or, from a terminal:

```bat
replay-to-data.cmd "C:\demos\154432237.dem"
replay-to-data.cmd "C:\demos\154432237.dem" "D:\out"
```

- Output by default goes to `%LOCALAPPDATA%\2d-poststats\out\<match id>\` (or the folder in `POSTSTATS_OUT`).
- The wrapper opens that folder in Explorer when it finishes, and waits for a key so you can read the summary.
  For scripted use set `POSTSTATS_NO_OPEN=1` and `POSTSTATS_NO_PAUSE=1`.
- The match id comes from the leading digits of the file name; a file with no leading digits is written to `0`.
- Calling the exe directly works the same way, with no wrapper:
  `localdemo.exe "C:\demos\154432237.dem" "D:\out"` → `D:\out\154432237\`.

### On Linux or macOS

Same source, same output, but it has to be built there (there is no prebuilt Linux binary in this folder): with
Rust and a C toolchain installed, `cd companion && cargo build --release --bin localdemo`, then
`./target/release/localdemo match.dem out/`. Rust 1.100.1 and gcc built the copy here; zstd is compiled by `cc`,
so a C compiler is the only system dependency.

## What comes out

`demo.json` is the index the map page reads: the families and their sizes, the frame every `x`/`y` is in, the query
contract stamp, and the match's twelve player names — `players: [{slot, account, name}]`, read out of the replay's own
`userinfo` table, exactly as the file spells them (spaces and punctuation included). That is why a match opened from
these files needs no provider lookup for a name. The parquet files are each one flat table, `0.parquet` … `8.parquet`:

| # | family | what it is |
|---|--------------|---------------------------------------------------------------------------------|
| 0 | `creeps` | `CNPC_Trooper` positions averaged per side per 30 s bucket (`b`, `team`, `x`, `y`, `n`) |
| 1 | `creepsBoss` | the same for `CNPC_TrooperBoss` (30 s) |
| 2 | `neutrals` | `CNPC_TrooperNeutral`, grouped by camp, 60 s buckets |
| 3 | `objectives` | the four boss classes — tier-2, tier-3, barracks, mid boss — per team and kind, 60 s |
| 4 | `creepCells` | the same troopers folded per side into 2048-unit cells, 30 s: the heat/density layer |
| 5 | `minions` | every minion, unfiltered: `t` seconds, entity `idx`, `team`, `x`, `y` |
| 6 | `board` | the scoreboard, one row per player slot per sampled second: `team`, `hero`, `lane`, `level`, `hp`/`hp_max`, `gold`, `net`, `ap`, `kills`/`deaths`/`assists`, `last_hits`/`denies`, damage, healing, `x`, `y` (29 columns) |
| 7 | `items` | one row per item purchase and ability upgrade, with the purchase's `userid` resolved to a seat |
| 8 | `fow` | fog of war, one row per hero per second: the seeing `team`, position, and a `vis` flag |
| 9 | `deaths` | the kill feed: victim, killer, assisters, headshot |
| 10 | `result` | who won and each side's score — two rows, no time axis (`s: 0`) |
| 11 | `ziplines` | zipline node ownership over time: which side held which lane |
| 12 | `heroDamage` | damage dealt and taken per player, per source ability, per damage kind, 5 s buckets — **hero to hero only** |

Families 0–4 are the same five queries the provider's demo job runs, recomputed locally with the same schema;
5–12 exist only in the local parse. **Not produced locally:** the provider's `players`, `damage` and `kills`
families have no local equivalent as *families* — the twelve player names travel in `demo.json`, damage is the
`12.parquet` above in a local shape, and the kill feed is `9.parquet`.

The `--raw` and `--raw=all` dumps go in a `raw/` folder beside those files:

| flag | files | what it is |
|---|---|---|
| `--raw` | `raw/observations-NNNN.parquet`, `raw/events.parquet`, `raw/event_types.json` | every observation of the entities the families read (`tick`, `class`, `idx`, `x`, `y` — 3 965 539 rows) and every event (`tick`, `type` — 62 660 rows), with a census of each event's name, id and count |
| `--raw=all` | …plus `raw/fields-NNNN.parquet`, `raw/field_names.json` | every field of every entity of every class, one row per *change*: `tick, idx, serial, class, field, ty, comp, num, text`. 65 678 734 rows over 187 classes, and the names are the game's own dotted paths (`m_PlayerDataGlobal.m_iHealth`). `field_names.json` is the schema of the whole match, sorted, without decoding a row |

`--raw=all` runs a **second, unfiltered pass** over the file, because the artifacts' pass is told which dozen classes
to decode and a dump that claimed "everything" while showing only those would be the trap the flag exists to avoid.
It is a change log, not a snapshot: the state at any tick is the last row per `(idx, field)` at or before it.

Measured on one real match (`154432237`, 309 MiB, 127 662 ticks, ~43 min): 13 parquet files totalling
**2 170 785 B** plus a 2 004 B `demo.json`. Parse 5.3 s, peak RSS 347 MiB on the Linux build of the same source
(that figure is a Linux `/proc` measurement; the Windows build prints `peak rss n/a on this platform` because it
will not report a number it cannot read). `--raw` adds 44 MB and about 2 s. `--raw=all` adds 291 MB of field rows
and a second pass: 127 s and 490 MiB peak for the whole run.

The output is deterministic and identical across platforms: the 13 files written by this Windows exe hash the
same as the 13 files written by the Linux binary built from the same source (md5 of every file compared).

## What this does **not** do

It draws nothing, and it does not by itself put the data into the published map page. That page reads these
artifacts over HTTP from a helper on `http://127.0.0.1:47615`, and the routes it asks for are exactly three:

```
/health
/match/<match id>/demo.json
/match/<match id>/demo/<n>.parquet
```

So viewing this data on the map needs something answering those routes. Today that something is the companion
helper (`poststats-local.exe`, installed by `companion/install-windows.ps1`) — a much bigger install than this
tool, because it also reads Steam's cache and fetches matches. The page has no file picker and no drag-and-drop
of artifacts, and a page opened from `file://` cannot fetch across origins, so there is **no install-free
viewing route yet**. The three route names above are the whole gap: a static server for the output folder that
answers them would close it.

## Verified, and not verified

Verified on the machine this was built on (Linux, Wine 8.0 running the Windows exe and `cmd.exe`):

- the exe on a real 309 MiB replay: 13 files, exit 0, byte-identical to the Linux build's output;
- the wrapper by drag-path (argument), by double-click (no argument, one `.dem` in the folder), and its refusal
  to guess between two `.dem` files;
- its error paths: compressed input, missing `.dem`, missing exe — each prints its message and exits 2.

**Not verified:** a real Windows machine. Wine's `cmd.exe` is a reimplementation; the wrapper was rewritten
around two places where it differs from Microsoft's (`for %%F in ("*.dem")` does not expand there, and a lone
`!` in `echo` text is eaten by delayed expansion), so those two constructs are the ones to look at first if it
misbehaves on Windows. Also unverified on Windows: the Explorer hand-off (`start ""`), and the `peak rss n/a`
line, which only appears where there is no `/proc`.

## For maintainers: how the exe in this folder was built

```sh
# once per machine: rustup target add x86_64-pc-windows-gnu
#                    pacman -S --needed mingw-w64-gcc
# and in ~/.cargo/config.toml:
#   [target.x86_64-pc-windows-gnu]
#   linker = "x86_64-w64-mingw32-gcc"
#   ar = "x86_64-w64-mingw32-gcc-ar"

cd companion
CARGO_TARGET_DIR=~/.cache/poststats-target \
  cargo build --release --offline --target x86_64-pc-windows-gnu --bin localdemo
# -> x86_64-pc-windows-gnu/release/localdemo.exe   (3 473 408 B, PE32+ console x86-64, stripped)
```

Offline works because `valveprotos` — a git dependency that compiles Valve's `.proto` files with `protoc` — is
already vendored under `~/.cargo/git` with its build output cached, and `protoc` is on `PATH` (36.2 here).
Measured on this machine, 2026-12-15: **1 m 10 s from an empty target directory, offline**, and 3.8 s
incremental. Nothing in this crate needs network at build time beyond that first vendoring. The binary is *not*
bit-reproducible across build directories — the same source built into `/tmp/coldtarget` produced the same
3 473 408 B and a different hash — so compare behaviour, not checksums, when rebuilding.

The only source change made for sharing was in `companion/src/bin/localdemo.rs`: the header's `→` became `->`
(a `cmd.exe` window at code page 437 shows the arrow as mojibake) and `peak rss` reports `n/a` instead of
`0.0 MiB` where `/proc` does not exist.

`localdemo.exe` in this folder is a build artifact, not source: attach it to a GitHub Release rather than
committing it, so a rebuild does not sit in the history as a 3 MiB blob.
