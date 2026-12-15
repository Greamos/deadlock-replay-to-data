# deadlock-replay-to-data

**One Deadlock replay file in, thirteen Parquet artifacts out** — and, if you ask for it, **every field of every entity
in the match** as well. Offline, no account, no server, no API key. The replay stays on your disk; nothing is uploaded
and nothing is fetched.

This is the extractor half of a post-game map project — the half that turns a `.dem` into the tables a page or a
notebook can read. It ships as a Windows `.exe` for people who just want the data, and as a Rust crate for people who
want to read the source or build it themselves.

## Download

| file | what it is |
|---|---|
| `share/localdemo.exe` | the extractor, Windows x86-64, ~3 MB. Links only Windows' own DLLs: no Python, no .NET, no Rust, no VC++ redist |
| `share/replay-to-data.cmd` | drag a `.dem` onto it; writes the artifacts to `%LOCALAPPDATA%\2d-poststats\out\<match id>\` and opens that folder |
| `share/README.md` | the long version: where a replay comes from, every column, what is verified |

Or build it:

```sh
cargo build --release --bin localdemo
./target/release/localdemo match.dem out/                # → out/<match id>/demo.json + 0..12.parquet
./target/release/localdemo match.dem out/ --raw          # …plus raw/: every observation and every event
./target/release/localdemo match.dem out/ --raw=all      # …plus raw/fields-*.parquet: every field of every entity
```

Rust 1.88+ and a C compiler (zstd builds through `cc`). The first build needs network for one git dependency
(`valveprotos`, the .proto definitions); after that it builds offline.

## Where a replay comes from

A downloaded replay is kept at:

```
...\steamapps\common\Deadlock\game\citadel\addons\replays\<match id>.dem
```

A few hundred MB, and the file starts with `PBDEMS2`. A **compressed** copy (`.dem.bz2`, `.dem.zst` — what Steam's
download cache may hold) is refused by name, because a compressed body is a different file.

## What comes out

`demo.json` is the index: the families and their sizes, the frame every `x`/`y` is in, the query contract stamp, and the
match's twelve player names — `players: [{slot, account, name}]`, read out of the replay's own `userinfo` string table,
spelled exactly as the file spells them. That is why a match opened from these files needs no lookup for a name.

| file | family | what it is | rate |
|---|---|---|---|
| `0.parquet` | `creeps` | trooper centroid per side — an average position, not bodies | 30 s |
| `1.parquet` | `creepsBoss` | lane-boss centroid per side | 30 s |
| `2.parquet` | `neutrals` | neutral camp occupancy | 60 s |
| `3.parquet` | `objectives` | structure health per team and kind | 10 s |
| `4.parquet` | `creepCells` | the same troopers folded into 2 048-unit cells — the heat layer | 30 s |
| `5.parquet` | **`minions`** | **every minion, one row per body per second** (68 085 rows on a 33-minute match) | 1 s |
| `6.parquet` | `board` | the scoreboard: per player slot, team, hero, lane, level, hp, gold, net worth, K/D/A, last hits, denies, damage, healing, x, y | 1 s |
| `7.parquet` | `items` | every item purchase, sale and ability upgrade, with the purchase's `userid` resolved to a seat | on change |
| `8.parquet` | `fow` | the game's own minimap feed per team: what one side could see, per enemy hero | 1 s |
| `9.parquet` | `deaths` | the kill feed: victim, killer, assisters, headshot | per death |
| `10.parquet` | `result` | who won, and each side's score | one row per side |
| `11.parquet` | `ziplines` | zipline node ownership over time — which lane a side held | 1 s |
| `12.parquet` | `heroDamage` | damage dealt and taken per player, per source ability, per damage kind | 5 s |

Families `0`–`4` are the same five queries the deadlock-api demo job runs, recomputed locally with the same schema.
`5`–`12` exist only in this local parse — the provider has no route for them.

**On troopers:** `minions` is the accurate one — a row per body per second, straight out of the entity stream. The
`creeps`/`creepsBoss`/`creepCells` families are aggregates of the same thing (a centroid per side per 30 s bucket,
199 rows a match) and exist because a heat map wants a mean, not 68 000 dots. If you want individual troopers, use
`5.parquet` and ignore `0`, `1`, `4`.

Measured on one real match (154 432 237, 309 MiB, 127 662 ticks, 33 minutes): **118 289 rows / 2 170 785 B, 5.3 s,
peak RSS 347 MiB.** The output is deterministic and byte-identical across platforms.

## Is it right?

The artifacts are checked against the game's own post-game screen, not against themselves:

- **scoreboard** vs the game's board: 132 comparisons, 0 failures on two matches (seat, side, hero, lane, kills,
  deaths, assists, level, net worth, last hits, denies, and the team kill totals);
- **winner**: agrees with the game's own document (`winning_team`), and the score is carried from `CCItadelTeam.m_iScore`
  although that mode's document publishes `team_score: []`, so the tool prints that the number stands unverified;
- **build** vs the same board: 185 purchases and 59 sales compared, none invented;
- **kill feed**: 122 comparisons, 0 failures.

Two traps this file encodes, worth knowing before you read a coordinate:

1. **The artifacts are not in raw world coordinates.** Every `x`/`y` is `world + shift`, and `demo.json` publishes the
   shift. Subtract it before you plot against a map image. (The shift exists because the provider's SQL grid is offset;
   this tool keeps its schema so its rows and the provider's agree.)
2. **A structure's published position and the cables it stands beside are in different frames** in the map asset, by
   the same shift — so do not assume one correction fits every table.

## The full dump: `--raw` and `--raw=all`

The artifacts answer the questions a map page asks. The dump answers the ones nobody has asked yet, which is why it is
a flag and not the default: it is far bigger than the artifacts, and most of it is not interesting — until it is.

`--raw` writes `raw/` beside the artifacts:

| file | columns | what it is |
|---|---|---|
| `raw/observations-NNNN.parquet` | `tick, class, idx, x, y` | every observation of every entity the families read — 3 965 539 rows in 16 chunks |
| `raw/events.parquet` | `tick, type` | every event the pass was subscribed to, tick-ordered — 62 660 rows |
| `raw/event_types.json` | — | the census: each event by name and type id, with how often it fired |

`--raw=all` adds a **second, unfiltered pass** and one table per 250 000 rows of it:

| file | columns | what it is |
|---|---|---|
| `raw/fields-NNNN.parquet` | `tick, idx, serial, class, field, ty, comp, num, text` | every field of every entity of every class, one row per change — 65 678 734 rows in 263 chunks, 187 classes |
| `raw/field_names.json` | — | every class and every field name seen on it, sorted: the schema of the match without decoding a row |

What to know before you read one:

- **A row is a change, not a tick.** An entity holds about 120 fields and most do not move in a given packet, so the
  state at any tick is the last row per `(idx, field)` at or before it. An entity seen for the first time writes all of
  its fields; a slot reused by a new entity (`serial` changed) starts again rather than deltaing against the corpse.
- **`field` is the game's own dotted name** — `CBodyComponent.m_skeletonInstance.m_vecOrigin`,
  `m_PlayerDataGlobal.m_iHealth` — resolved through the demo's serializer. Nothing is invented.
- **`comp`** is the component of a vector (`0` for a scalar), **`num`** the value as a double, **`text`** what is not a
  number (a string, or a 64-bit integer beyond 2^53 that a double would round), and **`ty`** names the type (a `bool`
  is `num` 1/0).
- **The second pass is separate on purpose.** The artifacts are built from a pass told which dozen classes to decode; a
  dump that claimed "everything" while showing only those would be exactly the trap this flag exists to avoid.

Measured on the same match: **`--raw` is 3 965 539 observations plus 62 660 events, 44 MB, about 2 s extra.** **`--raw=all`
is 65 678 734 field rows / 291 MB over 187 classes, with 0 fields this build could not name; the whole run takes 127 s
and peaks at 490 MiB** — it reads the 309 MiB file twice — against **5.3 s and 347 MiB** for the artifacts alone.
Rows are Parquet with UTF8 string columns and SNAPPY compression, so `pandas.read_parquet` or `duckdb` opens them
directly.

## Licence

MIT for the code — see `LICENSE`. The *data* is not ours to license: a replay is Valve's, and these artifacts are
derived from it, so treat them the way you would treat a recording you made of a game.

The parsing stands on the shoulders of two projects: [`boon`](https://github.com/pizzaandcoffee/boon) for the demo
format, and [`deadlock-api`](https://github.com/deadlock-api/deadlock-api) for the protobuf definitions this crate
builds against. The map asset convention (`radius: 10752`, `left_relative`/`top_relative`) is theirs too.
