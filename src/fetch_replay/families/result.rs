//! `result`: who won, and each side's score — the one fact a replay-only match could not state.
//!
//! With no metadata document, a match read from its replay answered "no winner in the record": the page's strip drew no
//! winner stamp and the CAREER panel counted the match as a loss (measured: 0/1 won where the document says 1/1). This
//! family is that sentence, in two rows — one per side.
//!
//! # Where the two facts come from, measured on match 154432237
//!
//! | column | source | what was measured |
//! |---|---|---|
//! | `win` | `CCitadelGameRulesProxy.m_pGameRules.m_iWinningTeam`, with `k_EUserMessage_GameOver` (346) as the fallback and the check | `-1` for 1 954 s of a 1 994 s match, then **2** (the wire's Amber); the message arrives once, at 1 954 s, naming the same 2. The document's `match_info.winning_team` is **0**, which is that 2 through the same 2\|3 → 0\|1 mapping `board` and `fow` apply |
//! | `score` | `CCitadelTeam.m_iScore` per side | Amber 51, Sapphire 34 at the final second, from 0 both at t=1, over 85 changes, **never falling** |
//!
//! # The score is the half that cannot be checked
//!
//! `match_info.team_score` is `[]` on every **mode 1** match this machine holds and non-empty only for street brawl
//! (**mode 4**), where it is rounds won — `[3, 2]`, `[0, 3]`. Counted over the 49 documents in
//! `~/.local/share/poststats-local/matches/`: 38 of mode 1 carry `[]`, 11 of mode 4 carry two numbers. The street-brawl
//! number is `CCitadelTeam.m_nStreetBrawlScore`, which is 0 for this whole match because this is not one. So `score`
//! here is the replay's own `m_iScore` with no document value to verify it against, and the honest statement is what
//! the replay shows: monotone over the match, and ahead for the side the two winner sources name.
//!
//! # Why two rows, and what a reader does with them
//!
//! One row per side: `team` is the same 0|1 `board` and `fow` publish, so a reader joins on it rather than on a column
//! name that means "side A" in this family and nothing anywhere else. The winner is `row.win == 1`; with no winner in
//! the record both rows carry 0 and a page says so — it never has to guess a side from a missing column.
//!
//! Readers: `examples/result_check.rs` compares the artifact with the document's `winning_team`.

use crate::fetch_replay::extract::Extractor;

pub struct MatchResult;

impl Extractor for MatchResult {
    fn id(&self) -> &'static str {
        "result"
    }

    /// **Zero, because this family has no time axis.** Two rows are two sides, not two seconds: a reader that bucketed
    /// them would be reading a series that does not exist. The page's index reader adopts a family's `s` only
    /// `if (Number(f.s) > 0)` (`js/page.js:2345`), so 0 is the value that says "no cadence" rather than lying with a 1.
    fn s(&self) -> i64 {
        0
    }

    /// Two sides is the row count by construction — not a ceiling and not an estimate. A replay with no team entities
    /// writes an empty artifact, which is the same "0 of 2" a reader can see.
    fn est(&self) -> i64 {
        2
    }
}
