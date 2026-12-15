//! `board`: the scoreboard itself, one row per player per second, read off `CCitadelPlayerController`.
//!
//! This is the family that takes the last provider *document* out of a match. `m_PlayerDataGlobal` carries health,
//! health max, regen, respawn timer, alive flag, level, hero, gold, net worth, AP, K/D/A, kill streak, last hits,
//! denies, NPC kills, hero / objective damage and both healing figures **per tick**, so the page does not have to
//! interpolate a ~3-minute series and the columns the audit found missing (`deaths`, `denies`, `last_hits`,
//! objective damage) stop being missing. Four things the document also carries, and no scoreboard can derive:
//!
//! * `slot` is `m_unLobbyPlayerSlot`, which is **the document's own `player_slot`** — verified player by player
//!   against a capture of the game's post-game screen on match 154432237, all twelve of twelve;
//! * `account` is `m_steamID − 76561197960265728`, so a row names the player and not the seat;
//! * `team` is already 0|1, the document's frame, because the wire's 2|3 → 0|1 mapping has been got wrong in this
//!   project once already and a reader should not have to repeat it;
//! * `x`/`y` are the hero pawn's position in the map frame every other family uses, at 1 Hz — which is what
//!   `match_paths` was, except that the replay has it at 64 Hz for all twelve players in 100 % of ticks.
//!
//! Names were read off a real replay by `replay-lab/inventory`'s `board_probe`, not remembered: `m_iDeaths` is not
//! `m_iPlayerDeaths`, and every scoreboard number is under the dotted field name `m_PlayerDataGlobal.` (a field name,
//! not a nested struct — `m_iGold` alone resolves to `None`). The two fields the probe found *absent* under that
//! prefix, `m_nAssignedLane` and `m_nOriginalLaneAssignment`, live on the controller itself.
//!
//! What it deliberately does not carry: item slots (`m_vecUpgrades`), ability levels
//! (`m_vecAbilityUpgradeState`) and imbuements are arrays on that same entity, and a row per player per second cannot
//! hold one. They are one row per slot per purchase and belong in a family of their own, not smuggled into this one.

use crate::fetch_replay::extract::Extractor;

pub struct Board;

impl Extractor for Board {
    fn id(&self) -> &'static str {
        "board"
    }

    /// One second. The sample rate is the family's definition: 64 rows a second would be 24 million for a match, to
    /// render a motion nobody can see.
    fn s(&self) -> i64 {
        1
    }

    /// A ceiling, like `minions`' — twelve players over an hour of match is 43 200 rows. Measured on match 154432237:
    /// twelve players × 1 994 s = 23 928 rows, and every one of the twelve had a sample in every second of the match.
    fn est(&self) -> i64 {
        25_000
    }
}
