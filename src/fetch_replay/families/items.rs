//! `items`: the build, one row per purchase and sale, from `k_EUserMsg_ItemPurchaseNotification`.
//!
//! The scoreboard family has no room for a build — twelve players × three thousand purchases is not a row per second —
//! and a build is the one part of a document the page shows on every card. The replay carries it as an event stream:
//! 191 purchases in match 154432237, each naming the **player slot** directly (`userid` is a `CPlayerSlot`), the ability
//! or item id, and whether it was a sale. That is the document's `items[]` with true purchase times, minus two fields
//! the message does not carry: a price and the upgrade tree. A family that guessed a price from `CurrencyChanged` would
//! be inventing a join nobody has checked.
//!
//! `slot` is the document's own `player_slot` (the message's `userid` + 1), so a row lands on the same card the
//! document's row would. `sell` and `quickbuy` are the message's two flags. There is no `upgrade_id`: an id 0 item in a
//! tooltip would be a field the record never said, which is the mistake every absent column here is written to avoid.

use crate::fetch_replay::extract::Extractor;

pub struct Items;

impl Extractor for Items {
    fn id(&self) -> &'static str {
        "items"
    }

    /// A second is the resolution a purchase happened at.
    fn s(&self) -> i64 {
        1
    }

    /// Measured: 191 rows on match 154432237. A ceiling, like the other local families.
    fn est(&self) -> i64 {
        4_000
    }
}
