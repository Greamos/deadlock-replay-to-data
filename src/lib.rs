//! 2D-POSTSTATS Local — a helper that owns a match's data.
//!
//! The page stays hosted; this serves it the same document and the same eight demo artifacts from
//! disk, over loopback, so a match opens with what is already cached instead of waiting for the API
//! to ingest it.
//!
//! Three upstreams, in the order they are tried for a match's metadata: the salt ledger and Steam's
//! httpcache on this machine (which yield Valve's own `.meta.bz2`, no request), Valve's replay host
//! behind them (one request, no auth), and `api.deadlock-api.com` last (one request against a quota of
//! three an hour). The demo artifacts still come from the provider, which is the only thing that can
//! produce them.

pub mod fetch_replay;
pub mod localdemo;
pub mod cache;
pub mod fingerprint;
pub mod pipeline;
pub mod queries;
pub mod salts;
pub mod steam;
pub mod server;
pub mod upstream;
pub mod valve;
