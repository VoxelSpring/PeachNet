//! PeachNet sends snapshots, reliable events and paced terrain over one QUIC connection.
//! See [Session::open] for the two-ended handshake and [simulation] for virtual links.
#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]

pub mod authority;
mod bandwidth;
pub mod history;
#[cfg(feature = "kcp")]
pub mod kcp_lane;
mod ordering;
pub mod prediction;
pub mod quic;
pub mod replication;
mod session;
pub mod simulation;

pub use ordering::{CommandCursor, Outcome};
pub use bandwidth::{ChunkBudget, ChunkStats};
pub use quinn;
pub use session::{MAX_SNAPSHOT_BYTES, Mode, Session, SessionConfig, Snapshot};
