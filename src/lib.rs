//! QUIC transport and repeatable network simulations for PeachCore.
#![forbid(unsafe_code)]

#[cfg(feature = "kcp")]
pub mod kcp_lane;
pub mod quic;
pub mod simulation;
