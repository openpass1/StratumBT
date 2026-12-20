//! Experimental BitTorrent v1 engine. Keep peer I/O separate from the
//! deterministic model so cancellation and disk completion can be reordered
//! freely in tests.

mod bencode;
pub mod dht;
pub mod magnet;
pub mod metadata;
pub mod metainfo;
pub mod network;
pub mod pex;
pub mod picker;
pub mod pieces;
pub mod storage;
pub mod tracker;
pub mod wire;
