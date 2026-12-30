//! The durable schedule: a compacted topic with one record per pending entry, and its index.

pub mod index;
pub mod replica;
pub mod sidecar;
pub mod wire;
