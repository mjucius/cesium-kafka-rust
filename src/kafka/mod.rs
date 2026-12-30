//! The Kafka clients: a thin, typed layer over librdkafka.
//!
//! All `unsafe` code in the crate lives here. The rules it follows:
//!
//! * librdkafka's error enum is read as a plain `i32`. A broker may send a code that this version
//!   does not know, and an unknown value in a Rust enum would be undefined behaviour.
//! * A consumer and its messages, and a producer and its topics, share one reference-counted
//!   native handle, so the handle always outlives them. They stay on one thread.
//! * Callbacks run on the calling thread, inside `poll`, `flush` and the transaction calls. They
//!   only record what happened. The log callback runs on any thread and only logs.

#![allow(unsafe_code)]

mod admin;
mod conf;
mod consumer;
mod error;
mod ffi;
mod producer;
pub mod props;
mod tpl;

pub use admin::{Admin, Spec, TopicFacts};
pub use consumer::{Consumer, GroupMetadata, HeaderView, Followed, Headers, Msg, PartitionQueue, Polled, Rebalance};
pub use error::{Error, code};
pub use producer::{Failure, Producer, Record, Topic};
pub use tpl::{Element, Offset, Partition};

/// Offsets with a special meaning to `seek` and `assign`.
pub const OFFSET_BEGINNING: i64 = -2;
/// "No offset": a partition with no commit, or no position yet.
pub const OFFSET_NONE: i64 = -1001;
