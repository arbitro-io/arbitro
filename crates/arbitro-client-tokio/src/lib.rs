//! The Rust client of the arbitro broker, on tokio.
//!
//! Start at [`Client::connect`]. The [README](https://github.com/arbitro-io/arbitro/tree/master/crates/arbitro-client-tokio)
//! has examples.
//!
//! Inside, a client is a handful of tasks around one socket:
//!
//! * the writer drains the rings of the publishers and writes many frames at
//!   once;
//! * the sender packs acks, nacks and requests, and puts them in one of those
//!   rings, in the order of the calls;
//! * the reader hands deliveries to the subscriptions and replies to whoever
//!   waits for them, and stops reading when nobody has room;
//! * the heartbeat notices a dead connection, and another task dials again.

#![doc(html_no_source)]
#![warn(missing_debug_implementations)]
// `create_stream` and `create_consumer` take what the wire takes. The builders
// are there for whoever wants names.
#![allow(clippy::too_many_arguments)]

pub mod ackstore;
pub mod client;
pub mod config;
pub mod consumer_builder;
pub mod cron;
pub mod error;
pub mod metrics;
pub mod queue;
pub mod service;
pub mod stream_builder;
pub mod workflow;

pub(crate) mod conn;
pub(crate) mod consume;
pub(crate) mod manage;
pub(crate) mod publish;
pub(crate) mod state;
pub(crate) mod transport;
pub(crate) mod unique;
pub(crate) mod workers;

/// The examples have to compile.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
pub struct Readme;
#[cfg(doctest)]
#[doc = include_str!("../../../README.md")]
pub struct ReadmeOfTheBroker;

#[doc(hidden)]
pub mod bench_helpers {
    pub use crate::state::seq::SeqAllocator;
}

/// For benches only. May change without notice.
#[doc(hidden)]
pub mod transport_internal {
    pub use crate::transport::frame::{
        WriteFrame, CONTROL_QUEUE_CAP, INLINE_CAP, WRITE_QUEUE_CAP,
    };
}

pub use ackstore::WalConfig;
pub use client::{BatchEntry, Client};
pub use config::{ClientConfig, KeepAlive, ReconnectPolicy};
pub use consume::message::Message;
pub use consume::{SubscribeBatchOutcome, SubscribeReject, SubscriptionHandle};
pub use consumer_builder::ConsumerBuilder;
pub use cron::{CronBuilder, CronContext, CronHandle};
pub use error::{ClientError, RequestResult};
pub use metrics::{ClientMetrics, ClientMetricsSnapshot};
pub use publish::PUBLISH_BATCH_MAX;
pub use queue::QueueOptions;
pub use service::{HandlerError, HandlerResult, Request, Service, ServiceBuilder, ServiceHandle};
pub use stream_builder::StreamBuilder;
pub use workflow::{
    ResumeContext, StepContext, StepOutcome, StepResult, TimeoutContext, WorkflowBuilder,
    WorkflowHandle,
};

pub use arbitro_proto::config::{
    AckPolicy, DeliverMode, DeliverPolicy, DiscardPolicy, JournalKind, RetentionPolicy,
};
pub use arbitro_proto::v2::ingress::pub_with_reply::{
    decode_reply_to, encode_reply_to, REPLY_TO_MAGIC,
};
pub use arbitro_proto::v2::manager::SubjectLimit;
