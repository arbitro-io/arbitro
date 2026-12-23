//! Transport layer — frame definitions, encoder, and the tasks that send,
//! write and read.

pub(crate) mod encode;
pub(crate) mod frame;
pub(crate) mod reader;
pub(crate) mod sender;
pub(crate) mod writer;
