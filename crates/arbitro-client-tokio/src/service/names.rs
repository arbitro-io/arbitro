//! How the stream, the consumers and the subjects of a service are called.
//! All clients agree on them.
//!
//! Methods live under `.m.` and replies under `._re.`, so the group that shares
//! the calls never gets a reply: it would hand it to any of its members. Not
//! under `._r.`: there every instance of the older clients has a consumer, and
//! the broker refuses one for all of them next to those.

/// Names in the broker take no dots, subjects do.
pub(super) fn stream(service: &str) -> String {
    format!("_svc-{service}")
}

pub(super) fn everything(service: &str) -> String {
    format!("_svc.{service}.>")
}

pub(super) fn workers(service: &str) -> String {
    format!("_svc-{service}-worker")
}

pub(super) fn repliers(service: &str) -> String {
    format!("_svc-{service}-reply")
}

/// What every method of `service` starts with.
pub(super) fn methods(service: &str) -> String {
    format!("_svc.{service}.m.")
}

/// What every reply to `service` starts with.
pub(super) fn replies(service: &str) -> String {
    format!("_svc.{service}._re.")
}

pub(super) fn call(service: &str, method: &[u8]) -> Vec<u8> {
    [methods(service).as_bytes(), method].concat()
}
