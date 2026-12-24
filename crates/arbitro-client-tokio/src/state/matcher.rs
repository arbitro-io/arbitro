//! Which subjects a subscription wants, decided here for a fanout consumer.

/// Subject filter, classified once at subscribe time so the delivery path
/// never parses a pattern it could have parsed earlier.
pub(super) enum Matcher {
    /// No filter, or `>`. Accepts every subject.
    All,
    /// Literal, no wildcards. Slice equality compares length first.
    Exact(Box<[u8]>),
    /// Contains `*` or `>`. The only case that walks tokens.
    Pattern(Box<[u8]>),
}

impl Matcher {
    pub fn new(filter: &[u8]) -> Self {
        if filter.is_empty() || filter == b">" {
            return Matcher::All;
        }
        if filter.contains(&b'*') || filter.contains(&b'>') {
            return Matcher::Pattern(filter.into());
        }
        Matcher::Exact(filter.into())
    }

    #[inline]
    pub fn accepts(&self, subject: &[u8]) -> bool {
        match self {
            Matcher::All => true,
            Matcher::Exact(lit) => subject == &lit[..],
            Matcher::Pattern(p) => subject_matches(p, subject),
        }
    }
}

/// NATS-style subject match: `*` is one token, `>` is one-or-more tokens
/// and must be last.
fn subject_matches(pattern: &[u8], subject: &[u8]) -> bool {
    let mut p = pattern.split(|&b| b == b'.');
    let mut s = subject.split(|&b| b == b'.');
    loop {
        match (p.next(), s.next()) {
            (Some(b">"), Some(_)) => return true,
            (Some(pt), Some(st)) if pt == b"*" || pt == st => continue,
            (None, None) => return true,
            _ => return false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matcher_classifies_and_matches() {
        assert!(Matcher::new(b"").accepts(b"anything"));
        assert!(Matcher::new(b">").accepts(b"a.b.c"));
        assert!(Matcher::new(b"orders.created").accepts(b"orders.created"));
        assert!(!Matcher::new(b"orders.created").accepts(b"orders.updated"));
        assert!(Matcher::new(b"orders.*").accepts(b"orders.created"));
        assert!(!Matcher::new(b"orders.*").accepts(b"orders.a.b"));
        assert!(Matcher::new(b"orders.>").accepts(b"orders.a.b"));
        assert!(!Matcher::new(b"orders.*").accepts(b"payments.created"));
    }
}
