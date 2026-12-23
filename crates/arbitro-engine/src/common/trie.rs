//! SubjectTrie — arena-based subject matching tree.
//!
//! Stores patterns like `orders.*`, `orders.premium.>`, `>` and matches them
//! against concrete subjects like `orders.premium.meta`.
//!
//! Optimized for hardware sympathy:
//! - Arena-based (`Vec<TrieNode>` with `u32` indices) for cache locality.
//! - Iterative matching using a stack-allocated buffer (no recursion).
//! - A pattern is taken out on its own path: the others stay as they are.

use super::subject::next_token;
use foldhash::fast::FixedState;
use smallvec::SmallVec;
use std::collections::HashMap;
use std::fmt;

/// Inline stack capacity before `find_matches` spills to the heap. Covers
/// all but pathologically deep/branchy subject trees without allocating.
const STACK_INLINE_CAP: usize = 16;

/// Error returned when a subject pattern fails validation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PatternError {
    /// Pattern is empty (zero bytes).
    Empty,
    /// Consecutive dots produce an empty token (e.g. `orders..created`).
    EmptyToken,
    /// Tokens appear after `>`, which must be the last token
    /// (e.g. `orders.>.eu`).
    TokensAfterGt,
}

impl fmt::Display for PatternError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PatternError::Empty => write!(f, "pattern is empty"),
            PatternError::EmptyToken => {
                write!(f, "pattern contains empty token (consecutive dots)")
            }
            PatternError::TokensAfterGt => {
                write!(f, "`>` must be the last token in a pattern")
            }
        }
    }
}

impl std::error::Error for PatternError {}

/// Validate a subject pattern before insertion into the trie.
///
/// Rules enforced:
/// 1. Pattern must not be empty.
/// 2. No empty tokens (consecutive dots like `orders..created`).
/// 3. `>` must be the last token — trailing tokens are rejected
///    (e.g. `orders.>.eu` is invalid because `>` is greedy).
/// 4. `*` is allowed in any position (single-level wildcard).
pub fn validate_pattern(pattern: &[u8]) -> Result<(), PatternError> {
    if pattern.is_empty() {
        return Err(PatternError::Empty);
    }

    // Leading or trailing dot means an empty first/last token.
    if pattern[0] == b'.' || pattern[pattern.len() - 1] == b'.' {
        return Err(PatternError::EmptyToken);
    }

    let mut p = pattern;
    while !p.is_empty() {
        let (token, rest) = next_token(p);

        // Empty token means consecutive dots (e.g. `orders..created`).
        if token.is_empty() {
            return Err(PatternError::EmptyToken);
        }

        // `>` must be the final token — no more tokens after it.
        if token == b">" && !rest.is_empty() {
            return Err(PatternError::TokensAfterGt);
        }

        p = rest;
    }

    Ok(())
}

/// Node in the subject trie. Stored contiguously in arena.
#[derive(Clone)]
struct TrieNode<T> {
    /// Literal segments → child node index.
    literals: HashMap<Box<[u8]>, u32, FixedState>,
    /// `*` matches exactly one token → child node index.
    wildcard_star: Option<u32>,
    /// `>` matches one or more tokens.
    wildcard_gt: Vec<T>,
    /// Of the patterns that end exactly at this node.
    subs: Vec<T>,
}

impl<T> TrieNode<T> {
    fn new() -> Self {
        Self {
            literals: HashMap::default(),
            wildcard_star: None,
            wildcard_gt: Vec::new(),
            subs: Vec::new(),
        }
    }

    /// The child that `token` of a pattern leads to.
    fn child(&self, token: &[u8]) -> Option<u32> {
        match token {
            b"*" => self.wildcard_star,
            literal => self.literals.get(literal).copied(),
        }
    }

    fn is_empty(&self) -> bool {
        self.literals.is_empty()
            && self.wildcard_star.is_none()
            && self.wildcard_gt.is_empty()
            && self.subs.is_empty()
    }
}

/// Arena-based subject trie. All nodes in a contiguous `Vec`.
#[derive(Clone)]
pub struct SubjectTrie<T> {
    nodes: Vec<TrieNode<T>>,
    /// Nodes that no pattern needs any more, for the next ones that do.
    free: Vec<u32>,
}

impl<T> SubjectTrie<T> {
    pub fn new() -> Self {
        Self {
            nodes: vec![TrieNode::new()],
            free: Vec::new(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.nodes[0].is_empty()
    }

    /// Put `value` under a pattern. Management path — may allocate.
    pub fn insert(&mut self, pattern: &[u8], value: T) {
        let mut curr = 0usize;
        let mut p = pattern;

        while !p.is_empty() {
            let (token, rest) = next_token(p);
            if token == b">" {
                self.nodes[curr].wildcard_gt.push(value);
                return;
            }
            curr = match self.nodes[curr].child(token) {
                Some(next) => next as usize,
                None => self.grow(curr, token),
            };
            p = rest;
        }

        self.nodes[curr].subs.push(value);
    }

    /// A new child of `parent`, for `token` of a pattern.
    fn grow(&mut self, parent: usize, token: &[u8]) -> usize {
        let idx = self.free.pop().unwrap_or_else(|| {
            self.nodes.push(TrieNode::new());
            self.nodes.len() as u32 - 1
        });
        match token {
            b"*" => self.nodes[parent].wildcard_star = Some(idx),
            literal => _ = self.nodes[parent].literals.insert(literal.into(), idx),
        }
        idx as usize
    }

    /// Of what is under `pattern`, leave what `keep` says, and drop the nodes
    /// that only the rest needed. Costs the length of the pattern.
    pub fn retain(&mut self, pattern: &[u8], keep: impl FnMut(&T) -> bool) {
        let mut path: SmallVec<[(usize, &[u8]); STACK_INLINE_CAP]> = SmallVec::new();
        let mut curr = 0usize;
        let mut p = pattern;

        while !p.is_empty() {
            let (token, rest) = next_token(p);
            if token == b">" {
                break;
            }
            let Some(next) = self.nodes[curr].child(token) else {
                return;
            };
            path.push((curr, token));
            curr = next as usize;
            p = rest;
        }
        match p {
            [] => self.nodes[curr].subs.retain(keep),
            _ => self.nodes[curr].wildcard_gt.retain(keep),
        }

        while let Some((parent, token)) = path.pop() {
            if !self.nodes[curr].is_empty() {
                return;
            }
            match token {
                b"*" => self.nodes[parent].wildcard_star = None,
                literal => _ = self.nodes[parent].literals.remove(literal),
            }
            self.free.push(curr as u32);
            curr = parent;
        }
    }

    /// Everything that is under some pattern.
    pub fn values_mut(&mut self) -> impl Iterator<Item = &mut T> {
        self.nodes
            .iter_mut()
            .flat_map(|n| n.wildcard_gt.iter_mut().chain(&mut n.subs))
    }

    /// Match a subject against the trie. Calls `on_match` for each hit.
    ///
    /// Hot path — iterative, stack-allocated for the common case. Spills
    /// to the heap only for pathologically deep/branchy subjects
    /// (> `STACK_INLINE_CAP` simultaneous frontier nodes) instead of
    /// silently dropping matches like a fixed-size array would (ROB-14).
    #[inline]
    pub fn find_matches<F>(&self, subject: &[u8], mut on_match: F)
    where
        F: FnMut(&T),
    {
        let mut stack: SmallVec<[(u32, &[u8]); STACK_INLINE_CAP]> = SmallVec::new();
        stack.push((0u32, subject));

        while let Some((node_idx, sub)) = stack.pop() {
            let node = &self.nodes[node_idx as usize];

            // `>` at this level matches everything remaining
            if !sub.is_empty() {
                node.wildcard_gt.iter().for_each(&mut on_match);
            }

            // Terminal: all tokens consumed
            if sub.is_empty() {
                node.subs.iter().for_each(&mut on_match);
                continue;
            }

            let (token, rest) = next_token(sub);

            // Exact literal child
            if let Some(&idx) = node.literals.get(token) {
                stack.push((idx, rest));
            }

            // `*` wildcard child
            if let Some(idx) = node.wildcard_star {
                stack.push((idx, rest));
            }
        }
    }
}

impl<T> Default for SubjectTrie<T> {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn collect(trie: &SubjectTrie<u32>, subject: &[u8]) -> Vec<u32> {
        let mut out = Vec::new();
        trie.find_matches(subject, |id| out.push(*id));
        out.sort();
        out
    }

    #[test]
    fn a_pattern_is_taken_out_and_the_others_stay() {
        let mut t = SubjectTrie::new();
        for (id, pattern) in [&b"a.*.c"[..], b"a.*", b"a.>", b"a.b.c", b">"].iter().enumerate() {
            t.insert(pattern, id as u32);
        }
        t.insert(b"a.*.c", 9);
        assert_eq!(collect(&t, b"a.b.c"), [0, 2, 3, 4, 9]);
        t.retain(b"a.*.c", |id| *id != 0);
        t.retain(b"a.>", |id| *id != 2);
        t.retain(b"a.b.c", |id| *id != 3);
        t.retain(b"nobody.*.has.>", |_| false);
        assert_eq!(collect(&t, b"a.b.c"), [4, 9]);
        assert_eq!(collect(&t, b"a.b"), [1, 4]);
    }

    /// Clients come and go with patterns of their own.
    #[test]
    fn what_came_and_went_leaves_no_nodes() {
        let mut t = SubjectTrie::new();
        t.insert(b"user.>", 0);
        for n in 1..=1000u32 {
            let pattern = format!("user.{n}.*.x");
            t.insert(pattern.as_bytes(), n);
            t.retain(pattern.as_bytes(), |id| *id != n);
        }
        assert_eq!((t.nodes.len(), t.free.len()), (5, 3));
        t.retain(b"user.>", |_| false);
        assert!(t.is_empty());
        t.insert(b"user.7.*", 7);
        assert_eq!((collect(&t, b"user.7.a"), t.nodes.len()), (vec![7], 5));
    }

    #[test]
    fn exact_match() {
        let mut t = SubjectTrie::new();
        t.insert(b"orders.created", 1);
        t.insert(b"orders.updated", 2);
        assert_eq!(collect(&t, b"orders.created"), vec![1]);
    }

    #[test]
    fn star_wildcard() {
        let mut t = SubjectTrie::new();
        t.insert(b"orders.*", 10);
        assert_eq!(collect(&t, b"orders.created"), vec![10]);
        assert!(collect(&t, b"orders.a.b").is_empty());
    }

    #[test]
    fn gt_wildcard() {
        let mut t = SubjectTrie::new();
        t.insert(b"orders.>", 100);
        assert_eq!(collect(&t, b"orders.created"), vec![100]);
        assert_eq!(collect(&t, b"orders.a.b.c"), vec![100]);
    }

    #[test]
    fn multiple_matches() {
        let mut t = SubjectTrie::new();
        t.insert(b"orders.>", 1);
        t.insert(b"orders.*", 2);
        t.insert(b"orders.created", 3);
        assert_eq!(collect(&t, b"orders.created"), vec![1, 2, 3]);
    }

    #[test]
    fn four_level_with_wildcards() {
        let mut t = SubjectTrie::new();
        t.insert(b"message.meta.premium.*", 1);
        t.insert(b"message.>", 2);
        t.insert(b"*.meta.>", 3);
        assert_eq!(collect(&t, b"message.meta.premium.user_42"), vec![1, 2, 3]);
    }

    // ── validate_pattern tests ──────────────────────────────────────────

    #[test]
    fn validate_empty_pattern() {
        assert_eq!(validate_pattern(b""), Err(PatternError::Empty));
    }

    #[test]
    fn validate_empty_token_consecutive_dots() {
        assert_eq!(
            validate_pattern(b"orders..created"),
            Err(PatternError::EmptyToken)
        );
    }

    #[test]
    fn validate_empty_token_leading_dot() {
        assert_eq!(validate_pattern(b".orders"), Err(PatternError::EmptyToken));
    }

    #[test]
    fn validate_empty_token_trailing_dot() {
        assert_eq!(validate_pattern(b"orders."), Err(PatternError::EmptyToken));
    }

    #[test]
    fn validate_tokens_after_gt() {
        assert_eq!(
            validate_pattern(b"orders.>.eu"),
            Err(PatternError::TokensAfterGt)
        );
    }

    #[test]
    fn validate_gt_not_last() {
        assert_eq!(validate_pattern(b">.foo"), Err(PatternError::TokensAfterGt));
    }

    #[test]
    fn validate_valid_patterns() {
        assert!(validate_pattern(b"orders.created").is_ok());
        assert!(validate_pattern(b"orders.*").is_ok());
        assert!(validate_pattern(b"orders.>").is_ok());
        assert!(validate_pattern(b">").is_ok());
        assert!(validate_pattern(b"*.orders.>").is_ok());
        assert!(validate_pattern(b"orders.*.created").is_ok());
        assert!(validate_pattern(b"a.b.c.d").is_ok());
    }
}
