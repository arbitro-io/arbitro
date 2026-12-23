//! Connection authentication — cold path only.
//!
//! A connection authenticates **once**, during the handshake, right after the
//! v2 HELLO frame. Nothing on the delivery path ever re-checks: the TCP stream
//! is the security boundary, so once the peer is established every subsequent
//! frame on that socket is from the same peer. Re-comparing a token per frame
//! would cost a compare on the hot path and buy nothing — anyone able to
//! inject frames into the stream can replay the token too.
//!
//! # Adding a layer
//!
//! [`Authenticator`] is an enum, not a trait, and that is deliberate: there is
//! exactly one call site (the handshake of a connection) and every mechanism is
//! known at compile time. A new layer — mTLS common-name, JWT, an external
//! auth service — is a new variant plus a new match arm in
//! [`Authenticator::authenticate`]. Nothing else moves. A trait would buy
//! `dyn` dispatch nobody needs, and would fight back the day a variant wants
//! to be `async`.
//!
//! To carry new evidence, add a field to [`Credentials`]; to carry new
//! identity, add one to [`Identity`]. Both are additive.

use arbitro_proto::error::ErrorCode;

/// What a user may be allowed. `transport::dispatch` says which action needs
/// which one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Permission {
    /// Publish, at once or later.
    Publish,
    /// Consumers, subscriptions, acks and crons.
    Consume,
    /// Everything, streams included.
    Admin,
}

/// One configured user, parsed from `ARBITRO_AUTH_USERS`.
///
/// This is a **config record** and holds the bearer token. It is never
/// attached to a connection — see [`Identity`].
#[derive(Debug, Clone)]
pub struct AuthUser {
    pub username: String,
    pub token: String,
    pub permissions: Vec<Permission>,
}

/// What a connection presents at handshake.
///
/// One field per mechanism. `token` is `None` when the client sent no `Auth`
/// frame at all, which is distinct from sending an empty one.
#[derive(Debug, Default)]
pub struct Credentials<'a> {
    pub token: Option<&'a [u8]>,
}

/// Who the connection *is*, once authenticated.
///
/// Deliberately carries **no secret**. The token that proved this identity
/// stays in the [`Authenticator`]; copying it onto every connection would put
/// a live credential in per-connection state for no reason, and a future
/// mTLS or JWT identity has no static token to put there anyway.
#[derive(Debug, Clone, Default)]
pub struct Identity {
    /// `None` in shared-token mode — authenticated, but anonymous.
    pub username: Option<String>,
    pub permissions: Vec<Permission>,
}

impl Identity {
    /// `Admin` implies every other permission. Without any at all it is the
    /// shared token, which has no policy: nothing is denied.
    pub fn has_permission(&self, perm: Permission) -> bool {
        self.permissions.is_empty()
            || self.permissions.contains(&perm)
            || self.permissions.contains(&Permission::Admin)
    }
}

/// The verdict. `Deny` carries the code the client is owed — `AuthRequired`
/// when nothing was presented, `AuthFailed` when what was presented is wrong.
/// The distinction matters to clients: one means "send a token", the other
/// means "stop retrying, this token will never work".
pub enum AuthOutcome {
    Allow(Identity),
    Deny(ErrorCode),
}

/// How this broker authenticates connections. Selected once at startup.
#[derive(Debug, Clone)]
pub enum Authenticator {
    /// No credentials required. The handshake skips the `Auth` frame entirely.
    Disabled,
    /// Shared bearer token, per-user bearer tokens, or both.
    Token {
        shared: Option<String>,
        users: Vec<AuthUser>,
    },
}

impl Authenticator {
    /// With neither a shared token nor users, authentication is off.
    pub fn new(shared: Option<String>, users: Vec<AuthUser>) -> Self {
        if shared.is_none() && users.is_empty() {
            return Self::Disabled;
        }
        Self::Token { shared, users }
    }

    /// Whether the handshake must wait for an `Auth` frame before dispatching.
    pub fn requires_credentials(&self) -> bool {
        !matches!(self, Self::Disabled)
    }

    /// Number of configured per-user identities — for startup logging.
    pub fn user_count(&self) -> usize {
        match self {
            Self::Disabled => 0,
            Self::Token { users, .. } => users.len(),
        }
    }

    /// Resolve credentials to an identity. The whole security decision lives
    /// here; a new layer is a new arm.
    pub fn authenticate(&self, creds: &Credentials<'_>) -> AuthOutcome {
        match self {
            Self::Disabled => AuthOutcome::Allow(Identity::default()),

            Self::Token { shared, users } => {
                let Some(presented) = creds.token else {
                    return AuthOutcome::Deny(ErrorCode::AuthRequired);
                };

                if shared
                    .as_deref()
                    .is_some_and(|expected| constant_time_eq(presented, expected.as_bytes()))
                {
                    // Shared-token mode carries no per-user policy.
                    return AuthOutcome::Allow(Identity::default());
                }

                // Scan every user even after a match: returning early would
                // leak, through timing, how far down the list a token sits.
                let mut matched: Option<&AuthUser> = None;
                for user in users {
                    if constant_time_eq(presented, user.token.as_bytes()) {
                        matched = Some(user);
                    }
                }

                match matched {
                    Some(user) => AuthOutcome::Allow(Identity {
                        username: Some(user.username.clone()),
                        permissions: user.permissions.clone(),
                    }),
                    None => AuthOutcome::Deny(ErrorCode::AuthFailed),
                }
            }
        }
    }
}

/// Compare two secrets without an early exit.
///
/// A plain `==` on byte slices stops at the first differing byte, which turns
/// response latency into an oracle: an attacker recovers the token one byte at
/// a time. The length check is fine to short-circuit — a single failed attempt
/// already reveals the expected length.
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff: u8 = 0;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Parse `ARBITRO_AUTH_USERS`: `user1:token1:publish,consume;user2:token2:admin`.
///
/// Nobody who is not understood is left out: a broker without its users asks
/// nobody who they are. The error names no part of an entry, it may be a token.
pub(crate) fn parse_users(value: &str) -> Result<Vec<AuthUser>, String> {
    let entries = value.split(';').map(str::trim).filter(|entry| !entry.is_empty());
    let users = entries.enumerate().map(|(i, entry)| {
        parse_user(entry).ok_or_else(|| {
            format!("entry {} is not user:token:permissions (publish, consume, admin)", i + 1)
        })
    });
    users.collect()
}

fn parse_user(entry: &str) -> Option<AuthUser> {
    let mut parts = entry.splitn(3, ':');
    let (username, token, permissions) = (parts.next()?, parts.next()?, parts.next()?);
    // An empty token would match an Auth frame with an empty body.
    if username.is_empty() || token.is_empty() {
        return None;
    }
    let permissions = permissions.split(',').map(|permission| match permission.trim() {
        "publish" => Some(Permission::Publish),
        "consume" => Some(Permission::Consume),
        "admin" => Some(Permission::Admin),
        _ => None,
    });
    Some(AuthUser {
        username: username.to_owned(),
        token: token.to_owned(),
        permissions: permissions.collect::<Option<_>>()?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn users() -> Vec<AuthUser> {
        vec![
            AuthUser {
                username: "alice".into(),
                token: "alice-tok".into(),
                permissions: vec![Permission::Publish],
            },
            AuthUser {
                username: "root".into(),
                token: "root-tok".into(),
                permissions: vec![Permission::Admin],
            },
        ]
    }

    /// AUDIT N-18. `root::admin` parsed as a user whose token is empty, and an
    /// Auth frame with an empty body then authenticated as that admin.
    #[test]
    fn a_user_that_is_not_understood_is_an_error() {
        let ok = parse_users("alice:alice-tok:publish, consume; root:root-tok:admin;").unwrap();
        assert_eq!(ok.len(), 2);
        assert_eq!(ok[0].permissions, [Permission::Publish, Permission::Consume]);
        for wrong in ["root::admin", ":tok:admin", "tok", "a:tok", "a:tok:", "a:to:k:admin"] {
            let error = parse_users(&format!("root:root-tok:admin;{wrong}")).unwrap_err();
            assert!(error.contains("entry 2"), "{wrong}: {error}");
        }
    }

    #[test]
    fn disabled_allows_without_credentials() {
        let a = Authenticator::Disabled;
        assert!(!a.requires_credentials());
        assert!(matches!(
            a.authenticate(&Credentials::default()),
            AuthOutcome::Allow(_)
        ));
    }

    #[test]
    fn missing_token_is_auth_required_not_failed() {
        // The two codes drive different client behavior: retry vs give up.
        let a = Authenticator::Token {
            shared: Some("s3cret".into()),
            users: Vec::new(),
        };
        match a.authenticate(&Credentials::default()) {
            AuthOutcome::Deny(ErrorCode::AuthRequired) => {}
            _ => panic!("missing credentials must deny with AuthRequired"),
        }
    }

    #[test]
    fn shared_token_roundtrip() {
        let a = Authenticator::Token {
            shared: Some("s3cret".into()),
            users: Vec::new(),
        };
        assert!(matches!(
            a.authenticate(&Credentials {
                token: Some(b"s3cret")
            }),
            AuthOutcome::Allow(_)
        ));
        match a.authenticate(&Credentials {
            token: Some(b"wrong"),
        }) {
            AuthOutcome::Deny(ErrorCode::AuthFailed) => {}
            _ => panic!("wrong token must deny with AuthFailed"),
        }
    }

    #[test]
    fn shared_token_rejects_prefix_and_extension() {
        let a = Authenticator::Token {
            shared: Some("s3cret".into()),
            users: Vec::new(),
        };
        for bad in [&b"s3cre"[..], &b"s3cretX"[..], &b""[..]] {
            assert!(
                matches!(
                    a.authenticate(&Credentials { token: Some(bad) }),
                    AuthOutcome::Deny(_)
                ),
                "accepted {bad:?}"
            );
        }
    }

    #[test]
    fn per_user_token_yields_identity_without_the_secret() {
        let a = Authenticator::Token {
            shared: None,
            users: users(),
        };
        match a.authenticate(&Credentials {
            token: Some(b"alice-tok"),
        }) {
            AuthOutcome::Allow(id) => {
                assert_eq!(id.username.as_deref(), Some("alice"));
                assert!(id.has_permission(Permission::Publish));
                assert!(!id.has_permission(Permission::Admin));
            }
            _ => panic!("valid per-user token must be allowed"),
        }
    }

    #[test]
    fn admin_implies_every_permission() {
        let a = Authenticator::Token {
            shared: None,
            users: users(),
        };
        match a.authenticate(&Credentials {
            token: Some(b"root-tok"),
        }) {
            AuthOutcome::Allow(id) => {
                assert!(id.has_permission(Permission::Publish));
                assert!(id.has_permission(Permission::Consume));
            }
            _ => panic!("admin token must be allowed"),
        }
    }

    #[test]
    fn shared_mode_identity_is_not_denied_by_default() {
        // Shared-token identities carry no permission list. If that read as
        // "denied", the first authorization check would lock out every
        // shared-token deployment.
        let id = Identity::default();
        assert!(id.has_permission(Permission::Publish));
        assert!(id.has_permission(Permission::Admin));
    }

    #[test]
    fn shared_and_per_user_coexist() {
        let a = Authenticator::Token {
            shared: Some("shared-tok".into()),
            users: users(),
        };
        assert!(matches!(
            a.authenticate(&Credentials {
                token: Some(b"shared-tok")
            }),
            AuthOutcome::Allow(_)
        ));
        assert!(matches!(
            a.authenticate(&Credentials {
                token: Some(b"root-tok")
            }),
            AuthOutcome::Allow(_)
        ));
    }

    #[test]
    fn constant_time_eq_matches_semantics_of_eq() {
        assert!(constant_time_eq(b"abc", b"abc"));
        assert!(!constant_time_eq(b"abc", b"abd"));
        assert!(!constant_time_eq(b"abc", b"ab"));
        assert!(constant_time_eq(b"", b""));
    }
}
