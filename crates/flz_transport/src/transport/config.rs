use std::net::{IpAddr, SocketAddr, ToSocketAddrs};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Once, OnceLock};
use std::{fmt, io};

use crate::env::{connect_raw, env_parse_positive, env_raw, parse_bool};

#[derive(Debug, Clone, PartialEq)]
pub enum TransportType {
    Uds,
    Quic,
}

/// Default maximum accepted wire-frame payload length (64 MiB) — far above any
/// legitimate frame, small enough that a hostile length prefix cannot force an
/// OOM. Override with `FLEZHA_MAX_FRAME_BYTES`.
const DEFAULT_MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;

/// Default per-stream send-buffer cap (8 MiB) — a few seconds of peak
/// per-stream throughput, so a slow peer cannot grow the buffered-write `Vec`
/// without bound. Override with `FLEZHA_MAX_WRITE_BUFFER_BYTES`.
const DEFAULT_MAX_WRITE_BUFFER_BYTES: usize = 8 * 1024 * 1024;

/// The bound every frame decoder enforces on a declared length prefix BEFORE
/// allocating for it. Cached after the first read: the check sits on the
/// per-frame hot path, so the knob is boot-time configuration.
pub fn max_frame_bytes() -> usize {
    static CACHE: OnceLock<usize> = OnceLock::new();
    *CACHE.get_or_init(|| env_parse_positive("FLEZHA_MAX_FRAME_BYTES", DEFAULT_MAX_FRAME_BYTES))
}

/// Per-stream send-buffer ceiling. Every send buffer in the tree derives its
/// bound from this one number, and every one of them reaches it through
/// [`super::send_gate::SendGate`]: both server drivers, and the QUIC client.
pub fn max_write_buffer_bytes() -> usize {
    env_parse_positive(
        "FLEZHA_MAX_WRITE_BUFFER_BYTES",
        DEFAULT_MAX_WRITE_BUFFER_BYTES,
    )
}

/// Whether buffering `incoming` bytes onto a `buffered`-byte send buffer would
/// exceed `cap`. An empty buffer always accepts (so a single oversized frame on
/// an idle stream is never dropped); once non-empty it stays at or below `cap`.
///
/// This is the ceiling, not the bound a healthy stream lives under: every
/// send buffer reaches it through [`super::send_gate::SendGate::over_ceiling`],
/// and a sender honouring the gate never gets here. What it refuses is
/// answered to its caller, never discarded under an `Ok`.
pub fn would_overflow_write_buffer(buffered: usize, incoming: usize, cap: usize) -> bool {
    buffered != 0 && buffered + incoming > cap
}

pub fn get_transport_type() -> TransportType {
    transport_type(connect_raw("FLEZHA_TRANSPORT").as_deref())
}

fn transport_type(raw: Option<&str>) -> TransportType {
    match raw {
        Some("quic") => TransportType::Quic,
        _ => TransportType::Uds,
    }
}

/// Comma-separated controller endpoints a QUIC runner dials, each a literal
/// address or a name, each with an optional port.
pub const QUIC_ADDRESSES_VAR: &str = "FLEZHA_QUIC_ADDRESSES";

/// Replaced by `QUIC_ADDRESSES_VAR`, and not aliased to it: a single hardcoded
/// address is the failure this list exists to remove, so honouring the old
/// name silently would preserve it.
pub const RETIRED_QUIC_ADDRESS_VAR: &str = "FLEZHA_QUIC_ADDRESS";

const DEFAULT_QUIC_PORT: u16 = 4433;
pub const DEFAULT_QUIC_ADDRESSES: &str = "127.0.0.1:4433";

/// One entry of the candidate list, still unresolved: a name is resolved at
/// the point of use, never here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuicEntry {
    pub host: String,
    pub port: u16,
}

impl QuicEntry {
    /// Parse one list entry: a literal address or a name, with an optional
    /// port. Public because a non-Rust SDK reaches it through `flz_nif` with a
    /// single entry in hand.
    pub fn parse(entry: &str) -> Result<QuicEntry, QuicListError> {
        let invalid = |what: &str| QuicListError::InvalidEntry {
            entry: entry.to_string(),
            what: what.to_string(),
        };

        // `[::1]:4433` and `[::1]` — the only spelling that separates an IPv6
        // literal from its port.
        if let Some(rest) = entry.strip_prefix('[') {
            let (host, tail) = rest
                .split_once(']')
                .ok_or_else(|| invalid("a bracketed address with no closing bracket"))?;
            let port = match tail.strip_prefix(':') {
                Some(port) => port.parse().map_err(|_| invalid("not a valid port"))?,
                None if tail.is_empty() => DEFAULT_QUIC_PORT,
                None => return Err(invalid("not a valid address")),
            };
            return Ok(QuicEntry {
                host: host.to_string(),
                port,
            });
        }

        // A bare IPv6 literal carries colons of its own, so it is recognised
        // before the host:port split.
        if entry.parse::<IpAddr>().is_ok() {
            return Ok(QuicEntry {
                host: entry.to_string(),
                port: DEFAULT_QUIC_PORT,
            });
        }

        match entry.rsplit_once(':') {
            Some((host, port)) if !host.is_empty() => Ok(QuicEntry {
                host: host.to_string(),
                port: port.parse().map_err(|_| invalid("not a valid port"))?,
            }),
            Some(_) => Err(invalid("not a valid address")),
            None => Ok(QuicEntry {
                host: entry.to_string(),
                port: DEFAULT_QUIC_PORT,
            }),
        }
    }

    /// Resolve this entry to every address it names. Called on every
    /// connection attempt — a cached resolution reproduces the hardcoded
    /// address on a delay.
    pub fn resolve(&self) -> io::Result<Vec<SocketAddr>> {
        (self.host.as_str(), self.port)
            .to_socket_addrs()
            .map(|addrs| addrs.collect())
    }
}

impl fmt::Display for QuicEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.host.contains(':') {
            write!(f, "[{}]:{}", self.host, self.port)
        } else {
            write!(f, "{}:{}", self.host, self.port)
        }
    }
}

/// Why the candidate list is refused; each text names the variable and the
/// rule it broke.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QuicListError {
    /// Only the retired single-address variable is set.
    RetiredVariable,
    /// The list is set and names nothing.
    NoEndpoint,
    /// One entry is not an address or a name with an optional port.
    InvalidEntry { entry: String, what: String },
}

impl fmt::Display for QuicListError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            QuicListError::RetiredVariable => write!(
                f,
                "{} is no longer honoured; set {} instead — it takes a comma-separated list \
                 whose entries may be names or literal addresses",
                RETIRED_QUIC_ADDRESS_VAR, QUIC_ADDRESSES_VAR
            ),
            QuicListError::NoEndpoint => write!(f, "{} names no endpoint", QUIC_ADDRESSES_VAR),
            QuicListError::InvalidEntry { entry, what } => {
                write!(f, "{} entry {:?} is {}", QUIC_ADDRESSES_VAR, entry, what)
            }
        }
    }
}

/// One address an entry resolved to, and the entry's host part, which is the
/// name the controller's certificate is checked against.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Candidate {
    pub addr: SocketAddr,
    pub name: String,
}

/// Every address `entries` resolve to on THIS attempt, deduplicated, plus the
/// entries that failed to resolve — one failed candidate each, named with
/// its error, never a fatal error. A name may resolve to several addresses;
/// the flattened set is what one attempt walks.
pub fn resolve_entries(entries: &[QuicEntry]) -> (Vec<Candidate>, Vec<String>) {
    let mut resolved: Vec<Candidate> = Vec::new();
    let mut unresolved: Vec<String> = Vec::new();
    for entry in entries {
        match entry.resolve() {
            Ok(addrs) => {
                for addr in addrs {
                    if !resolved.iter().any(|c| c.addr == addr) {
                        resolved.push(Candidate {
                            addr,
                            name: entry.host.clone(),
                        });
                    }
                }
            }
            Err(e) => unresolved.push(format!("{}: {}", entry, e)),
        }
    }
    (resolved, unresolved)
}

/// The controller endpoints this runner may dial, in declared order.
pub fn quic_addresses() -> Result<Vec<QuicEntry>, QuicListError> {
    quic_addresses_with(None)
}

/// The candidate list, with the caller's own view of the list variable — see
/// `socket_dir::resolve_socket_dir` for why a host supplies one.
pub fn quic_addresses_with(list: Option<&str>) -> Result<Vec<QuicEntry>, QuicListError> {
    let from_env = connect_raw(QUIC_ADDRESSES_VAR);
    let list = list
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .or(from_env.as_deref());

    parse_quic_addresses(list, env_raw(RETIRED_QUIC_ADDRESS_VAR).as_deref())
}

fn parse_quic_addresses(
    raw: Option<&str>,
    retired: Option<&str>,
) -> Result<Vec<QuicEntry>, QuicListError> {
    if raw.is_none() && retired.is_some() {
        return Err(QuicListError::RetiredVariable);
    }

    let list = raw.map(str::trim).filter(|v| !v.is_empty());
    let entries: Result<Vec<QuicEntry>, QuicListError> = list
        .unwrap_or(DEFAULT_QUIC_ADDRESSES)
        .split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
        .map(QuicEntry::parse)
        .collect();

    let entries = entries?;
    if entries.is_empty() {
        return Err(QuicListError::NoEndpoint);
    }

    Ok(entries)
}

/// What a runner with `FLEZHA_TRANSPORT_AUTH=off` says, once per start.
pub const AUTH_OFF_NOTICE: &str = "FLEZHA_TRANSPORT_AUTH=off: this runner does not check \
who signed the controller's certificate. The connection is still encrypted, but any host \
that answers at a listed address is taken for the controller.";

static AUTH_OFF_NOTICES: AtomicU64 = AtomicU64::new(0);

/// The trust anchor a QUIC runner checks the controller against, or `None`
/// when `FLEZHA_TRANSPORT_AUTH` switches the check off: the one switch the
/// controller reads for the same posture. Consulted on every connection
/// attempt, so the warning is guarded: once it has been said, an answer costs
/// one atomic load.
pub fn controller_trust_anchor() -> Option<String> {
    trust_anchor(connect_raw("FLEZHA_TRANSPORT_AUTH").as_deref())
}

fn trust_anchor(auth: Option<&str>) -> Option<String> {
    if auth.and_then(parse_bool) != Some(false) {
        return Some(
            connect_raw("FLEZHA_CA_CERT_PATH")
                .unwrap_or_else(|| "storage/app/certs/ca.pem".to_string()),
        );
    }
    static WARNED: Once = Once::new();
    WARNED.call_once(|| {
        AUTH_OFF_NOTICES.fetch_add(1, Ordering::Relaxed);
        crate::notice!(Warn, "{AUTH_OFF_NOTICE}");
    });
    None
}

/// Client certificate presented to a QUIC server that requires peer
/// authentication. Defaults to the controller-generated pair so a local
/// runner sharing `storage/app/` authenticates out of the box; remote runners
/// point these at user-provisioned certs.
pub fn quic_client_cert_path() -> String {
    connect_raw("FLEZHA_QUIC_CLIENT_CERT")
        .unwrap_or_else(|| "storage/app/certs/client.pem".to_string())
}

pub fn quic_client_key_path() -> String {
    connect_raw("FLEZHA_QUIC_CLIENT_KEY")
        .unwrap_or_else(|| "storage/app/certs/client.key".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    // The notice goes to standard error, which libtest captures without
    // exposing, so the count it keeps beside the line is what is asserted.
    #[test]
    fn switching_controller_checks_off_warns_once_however_often_it_is_read() {
        for auth in [None, Some("on"), Some("not a flag")] {
            assert!(trust_anchor(auth).is_some(), "{auth:?} keeps the check");
        }
        assert_eq!(AUTH_OFF_NOTICES.load(Ordering::Relaxed), 0);

        for auth in ["off", "false", "0"] {
            assert_eq!(trust_anchor(Some(auth)), None);
        }
        assert_eq!(AUTH_OFF_NOTICES.load(Ordering::Relaxed), 1);
    }

    // The shared count rule is what the byte knobs take, tested where it is
    // written (`crate::env`); the env accessors themselves are not driven here
    // because the frame-limit accessor's OnceLock cache is process-global and
    // an env-mutating test would race every other test in this binary.
    #[test]
    fn a_byte_knob_takes_the_shared_count_rule_and_its_default_otherwise() {
        use crate::env::parse_positive;

        assert_eq!(parse_positive("1024"), Some(1024));
        assert_eq!(parse_positive("nonsense"), None);
        assert_eq!(parse_positive("0"), None);
        assert_eq!(max_write_buffer_bytes(), DEFAULT_MAX_WRITE_BUFFER_BYTES);
    }

    fn entries(raw: &str) -> Vec<QuicEntry> {
        parse_quic_addresses(Some(raw), None).expect("parses")
    }

    // The send-buffer cap predicate bounds every driver's buffered-write `Vec`
    // with DropNewest once it is non-empty.
    #[test]
    fn write_buffer_cap_drops_newest_past_bound() {
        let cap = 1024;

        // Empty buffer always accepts (a single oversized frame on an idle
        // stream is never dropped).
        assert!(!would_overflow_write_buffer(0, 4096, cap));

        // Filling exactly to the cap is allowed; one byte past it is dropped.
        assert!(!would_overflow_write_buffer(512, 512, cap));
        assert!(would_overflow_write_buffer(512, 513, cap));

        // Already at the cap: every further frame is dropped — bounded, not 1:1.
        assert!(would_overflow_write_buffer(cap, 1, cap));
        assert!(would_overflow_write_buffer(cap, 4096, cap));
    }

    #[test]
    fn a_list_entry_may_be_a_name_or_a_literal_and_its_port_defaults() {
        assert_eq!(
            entries("controller.internal,10.0.0.7:5000,10.0.0.8,[::1]:4500,::1"),
            vec![
                QuicEntry {
                    host: "controller.internal".into(),
                    port: DEFAULT_QUIC_PORT
                },
                QuicEntry {
                    host: "10.0.0.7".into(),
                    port: 5000
                },
                QuicEntry {
                    host: "10.0.0.8".into(),
                    port: DEFAULT_QUIC_PORT
                },
                QuicEntry {
                    host: "::1".into(),
                    port: 4500
                },
                QuicEntry {
                    host: "::1".into(),
                    port: DEFAULT_QUIC_PORT
                },
            ]
        );
    }

    #[test]
    fn whitespace_and_empty_entries_are_forgiven_but_a_bad_port_is_not() {
        assert_eq!(
            entries(" a.example , , b.example:9 "),
            vec![
                QuicEntry {
                    host: "a.example".into(),
                    port: DEFAULT_QUIC_PORT
                },
                QuicEntry {
                    host: "b.example".into(),
                    port: 9
                },
            ]
        );

        let refusal = parse_quic_addresses(Some("a.example:http"), None)
            .unwrap_err()
            .to_string();
        assert!(refusal.contains("not a valid port"), "{}", refusal);
    }

    #[test]
    fn an_unset_list_keeps_the_local_default() {
        assert_eq!(
            parse_quic_addresses(None, None).expect("default"),
            vec![QuicEntry {
                host: "127.0.0.1".into(),
                port: DEFAULT_QUIC_PORT
            }]
        );
    }

    #[test]
    fn the_retired_variable_alone_is_refused_naming_its_replacement() {
        let refusal = parse_quic_addresses(None, Some("127.0.0.1:4433"))
            .unwrap_err()
            .to_string();
        assert!(refusal.contains(RETIRED_QUIC_ADDRESS_VAR), "{}", refusal);
        assert!(refusal.contains(QUIC_ADDRESSES_VAR), "{}", refusal);

        // Set alongside the replacement it is simply ignored: a user
        // mid-migration is not stopped by the variable they already replaced.
        assert!(parse_quic_addresses(Some("a.example"), Some("127.0.0.1:4433")).is_ok());
    }

    #[test]
    fn every_list_refusal_renders_the_text_it_replaced() {
        assert_eq!(
            QuicListError::RetiredVariable.to_string(),
            "FLEZHA_QUIC_ADDRESS is no longer honoured; set FLEZHA_QUIC_ADDRESSES instead — it \
             takes a comma-separated list whose entries may be names or literal addresses"
        );
        assert_eq!(
            QuicListError::NoEndpoint.to_string(),
            "FLEZHA_QUIC_ADDRESSES names no endpoint"
        );
        assert_eq!(
            QuicListError::InvalidEntry {
                entry: "a:b:c".into(),
                what: "not a valid port".into()
            }
            .to_string(),
            "FLEZHA_QUIC_ADDRESSES entry \"a:b:c\" is not a valid port"
        );
    }

    #[test]
    fn an_entry_renders_as_the_address_it_dials() {
        assert_eq!(
            QuicEntry {
                host: "a.example".into(),
                port: 4433
            }
            .to_string(),
            "a.example:4433"
        );
        assert_eq!(
            QuicEntry {
                host: "::1".into(),
                port: 4433
            }
            .to_string(),
            "[::1]:4433"
        );
    }

    #[test]
    fn a_name_that_does_not_resolve_reports_an_error_rather_than_panicking() {
        let entry = QuicEntry {
            host: "no-such-host.invalid".into(),
            port: 4433,
        };
        assert!(entry.resolve().is_err());

        let local = QuicEntry {
            host: "127.0.0.1".into(),
            port: 4433,
        };
        assert_eq!(
            local.resolve().expect("literal resolves"),
            vec!["127.0.0.1:4433".parse::<SocketAddr>().unwrap()]
        );
    }
}
