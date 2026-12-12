//! The runner's dial of the controller, against real handshakes on the
//! loopback: the name it was given is the name checked, an anchor that did not
//! sign the controller is refused, with the check switched off a controller is
//! still refused a handshake its certificate's key did not sign, and an
//! address nobody answers at gives up in the time it was given.

use std::io;
use std::net::UdpSocket;
use std::sync::Arc;
use std::time::{Duration, Instant};

use rustls::server::{ClientHello, ResolvesServerCert};
use rustls::sign::CertifiedKey;

use super::*;
use crate::transport::quic::QuicClient;
use crate::transport::quic_pair::{cert_path, server_config, SocketPeer};

fn dial(peer: &SocketPeer, name: &str, trust: Option<&str>) -> io::Result<QuicClient> {
    QuicClient::connect(peer.addr(), name, trust, Duration::from_secs(10))
}

#[test]
fn a_dial_nobody_answers_gives_up_in_the_time_it_was_given() {
    let silent = UdpSocket::bind("127.0.0.1:0").unwrap();
    let started = Instant::now();
    let given = Duration::from_millis(300);

    let err = QuicClient::connect(silent.local_addr().unwrap(), "127.0.0.1", None, given)
        .err()
        .expect("nobody answers");
    assert_eq!(err.kind(), io::ErrorKind::TimedOut, "{err}");
    assert!(
        err.to_string().contains("127.0.0.1"),
        "the failure names the dial: {err}"
    );
    assert!(
        started.elapsed() < given * 10,
        "gave up after {:?}",
        started.elapsed()
    );
}

#[test]
fn the_name_the_runner_dialled_is_the_name_checked() {
    let peer = SocketPeer::serving(server_config());
    let ca = cert_path("ca.pem");

    assert!(
        dial(&peer, "127.0.0.1", Some(&ca)).is_ok(),
        "the certificate names 127.0.0.1"
    );

    let refused = dial(&peer, "ctrl-b.example", Some(&ca))
        .err()
        .expect("a name it does not carry");
    assert!(
        refused.to_string().contains("ctrl-b.example"),
        "the refusal names it: {refused}"
    );
}

#[test]
fn an_anchor_that_did_not_sign_the_controller_is_refused() {
    let peer = SocketPeer::serving(server_config());
    assert!(dial(&peer, "127.0.0.1", Some(&cert_path("client.pem"))).is_err());
}

#[test]
fn with_the_check_off_any_certificate_is_taken() {
    let peer = SocketPeer::serving(server_config());
    assert!(dial(&peer, "ctrl-b.example", None).is_ok());
}

#[test]
fn with_the_check_off_a_handshake_the_certificate_did_not_sign_is_refused() {
    let peer = SocketPeer::serving(forged_config());
    assert!(dial(&peer, "127.0.0.1", None).is_err());
}

/// A server that presents the controller's certificate but signs the handshake
/// with another key, as one replaying a certificate it does not hold would.
fn forged_config() -> quinn_proto::ServerConfig {
    let chain = load_certs(&cert_path("server.pem")).unwrap();
    let key = load_private_key(&cert_path("client.key")).unwrap();
    let key = rustls::crypto::ring::sign::any_supported_type(&key).unwrap();
    let crypto = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_cert_resolver(Arc::new(Forged(Arc::new(CertifiedKey::new(chain, key)))));
    quic_server_config(crypto).unwrap()
}

#[derive(Debug)]
struct Forged(Arc<CertifiedKey>);

impl ResolvesServerCert for Forged {
    fn resolve(&self, _hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        Some(Arc::clone(&self.0))
    }
}
