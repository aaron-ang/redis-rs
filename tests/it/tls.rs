//! Clients on `tls-port`, and the `tls-*` settings, as Redis 8.12 accepts
//! and applies them.

use crate::common;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use common::binary::free_port;
use common::{array, bulk, err, ok, start_server_with_config, Client, Value};
use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, IsCa, KeyPair};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::{ClientConfig, ProtocolVersion, RootCertStore, SupportedProtocolVersion};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::{sleep, Instant};
use tokio_rustls::TlsConnector;

/// Certificates for a test, in files: a CA, a server certificate and a
/// client one it signed, and a client certificate no CA signed.
struct Certs {
    dir: tempfile::TempDir,
}

impl Certs {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca = CertifiedIssuer::self_signed(params, KeyPair::generate().unwrap()).unwrap();
        let write = |name: &str, text: String| std::fs::write(dir.path().join(name), text).unwrap();
        write("ca.crt", ca.pem());
        for (name, sans) in [
            (
                "server",
                vec!["localhost".to_owned(), "127.0.0.1".to_owned()],
            ),
            ("server2", vec!["localhost".to_owned()]),
            ("client", vec!["client".to_owned()]),
        ] {
            let key = KeyPair::generate().unwrap();
            let cert = CertificateParams::new(sans)
                .unwrap()
                .signed_by(&key, &ca)
                .unwrap();
            write(&format!("{name}.crt"), cert.pem());
            write(&format!("{name}.key"), key.serialize_pem());
        }
        let key = KeyPair::generate().unwrap();
        let cert = CertificateParams::new(vec!["stranger".to_owned()])
            .unwrap()
            .self_signed(&key)
            .unwrap();
        write("stranger.crt", cert.pem());
        write("stranger.key", key.serialize_pem());
        Certs { dir }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    fn file(&self, name: &str) -> String {
        self.path(name).to_string_lossy().into_owned()
    }
}

/// A server on a new port with TLS on another, its certificate from
/// `certs`, which checks clients' as `auth` says: a TCP client to it, and
/// the TLS port, picked once the TCP port is bound so the two differ.
async fn start_tls(certs: &Certs, auth: redis_rs::AuthClients) -> (Client, u16) {
    start_tls_with(certs, auth, |_| {}).await
}

/// [`start_tls`], with `setup` run on the server's config too.
async fn start_tls_with(
    certs: &Certs,
    auth: redis_rs::AuthClients,
    setup: impl FnOnce(&mut redis_rs::Config) + Send + 'static,
) -> (Client, u16) {
    let (cert, key, ca) = (
        certs.file("server.crt"),
        certs.file("server.key"),
        certs.file("ca.crt"),
    );
    let (tx, rx) = std::sync::mpsc::channel();
    let port = start_server_with_config(move |config| {
        // TODO(#129): `free_port` picks a port and lets it go before the server binds it, the
        // pick-then-bind race the binary harness had, so another process can take the TLS port
        // first. Fix: bind the TLS listener on port 0, or retry with another port.
        // The TCP port is bound by now, so this is another.
        let tls_port = free_port();
        tx.send(tls_port).unwrap();
        let mut tls = config.tls.settings_mut();
        tls.port = tls_port;
        tls.cert_file = Some(cert);
        tls.key_file = Some(key);
        tls.ca_cert_file = Some(ca);
        tls.auth_clients = auth;
        drop(tls);
        config.tls.set_handshake_timeout(HANDSHAKE_TIMEOUT);
        setup(config);
    });
    (Client::connect(port).await, rx.recv().unwrap())
}

/// The handshake deadline of the servers [`start_tls`] starts: short, so a
/// test sees a stalled handshake cut off, and long enough for any other.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(3);

/// How a TLS client connects: the versions and TLS 1.3 suites it offers,
/// and the certificate it shows, if any.
struct Offer<'a> {
    versions: &'a [&'static SupportedProtocolVersion],
    tls13_suite: Option<&'static str>,
    cert: Option<&'a str>,
}

const DEFAULT: Offer<'static> = Offer {
    versions: &[&rustls::version::TLS12, &rustls::version::TLS13],
    tls13_suite: None,
    cert: None,
};

const WITH_CERT: Offer<'static> = Offer {
    cert: Some("client"),
    ..DEFAULT
};

/// A TLS client to `port`, trusting the CA in `certs`, once its handshake
/// is done, or the handshake's error.
async fn try_tls(certs: &Certs, port: u16, offer: &Offer<'_>) -> std::io::Result<Client> {
    let tcp = TcpStream::connect(("127.0.0.1", port)).await?;
    try_tls_over(certs, tcp, offer).await
}

/// [`try_tls`], over `tcp`, already connected.
async fn try_tls_over(certs: &Certs, tcp: TcpStream, offer: &Offer<'_>) -> std::io::Result<Client> {
    #[allow(deprecated)]
    let mut provider = rustls::crypto::ring::default_provider();
    if let Some(name) = offer.tls13_suite {
        provider.cipher_suites.retain(|suite| {
            suite.version() != &rustls::version::TLS13 || format!("{:?}", suite.suite()) == name
        });
    }
    let mut roots = RootCertStore::empty();
    roots.add_parsable_certificates(
        CertificateDer::pem_file_iter(certs.path("ca.crt"))
            .unwrap()
            .map(Result::unwrap),
    );
    let builder = ClientConfig::builder_with_provider(Arc::new(provider))
        .with_protocol_versions(offer.versions)
        .unwrap()
        .with_root_certificates(roots);
    let config = match offer.cert {
        Some(name) => builder
            .with_client_auth_cert(
                CertificateDer::pem_file_iter(certs.path(&format!("{name}.crt")))
                    .unwrap()
                    .map(Result::unwrap)
                    .collect(),
                PrivateKeyDer::from_pem_file(certs.path(&format!("{name}.key"))).unwrap(),
            )
            .unwrap(),
        None => builder.with_no_client_auth(),
    };
    let stream = TlsConnector::from(Arc::new(config))
        .connect(ServerName::try_from("localhost").unwrap(), tcp)
        .await?;
    Ok(stream.into())
}

/// [`try_tls`], once the server listens on `port`.
async fn tls(certs: &Certs, port: u16, offer: &Offer<'_>) -> Client {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match try_tls(certs, port, offer).await {
            Ok(client) => return client,
            Err(e) if Instant::now() > deadline => panic!("no TLS on {port}: {e}"),
            Err(_) => sleep(Duration::from_millis(10)).await,
        }
    }
}

/// Whether a client that connects as `offer` is served: with TLS 1.3, a
/// client whose certificate is refused only learns it once it reads.
async fn served(certs: &Certs, port: u16, offer: &Offer<'_>) -> bool {
    let Ok(mut client) = try_tls(certs, port, offer).await else {
        return false;
    };
    if client
        .try_raw_write(&common::encode(&["PING"]))
        .await
        .is_err()
    {
        return false;
    }
    client.read_up_to(7, Duration::from_secs(5)).await == b"+PONG\r\n"
}

fn set_failed(name: &str, reason: &str) -> Value {
    err(&format!(
        "ERR CONFIG SET failed (possibly related to argument '{name}') - {reason}"
    ))
}

const UNABLE_TO_UPDATE: &str = "Unable to update TLS configuration. Check server logs.";

async fn get(c: &mut Client, name: &str) -> Value {
    c.call(&["CONFIG", "GET", name]).await
}

/// The TLS listener's field in `INFO`, if it has one.
async fn tls_listener_info(c: &mut Client) -> Option<String> {
    let info = c.call(&["INFO", "server"]).await;
    let Value::Bulk(info) = info else {
        panic!("{info:?}")
    };
    info.lines()
        .find_map(|line| line.strip_prefix("listener1:"))
        .map(str::to_owned)
}

fn pair(name: &str, value: &str) -> Value {
    array(vec![bulk(name), bulk(value)])
}

/// A TLS client is served as any other, whatever it sends and is sent:
/// pipelines, a reply far larger than the socket takes at once, read
/// only once the server has stalled on it, and `CLIENT LIST`.
#[tokio::test]
async fn a_tls_client_is_served_as_others_are() {
    let certs = Certs::new();
    let (mut tcp, tls_port) = start_tls(&certs, redis_rs::AuthClients::Yes).await;
    let mut c = tls(&certs, tls_port, &WITH_CERT).await;
    assert_eq!(c.call(&["PING"]).await, Value::String("PONG".to_owned()));
    assert_eq!(c.call(&["SET", "k", "v"]).await, ok());
    assert_eq!(tcp.call(&["GET", "k"]).await, bulk("v"));
    let pipeline: Vec<[&str; 2]> = (0..1000).map(|_| ["INCR", "n"]).collect();
    let pipeline: Vec<&[&str]> = pipeline.iter().map(<[&str; 2]>::as_slice).collect();
    c.send_many(&pipeline).await;
    let replies = c.replies(1000).await;
    assert_eq!(replies.last(), Some(&Value::Integer(1000)));
    // Far more than the socket and the TLS stream hold, so the server
    // writes it as the client reads.
    let big = "x".repeat(8 << 20);
    assert_eq!(tcp.call(&["SET", "big", &big]).await, ok());
    c.send(&["GET", "big"]).await;
    sleep(Duration::from_millis(300)).await;
    assert_eq!(c.reply().await, bulk(&big));
    let list = tcp.call(&["CLIENT", "LIST"]).await;
    let Value::Bulk(list) = list else {
        panic!("{list:?}")
    };
    assert!(
        list.contains(&format!("laddr=127.0.0.1:{tls_port} ")),
        "{list}"
    );
    c.finish().await;
}

/// A peer that connects to `tls-port` and never finishes its handshake is
/// closed once the handshake deadline passes, so it cannot hold a socket.
#[tokio::test]
async fn a_handshake_that_stalls_is_cut_off() {
    let certs = Certs::new();
    let (_tcp, tls_port) = start_tls(&certs, redis_rs::AuthClients::Yes).await;
    drop(tls(&certs, tls_port, &WITH_CERT).await);
    let mut stalled = TcpStream::connect(("127.0.0.1", tls_port)).await.unwrap();
    let mut buf = [0; 16];
    let read = tokio::time::timeout(HANDSHAKE_TIMEOUT * 5, stalled.read(&mut buf))
        .await
        .expect("the stalled handshake was kept open");
    assert!(matches!(read, Ok(0) | Err(_)), "{read:?}");
    assert!(served(&certs, tls_port, &WITH_CERT).await);
}

/// The server ends a TLS client with `close_notify`, as Redis' `SSL_shutdown`
/// does, so the client sees a clean close after `QUIT` and `CLIENT KILL`,
/// not a truncated stream.
#[tokio::test]
async fn a_tls_client_is_closed_with_close_notify() {
    let certs = Certs::new();
    let (mut tcp, tls_port) = start_tls(&certs, redis_rs::AuthClients::Yes).await;
    let mut c = tls(&certs, tls_port, &WITH_CERT).await;
    c.send(&["QUIT"]).await;
    let (read, end) = c.read_to_close().await;
    assert_eq!(read, b"+OK\r\n");
    assert!(end.is_ok(), "{end:?}");
    let mut c = tls(&certs, tls_port, &WITH_CERT).await;
    let id = c.id().await.to_string();
    assert_eq!(
        tcp.call(&["CLIENT", "KILL", "ID", &id]).await,
        Value::Integer(1)
    );
    let (_, end) = c.read_to_close().await;
    assert!(end.is_ok(), "{end:?}");
}

/// As Redis' `tls-auth-clients`: `yes` needs a certificate the CA signed,
/// `optional` checks one only if given, and `no` asks for none; a change
/// holds from the next client on.
#[tokio::test]
async fn tls_auth_clients_decides_whether_a_certificate_is_needed() {
    let certs = Certs::new();
    let (mut tcp, tls_port) = start_tls(&certs, redis_rs::AuthClients::Yes).await;
    let stranger = Offer {
        cert: Some("stranger"),
        ..DEFAULT
    };
    // Up once it serves a client with a good certificate.
    drop(tls(&certs, tls_port, &WITH_CERT).await);
    assert_eq!(
        get(&mut tcp, "tls-auth-clients").await,
        pair("tls-auth-clients", "yes")
    );
    assert!(served(&certs, tls_port, &WITH_CERT).await);
    assert!(!served(&certs, tls_port, &DEFAULT).await);
    assert!(!served(&certs, tls_port, &stranger).await);

    let optional = tcp
        .call(&["CONFIG", "SET", "tls-auth-clients", "OPTIONAL"])
        .await;
    assert_eq!(optional, ok());
    assert_eq!(
        get(&mut tcp, "tls-auth-clients").await,
        pair("tls-auth-clients", "optional")
    );
    assert!(served(&certs, tls_port, &WITH_CERT).await);
    assert!(served(&certs, tls_port, &DEFAULT).await);
    assert!(!served(&certs, tls_port, &stranger).await);

    assert_eq!(
        tcp.call(&["CONFIG", "SET", "tls-auth-clients", "no"]).await,
        ok()
    );
    assert!(served(&certs, tls_port, &DEFAULT).await);
    assert!(served(&certs, tls_port, &stranger).await);

    // The context reads the mode the command sets, as Redis sets every
    // value before it applies any: `no` needs no CA.
    let set = tcp
        .call(&[
            "CONFIG",
            "SET",
            "tls-auth-clients",
            "yes",
            "tls-ca-cert-file",
            "",
        ])
        .await;
    assert_eq!(set, set_failed("tls-ca-cert-file", UNABLE_TO_UPDATE));
    assert_eq!(
        get(&mut tcp, "tls-auth-clients").await,
        pair("tls-auth-clients", "no")
    );
    assert_eq!(
        tcp.call(&["CONFIG", "SET", "tls-auth-clients", "yes"])
            .await,
        ok()
    );
    let set = tcp
        .call(&[
            "CONFIG",
            "SET",
            "tls-auth-clients",
            "no",
            "tls-ca-cert-file",
            "",
        ])
        .await;
    assert_eq!(set, ok());
    assert!(served(&certs, tls_port, &DEFAULT).await);
    // A failure puts the mode back with the rest.
    let set = tcp
        .call(&[
            "CONFIG",
            "SET",
            "tls-auth-clients",
            "optional",
            "tls-cert-file",
            "/nonexistent",
        ])
        .await;
    assert_eq!(set, set_failed("tls-cert-file", UNABLE_TO_UPDATE));
    assert_eq!(
        get(&mut tcp, "tls-auth-clients").await,
        pair("tls-auth-clients", "no")
    );

    assert_eq!(
        tcp.call(&["CONFIG", "SET", "tls-auth-clients", "maybe"])
            .await,
        set_failed(
            "tls-auth-clients",
            "argument(s) must be one of the following: no, yes, optional"
        )
    );
}

/// As Redis' `applyTLSPort`: `tls-port` needs a context, built then if
/// there is none, and the listener closes and binds again, or fails and
/// changes nothing; the same port is no change, which needs nothing.
#[tokio::test]
async fn config_set_tls_port_binds_and_closes_the_listener() {
    let certs = Certs::new();
    let mut tcp = Client::connect(common::start_server(None)).await;
    let tls_port = free_port();
    let port = tls_port.to_string();
    assert_eq!(get(&mut tcp, "tls-port").await, pair("tls-port", "0"));
    // No change, so nothing to build.
    assert_eq!(tcp.call(&["CONFIG", "SET", "tls-port", "0"]).await, ok());
    // No certificate yet.
    assert_eq!(
        tcp.call(&["CONFIG", "SET", "tls-port", &port]).await,
        set_failed("tls-port", UNABLE_TO_UPDATE)
    );
    // No TLS listener shown until TLS is set up.
    assert_eq!(tls_listener_info(&mut tcp).await, None);
    assert_eq!(get(&mut tcp, "tls-port").await, pair("tls-port", "0"));
    // With TLS off, files are only kept.
    for (name, file) in [
        ("tls-cert-file", "server.crt"),
        ("tls-key-file", "server.key"),
        ("tls-ca-cert-file", "ca.crt"),
    ] {
        let set = tcp.call(&["CONFIG", "SET", name, &certs.file(file)]).await;
        assert_eq!(set, ok(), "{name}");
    }
    assert_eq!(tcp.call(&["CONFIG", "SET", "tls-port", &port]).await, ok());
    assert_eq!(get(&mut tcp, "tls-port").await, pair("tls-port", &port));
    assert!(served(&certs, tls_port, &WITH_CERT).await);
    // The same port is no change.
    assert_eq!(tcp.call(&["CONFIG", "SET", "tls-port", &port]).await, ok());
    assert!(served(&certs, tls_port, &WITH_CERT).await);

    // A port taken fails, closing the listener, which is bound again.
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let taken_port = taken.local_addr().unwrap().port().to_string();
    assert_eq!(
        tcp.call(&["CONFIG", "SET", "tls-port", &taken_port]).await,
        set_failed(
            "tls-port",
            "Unable to listen on this port. Check server logs."
        )
    );
    assert_eq!(get(&mut tcp, "tls-port").await, pair("tls-port", &port));
    assert!(served(&certs, tls_port, &WITH_CERT).await);

    assert_eq!(tcp.call(&["CONFIG", "SET", "tls-port", "0"]).await, ok());
    assert!(TcpStream::connect(("127.0.0.1", tls_port)).await.is_err());
    // Shown still, as Redis shows it once set up, with no bind or port.
    assert_eq!(
        tls_listener_info(&mut tcp).await.as_deref(),
        Some("name=tls")
    );
    // The context kept from before serves again, as in Redis.
    assert_eq!(
        tcp.call(&["CONFIG", "SET", "tls-cert-file", "/nonexistent"])
            .await,
        ok()
    );
    assert_eq!(tcp.call(&["CONFIG", "SET", "tls-port", &port]).await, ok());
    assert!(served(&certs, tls_port, &WITH_CERT).await);

    for (value, reason) in [
        ("65536", "argument must be between 0 and 65535 inclusive"),
        ("-1", "argument must be between 0 and 65535 inclusive"),
        ("abc", "argument couldn't be parsed into an integer"),
    ] {
        assert_eq!(
            tcp.call(&["CONFIG", "SET", "tls-port", value]).await,
            set_failed("tls-port", reason)
        );
    }
}

/// While TLS is on, a file or list set builds the context again: one
/// that does not build changes nothing, every value in its `CONFIG SET`
/// put back, and a certificate and key changed together take effect.
#[tokio::test]
async fn a_tls_setting_that_does_not_build_changes_nothing() {
    let certs = Certs::new();
    let (mut tcp, tls_port) = start_tls(&certs, redis_rs::AuthClients::Yes).await;
    drop(tls(&certs, tls_port, &WITH_CERT).await);
    let cert = certs.file("server.crt");
    for (args, failed) in [
        (vec!["tls-cert-file", "/nonexistent"], "tls-cert-file"),
        (
            vec!["tls-key-file", &certs.file("client.key")],
            "tls-key-file",
        ),
        (vec!["tls-ca-cert-file", "/nonexistent"], "tls-ca-cert-file"),
        (vec!["tls-ca-cert-file", ""], "tls-ca-cert-file"),
        // A file that holds no certificate, as OpenSSL refuses it.
        (
            vec!["tls-ca-cert-file", &certs.file("server.key")],
            "tls-ca-cert-file",
        ),
        (vec!["tls-protocols", "bogus"], "tls-protocols"),
        (vec!["tls-protocols", "TLSv1.2  TLSv1.3"], "tls-protocols"),
        (vec!["tls-ciphersuites", "bogus"], "tls-ciphersuites"),
        // The first setting whose apply fails is named, and all are put
        // back. The certificate's is, though its value is the one it had,
        // as Redis applies its file settings whether they change or not.
        (
            vec![
                "tls-cert-file",
                &cert,
                "tls-protocols",
                "TLSv1.3",
                "tls-key-file",
                "",
            ],
            "tls-cert-file",
        ),
    ] {
        let mut command = vec!["CONFIG", "SET"];
        command.extend(&args);
        assert_eq!(
            tcp.call(&command).await,
            set_failed(failed, UNABLE_TO_UPDATE),
            "{args:?}"
        );
    }
    assert_eq!(
        get(&mut tcp, "tls-protocols").await,
        pair("tls-protocols", "")
    );
    assert_eq!(
        get(&mut tcp, "tls-cert-file").await,
        pair("tls-cert-file", &cert)
    );
    assert_eq!(
        get(&mut tcp, "tls-key-file").await,
        pair("tls-key-file", &certs.file("server.key"))
    );
    assert!(served(&certs, tls_port, &WITH_CERT).await);
    // A name that is not UTF-8 is refused, not changed into another.
    tcp.raw_write(b"*4\r\n$6\r\nCONFIG\r\n$3\r\nSET\r\n$13\r\ntls-cert-file\r\n$2\r\n\xff/\r\n")
        .await;
    assert_eq!(
        tcp.reply().await,
        set_failed("tls-cert-file", "argument must be valid UTF-8")
    );

    // A CA directory that holds no certificate is no error, as OpenSSL
    // reads it only when it checks one.
    let set = tcp
        .call(&["CONFIG", "SET", "tls-ca-cert-dir", "/nonexistent"])
        .await;
    assert_eq!(set, ok());
    // Nor is a CA file left out while the directory is set, though no
    // client certificate passes then.
    let set = tcp.call(&["CONFIG", "SET", "tls-ca-cert-file", ""]).await;
    assert_eq!(set, ok());
    assert!(!served(&certs, tls_port, &WITH_CERT).await);
    // A directory with the CA's certificate in it, under a name that is
    // no hash link, is read as OpenSSL reads it: as none.
    let ca_dir = tempfile::tempdir().unwrap();
    std::fs::copy(certs.path("ca.crt"), ca_dir.path().join("ca.pem")).unwrap();
    let dir = ca_dir.path().to_string_lossy().into_owned();
    assert_eq!(
        tcp.call(&["CONFIG", "SET", "tls-ca-cert-dir", &dir]).await,
        ok()
    );
    assert!(!served(&certs, tls_port, &WITH_CERT).await);
    // Under a hash link's name, as `openssl rehash` names it, it counts.
    let ca_dir = tempfile::tempdir().unwrap();
    std::fs::copy(certs.path("ca.crt"), ca_dir.path().join("0a1b2c3d.0")).unwrap();
    let dir = ca_dir.path().to_string_lossy().into_owned();
    assert_eq!(
        tcp.call(&["CONFIG", "SET", "tls-ca-cert-dir", &dir]).await,
        ok()
    );
    assert!(served(&certs, tls_port, &WITH_CERT).await);

    // A new certificate and its key, together.
    let set = tcp
        .call(&[
            "CONFIG",
            "SET",
            "tls-cert-file",
            &certs.file("server2.crt"),
            "tls-key-file",
            &certs.file("server2.key"),
        ])
        .await;
    assert_eq!(set, ok());
    let c = tls(&certs, tls_port, &WITH_CERT).await;
    let shown = c.tls_peer_certificate();
    let expected: Vec<u8> = CertificateDer::from_pem_file(certs.path("server2.crt"))
        .unwrap()
        .to_vec();
    assert_eq!(shown, expected);
}

/// A `tls-*` setting is put back when a setting given after it fails,
/// as Redis puts back every value of a `CONFIG SET` that fails: here the
/// AOF, which cannot be turned on where a file holds its directory's name.
#[tokio::test]
async fn a_tls_setting_is_put_back_when_a_later_setting_fails() {
    let certs = Certs::new();
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("appendonlydir"), b"").unwrap();
    let aof_dir = dir.path().to_owned();
    let (mut tcp, tls_port) = start_tls_with(&certs, redis_rs::AuthClients::Yes, move |config| {
        config.dir = aof_dir;
    })
    .await;
    let tls12 = Offer {
        versions: &[&rustls::version::TLS12],
        ..WITH_CERT
    };
    tls(&certs, tls_port, &tls12).await;
    let other_port = free_port().to_string();
    for args in [
        ["tls-protocols", "TLSv1.3", "appendonly", "yes"],
        ["tls-port", &other_port, "appendonly", "yes"],
    ] {
        let mut command = vec!["CONFIG", "SET"];
        command.extend(args);
        assert_eq!(
            tcp.call(&command).await,
            set_failed("appendonly", "Unable to turn on AOF. Check server logs."),
            "{args:?}"
        );
    }
    assert_eq!(
        get(&mut tcp, "tls-protocols").await,
        pair("tls-protocols", "")
    );
    assert_eq!(
        get(&mut tcp, "tls-port").await,
        pair("tls-port", &tls_port.to_string())
    );
    assert!(served(&certs, tls_port, &tls12).await);
    let other_port: u16 = other_port.parse().unwrap();
    assert!(TcpStream::connect(("127.0.0.1", other_port)).await.is_err());
    assert_eq!(
        tls_listener_info(&mut tcp).await,
        Some(format!("name=tls,bind=127.0.0.1,port={tls_port}"))
    );
}

/// `tls-protocols` and `tls-ciphersuites` set to the value they have do
/// not build the context again, as Redis applies a setting that is not
/// volatile only when it changes, while a file setting does.
#[tokio::test]
async fn a_list_set_to_its_value_builds_nothing() {
    let certs = Certs::new();
    let (mut tcp, tls_port) = start_tls(&certs, redis_rs::AuthClients::No).await;
    tls(&certs, tls_port, &DEFAULT).await;
    std::fs::write(certs.path("server.key"), "").unwrap();
    for name in ["tls-protocols", "tls-ciphersuites"] {
        assert_eq!(tcp.call(&["CONFIG", "SET", name, ""]).await, ok(), "{name}");
    }
    assert_eq!(
        tcp.call(&["CONFIG", "SET", "tls-key-file", &certs.file("server.key")])
            .await,
        set_failed("tls-key-file", UNABLE_TO_UPDATE)
    );
    assert!(served(&certs, tls_port, &DEFAULT).await);
}

/// Setting a certificate's file to the path it has reads the file again,
/// as Redis applies its file settings whether they change or not, so a
/// certificate renewed in place is served once it is set.
#[tokio::test]
async fn a_certificate_set_again_is_read_again() {
    let certs = Certs::new();
    let (mut tcp, tls_port) = start_tls(&certs, redis_rs::AuthClients::No).await;
    let der = |name: &str| {
        CertificateDer::from_pem_file(certs.path(name))
            .unwrap()
            .to_vec()
    };
    assert_eq!(
        tls(&certs, tls_port, &DEFAULT).await.tls_peer_certificate(),
        der("server.crt")
    );
    for name in ["crt", "key"] {
        std::fs::copy(
            certs.path(&format!("server2.{name}")),
            certs.path(&format!("server.{name}")),
        )
        .unwrap();
    }
    assert_eq!(
        tcp.call(&["CONFIG", "SET", "tls-cert-file", &certs.file("server.crt")])
            .await,
        ok()
    );
    assert_eq!(
        tls(&certs, tls_port, &DEFAULT).await.tls_peer_certificate(),
        der("server2.crt")
    );
}

/// A client certificate resolver that keeps the CA names the server
/// asked for, and shows no certificate.
#[derive(Debug, Default)]
struct Hints(std::sync::Mutex<Option<Vec<Vec<u8>>>>);

impl rustls::client::ResolvesClientCert for Hints {
    fn resolve(
        &self,
        root_hint_subjects: &[&[u8]],
        _: &[rustls::SignatureScheme],
    ) -> Option<Arc<rustls::sign::CertifiedKey>> {
        *self.0.lock().unwrap() = Some(root_hint_subjects.iter().map(|s| s.to_vec()).collect());
        None
    }

    fn has_certs(&self) -> bool {
        false
    }
}

/// A server that asks for a client certificate names no CA, as Redis
/// sends OpenSSL's empty list, which leaves a client to pick any.
#[tokio::test]
async fn a_certificate_request_names_no_ca() {
    let certs = Certs::new();
    let (_tcp, tls_port) = start_tls(&certs, redis_rs::AuthClients::Optional).await;
    tls(&certs, tls_port, &DEFAULT).await;
    let mut roots = RootCertStore::empty();
    roots.add_parsable_certificates(
        CertificateDer::pem_file_iter(certs.path("ca.crt"))
            .unwrap()
            .map(Result::unwrap),
    );
    let hints = Arc::new(Hints::default());
    #[allow(deprecated)]
    let provider = rustls::crypto::ring::default_provider();
    let config = ClientConfig::builder_with_provider(Arc::new(provider))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_root_certificates(roots)
        .with_client_cert_resolver(Arc::clone(&hints) as _);
    let tcp = TcpStream::connect(("127.0.0.1", tls_port)).await.unwrap();
    TlsConnector::from(Arc::new(config))
        .connect(ServerName::try_from("localhost").unwrap(), tcp)
        .await
        .unwrap();
    assert_eq!(*hints.0.lock().unwrap(), Some(Vec::new()));
}

/// `tls-protocols` and `tls-ciphersuites` limit what a handshake may
/// agree on, as Redis reads them.
#[tokio::test]
async fn tls_protocols_and_ciphersuites_limit_the_handshake() {
    let certs = Certs::new();
    let (mut tcp, tls_port) = start_tls(&certs, redis_rs::AuthClients::No).await;
    let c = tls(&certs, tls_port, &DEFAULT).await;
    assert_eq!(c.tls_version(), ProtocolVersion::TLSv1_3);

    assert_eq!(
        tcp.call(&["CONFIG", "SET", "tls-protocols", "tlsv1.2"])
            .await,
        ok()
    );
    assert_eq!(
        get(&mut tcp, "tls-protocols").await,
        pair("tls-protocols", "tlsv1.2")
    );
    let c = tls(&certs, tls_port, &DEFAULT).await;
    assert_eq!(c.tls_version(), ProtocolVersion::TLSv1_2);
    let only_tls13 = Offer {
        versions: &[&rustls::version::TLS13],
        ..DEFAULT
    };
    assert!(!served(&certs, tls_port, &only_tls13).await);
    // TLS 1.0 and 1.1 are known, but this server has neither.
    assert_eq!(
        tcp.call(&["CONFIG", "SET", "tls-protocols", "TLSv1 TLSv1.1"])
            .await,
        set_failed("tls-protocols", UNABLE_TO_UPDATE)
    );
    assert_eq!(
        tcp.call(&["CONFIG", "SET", "tls-protocols", ""]).await,
        ok()
    );
    assert_eq!(
        get(&mut tcp, "tls-protocols").await,
        pair("tls-protocols", "")
    );

    // Names it does not know are skipped, as long as it knows one.
    let set = tcp
        .call(&[
            "CONFIG",
            "SET",
            "tls-ciphersuites",
            "bogus:TLS_CHACHA20_POLY1305_SHA256",
        ])
        .await;
    assert_eq!(set, ok());
    let chacha = Offer {
        tls13_suite: Some("TLS13_CHACHA20_POLY1305_SHA256"),
        versions: &[&rustls::version::TLS13],
        ..DEFAULT
    };
    let aes = Offer {
        tls13_suite: Some("TLS13_AES_128_GCM_SHA256"),
        versions: &[&rustls::version::TLS13],
        ..DEFAULT
    };
    assert!(served(&certs, tls_port, &chacha).await);
    assert!(!served(&certs, tls_port, &aes).await);
    assert_eq!(
        tcp.call(&["CONFIG", "SET", "tls-ciphersuites", ""]).await,
        ok()
    );
    assert!(served(&certs, tls_port, &aes).await);
}

/// The flags set TLS up as the settings do, with I/O threads too, so a
/// TLS stream moves between runtimes whatever the suite's thread count;
/// and a context that does not build stops the server, as Redis exits.
#[tokio::test]
async fn the_binary_serves_tls_as_its_flags_say() {
    let certs = Certs::new();
    let dir = tempfile::tempdir().unwrap();
    let tls_port = free_port();
    let port = tls_port.to_string();
    let (cert, key, ca) = (
        certs.file("server.crt"),
        certs.file("server.key"),
        certs.file("ca.crt"),
    );
    // The CA under a hash link's name, as OpenSSL looks it up.
    let ca_dir = tempfile::tempdir().unwrap();
    std::fs::copy(&ca, ca_dir.path().join("0a1b2c3d.0")).unwrap();
    let (_server, mut tcp) = common::binary::start_without_aof(
        dir.path(),
        &[
            "--tls-port",
            &port,
            "--tls-cert-file",
            &cert,
            "--tls-key-file",
            &key,
            "--tls-ca-cert-dir",
            ca_dir.path().to_str().unwrap(),
            "--tls-auth-clients",
            "optional",
            "--tls-protocols",
            "TLSv1.2",
            "--io-threads",
            "4",
        ],
    )
    .await;
    let c = tls(&certs, tls_port, &DEFAULT).await;
    assert_eq!(c.tls_version(), ProtocolVersion::TLSv1_2);
    assert!(served(&certs, tls_port, &WITH_CERT).await);
    // A pipeline and a reply larger than the socket takes at once, read
    // late, on a client an I/O thread serves.
    let mut c = tls(&certs, tls_port, &WITH_CERT).await;
    let pipeline: Vec<[&str; 2]> = (0..1000).map(|_| ["INCR", "n"]).collect();
    let pipeline: Vec<&[&str]> = pipeline.iter().map(<[&str; 2]>::as_slice).collect();
    c.send_many(&pipeline).await;
    assert_eq!(c.replies(1000).await.last(), Some(&Value::Integer(1000)));
    let big = "x".repeat(8 << 20);
    assert_eq!(c.call(&["SET", "big", &big]).await, ok());
    c.send(&["GET", "big"]).await;
    sleep(Duration::from_millis(300)).await;
    assert_eq!(c.reply().await, bulk(&big));
    let info = tcp.call(&["INFO", "server"]).await;
    let Value::Bulk(info) = info else {
        panic!("{info:?}")
    };
    assert!(
        info.contains(&format!(
            "listener1:name=tls,bind=127.0.0.1,port={tls_port}\r\n"
        )),
        "{info}"
    );
    c.send(&["QUIT"]).await;
    let (read, end) = c.read_to_close().await;
    assert_eq!(read, b"+OK\r\n");
    assert!(end.is_ok(), "{end:?}");
    for (name, value) in [
        ("tls-port", port.as_str()),
        ("tls-cert-file", &cert),
        ("tls-ca-cert-file", ""),
        ("tls-auth-clients", "optional"),
    ] {
        assert_eq!(get(&mut tcp, name).await, pair(name, value));
    }

    let output = std::process::Command::new(env!("CARGO_BIN_EXE_redis-rs"))
        .args([
            "--port",
            &free_port().to_string(),
            "--tls-port",
            &free_port().to_string(),
        ])
        .args(["--tls-cert-file", &cert, "--tls-key-file", &key])
        .arg("--dir")
        .arg(dir.path())
        .arg("--tls-ca-cert-file")
        .arg(Path::new(&ca).with_extension("missing"))
        .arg("--unixsocket")
        .arg(dir.path().join("redis.sock"))
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("Failed to configure TLS. Check logs for more info."),
        "{stderr}"
    );
    // TLS is set up before the Unix socket, as in Redis, so none is left.
    assert!(!dir.path().join("redis.sock").exists());
}

/// Wait until `c` sees `count` clients in `CLIENT LIST`: a closed one
/// leaves once its connection's task ends.
async fn wait_for_clients(c: &mut Client, count: usize) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let Value::Bulk(list) = c.call(&["CLIENT", "LIST"]).await else {
            panic!("CLIENT LIST replied with no text");
        };
        if list.lines().count() == count {
            return;
        }
        assert!(Instant::now() < deadline, "never {count} clients: {list}");
        sleep(Duration::from_millis(10)).await;
    }
}

/// `rejected_connections`, as `c` reads it.
async fn rejected(c: &mut Client) -> u64 {
    let Value::Bulk(info) = c.call(&["INFO", "stats"]).await else {
        panic!("INFO replied with no text");
    };
    info.lines()
        .find_map(|line| line.strip_prefix("rejected_connections:"))
        .unwrap()
        .parse()
        .unwrap()
}

/// As Redis 8.12, which makes a TLS client before its handshake: a TLS
/// connection counts against `maxclients` from its accept, and one past
/// it is closed before its handshake with nothing written, and counted in
/// `rejected_connections`.
#[tokio::test]
async fn a_tls_connection_counts_against_maxclients_from_accept() {
    let certs = Certs::new();
    // A handshake deadline long past the test, so the stalled handshake
    // below holds its place throughout.
    let (mut tcp, tls_port) = start_tls_with(&certs, redis_rs::AuthClients::Yes, |config| {
        config.tls.set_handshake_timeout(Duration::from_secs(60));
    })
    .await;
    drop(tls(&certs, tls_port, &WITH_CERT).await);
    wait_for_clients(&mut tcp, 1).await;
    assert_eq!(tcp.call(&["CONFIG", "SET", "maxclients", "2"]).await, ok());
    let before = rejected(&mut tcp).await;

    // Its handshake not started, it takes the last place, once the server
    // has accepted it.
    let mut stalled = TcpStream::connect(("127.0.0.1", tls_port)).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    let port = tcp.peer_port();
    loop {
        let mut other = Client::connect(port).await;
        let read = other.read_up_to(64, Duration::from_millis(500)).await;
        if read == b"-ERR max number of clients reached\r\n" {
            break;
        }
        // Accepted before the TLS connection was, which may then have
        // been refused: start again with both gone.
        drop(other);
        wait_for_clients(&mut tcp, 1).await;
        stalled = TcpStream::connect(("127.0.0.1", tls_port)).await.unwrap();
        assert!(
            Instant::now() < deadline,
            "the TLS connection never counted"
        );
    }

    // A TLS client past it, closed with nothing written.
    let refused = try_tls(&certs, tls_port, &WITH_CERT).await;
    assert!(refused.is_err(), "a TLS client past maxclients was served");
    assert!(rejected(&mut tcp).await >= before + 2);

    // Once the stalled handshake fails, its place is free.
    drop(stalled);
    let deadline = Instant::now() + Duration::from_secs(5);
    while !served(&certs, tls_port, &WITH_CERT).await {
        assert!(
            Instant::now() < deadline,
            "the stalled handshake kept its place"
        );
        sleep(Duration::from_millis(50)).await;
    }
}

/// `timeout` closes a TLS client idle past it, as any other, and a
/// handshake that stalls past it, as Redis 8.12 closes its client made at
/// accept: measured from the accept, so bytes sent during the handshake do
/// not hold it open, and well before the handshake deadline.
#[tokio::test]
async fn timeout_closes_an_idle_tls_client_and_a_stalled_handshake() {
    let certs = Certs::new();
    let (mut tcp, tls_port) = start_tls_with(&certs, redis_rs::AuthClients::Yes, |config| {
        config.tls.set_handshake_timeout(Duration::from_secs(60));
    })
    .await;
    let mut idle = tls(&certs, tls_port, &WITH_CERT).await;
    assert_eq!(idle.call(&["PING"]).await, Value::String("PONG".to_owned()));
    let idle_since = Instant::now();
    assert_eq!(tcp.call(&["CONFIG", "SET", "timeout", "1"]).await, ok());
    let mut stalled = TcpStream::connect(("127.0.0.1", tls_port)).await.unwrap();
    let mut trickled = TcpStream::connect(("127.0.0.1", tls_port)).await.unwrap();
    let since = Instant::now();

    // The start of a ClientHello, a byte at a time, never finished.
    let trickle = tokio::spawn(async move {
        let hello = [
            0x16, 3, 1, 2, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
        ];
        let mut buf = [0; 16];
        for byte in hello {
            if trickled.write_all(&[byte]).await.is_err() {
                return;
            }
            if let Ok(read) =
                tokio::time::timeout(Duration::from_millis(250), trickled.read(&mut buf)).await
            {
                assert!(matches!(read, Ok(0) | Err(_)), "{read:?}");
                return;
            }
        }
        panic!("the trickled handshake was kept open");
    });

    let (read, end) = idle.read_to_close().await;
    assert_eq!(read, b"");
    assert!(end.is_ok(), "{end:?}");
    assert!(idle_since.elapsed() > Duration::from_millis(900));

    let mut buf = [0; 16];
    let read = tokio::time::timeout(Duration::from_secs(10), stalled.read(&mut buf))
        .await
        .expect("the stalled handshake was kept open");
    assert!(matches!(read, Ok(0) | Err(_)), "{read:?}");
    let closed = since.elapsed();
    assert!(
        closed > Duration::from_millis(900) && closed < Duration::from_millis(2600),
        "closed after {closed:?}"
    );
    trickle.await.unwrap();
    assert!(since.elapsed() < Duration::from_millis(4000));
}

/// A TLS client's idle time counts from its accept, not from the end of
/// its handshake, as Redis makes the client at the accept. Here the
/// client sends its first handshake byte only after more than the
/// `timeout` set once the handshake is done, so the client is closed at
/// once; counted from the end of the handshake, it would last the whole
/// `timeout` more.
#[tokio::test]
async fn a_tls_client_is_idle_from_its_accept() {
    let certs = Certs::new();
    let (mut tcp, tls_port) = start_tls_with(&certs, redis_rs::AuthClients::Yes, |config| {
        config.tls.set_handshake_timeout(Duration::from_secs(60));
    })
    .await;
    // Once the TLS listener is up.
    drop(tls(&certs, tls_port, &WITH_CERT).await);
    wait_for_clients(&mut tcp, 1).await;
    let socket = TcpStream::connect(("127.0.0.1", tls_port)).await.unwrap();
    sleep(Duration::from_secs(5)).await;
    let mut c = try_tls_over(&certs, socket, &WITH_CERT).await.unwrap();
    // Until the server has the client, so the close below is the
    // registered client's, not the handshake's.
    wait_for_clients(&mut tcp, 2).await;
    // Set from another client, so this one sends nothing.
    assert_eq!(tcp.call(&["CONFIG", "SET", "timeout", "3"]).await, ok());
    let set = Instant::now();
    let (read, _) = c.read_to_close().await;
    assert_eq!(read, b"");
    let closed = set.elapsed();
    assert!(
        closed < Duration::from_millis(1500),
        "closed after {closed:?}"
    );
}

/// Wait until `port` takes connections.
async fn listening(port: u16) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while TcpStream::connect(("127.0.0.1", port)).await.is_err() {
        assert!(Instant::now() < deadline, "nothing on {port}");
        sleep(Duration::from_millis(10)).await;
    }
}

/// A field of `INFO`, as text.
async fn info_field(c: &mut Client, field: &str) -> Option<String> {
    let info = c.call(&["INFO"]).await;
    let Value::Bulk(info) = info else {
        panic!("{info:?}")
    };
    let prefix = format!("{field}:");
    info.lines()
        .find_map(|line| line.strip_prefix(prefix.as_str()))
        .map(str::to_owned)
}

/// Wait until `field` of `c`'s `INFO` is `value`, failing after a while.
async fn wait_for_info(c: &mut Client, field: &str, value: &str) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while info_field(c, field).await.as_deref() != Some(value) {
        assert!(Instant::now() < deadline, "{field} never {value}");
        sleep(Duration::from_millis(20)).await;
    }
}

/// A replica of the server whose TLS port is `leader_tls_port`, with the
/// certificates in `certs` and `tls-replication` as `replication` says,
/// and `setup` run on its config too: a client to it.
async fn start_tls_replica(
    certs: &Certs,
    leader_tls_port: u16,
    replication: bool,
    setup: impl FnOnce(&mut redis_rs::Config) + Send + 'static,
) -> Client {
    let (cert, key, ca) = (
        certs.file("server.crt"),
        certs.file("server.key"),
        certs.file("ca.crt"),
    );
    let port = common::start_server_with(Some(leader_tls_port), move |config| {
        let mut tls = config.tls.settings_mut();
        tls.cert_file = Some(cert);
        tls.key_file = Some(key);
        tls.ca_cert_file = Some(ca);
        tls.replication = replication;
        drop(tls);
        setup(config);
    });
    Client::connect(port).await
}

/// A replica with `tls-replication` on syncs from its leader's TLS port,
/// showing its certificate, which the leader requires, and checking the
/// leader's against the CA but not its name, as Redis does: the leader's
/// names only `localhost`, and the replica connects to `127.0.0.1`. It
/// tells the leader its own TLS port to be reached on, as Redis'
/// `slaveGetPortStr` does.
#[tokio::test]
async fn a_replica_syncs_from_its_leader_over_tls() {
    let certs = Certs::new();
    let (cert, key) = (certs.file("server2.crt"), certs.file("server2.key"));
    let (mut leader, leader_tls_port) =
        start_tls_with(&certs, redis_rs::AuthClients::Yes, move |config| {
            let mut tls = config.tls.settings_mut();
            tls.cert_file = Some(cert);
            tls.key_file = Some(key);
        })
        .await;
    tls(&certs, leader_tls_port, &WITH_CERT).await;
    assert_eq!(leader.call(&["SET", "before", "1"]).await, ok());
    let replica_tls_port = free_port();
    let mut replica = start_tls_replica(&certs, leader_tls_port, true, move |config| {
        config.tls.settings_mut().port = replica_tls_port;
    })
    .await;
    wait_for_info(&mut replica, "master_link_status", "up").await;
    assert_eq!(leader.call(&["SET", "after", "2"]).await, ok());
    let deadline = Instant::now() + Duration::from_secs(10);
    while replica.call(&["GET", "after"]).await != bulk("2") {
        assert!(
            Instant::now() < deadline,
            "the write never reached the replica"
        );
        sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(replica.call(&["GET", "before"]).await, bulk("1"));
    let role = leader.call(&["ROLE"]).await;
    let Value::Array(role) = role else {
        panic!("{role:?}")
    };
    let Value::Array(replicas) = &role[2] else {
        panic!("{role:?}")
    };
    let Value::Array(replica) = &replicas[0] else {
        panic!("{role:?}")
    };
    assert_eq!(replica[1], bulk(&replica_tls_port.to_string()), "{role:?}");
}

/// A replica pointed at a host name, rather than an address, syncs over
/// TLS too, its handshake naming that host, as Redis' `connTLSConnect`
/// sends SNI for a name only.
#[tokio::test]
async fn a_replica_syncs_over_tls_from_a_leader_named_by_host() {
    let certs = Certs::new();
    let (mut leader, leader_tls_port) = start_tls(&certs, redis_rs::AuthClients::Yes).await;
    tls(&certs, leader_tls_port, &WITH_CERT).await;
    let mut replica = start_tls_replica(&certs, leader_tls_port, true, |_| {}).await;
    wait_for_info(&mut replica, "master_link_status", "up").await;
    let port = leader_tls_port.to_string();
    assert_eq!(replica.call(&["REPLICAOF", "localhost", &port]).await, ok());
    wait_for_info(&mut replica, "master_host", "localhost").await;
    assert_eq!(leader.call(&["SET", "named", "1"]).await, ok());
    let deadline = Instant::now() + Duration::from_secs(10);
    while replica.call(&["GET", "named"]).await != bulk("1") {
        assert!(
            Instant::now() < deadline,
            "the write never reached the replica"
        );
        sleep(Duration::from_millis(20)).await;
    }
    wait_for_info(&mut replica, "master_link_status", "up").await;
}

/// A replica does not sync from a leader whose certificate the CA did not
/// sign, nor, without `tls-replication`, from a TLS port at all.
#[tokio::test]
async fn a_replica_syncs_only_from_a_leader_its_ca_signed() {
    let certs = Certs::new();
    let (cert, key) = (certs.file("stranger.crt"), certs.file("stranger.key"));
    let (_stranger, stranger_port) =
        start_tls_with(&certs, redis_rs::AuthClients::No, move |config| {
            let mut tls = config.tls.settings_mut();
            tls.cert_file = Some(cert);
            tls.key_file = Some(key);
        })
        .await;
    let (_leader, leader_tls_port) = start_tls(&certs, redis_rs::AuthClients::No).await;
    tls(&certs, leader_tls_port, &DEFAULT).await;
    let mut refused = start_tls_replica(&certs, stranger_port, true, |_| {}).await;
    let mut plain = start_tls_replica(&certs, leader_tls_port, false, |_| {}).await;
    sleep(Duration::from_secs(1)).await;
    for replica in [&mut refused, &mut plain] {
        assert_eq!(
            info_field(replica, "master_link_status").await.as_deref(),
            Some("down")
        );
    }
}

/// `tls-replication` and `tls-cluster` need a CA, as Redis'
/// `tlsConfigure` refuses either without one, and either builds the
/// context even while `tls-port` is 0, as its `applyTlsCfg` does, so a
/// file that does not build is refused then.
#[tokio::test]
async fn tls_replication_and_tls_cluster_build_the_context() {
    let certs = Certs::new();
    let mut tcp = Client::connect(common::start_server(None)).await;
    // So only these two ask for a CA.
    assert_eq!(
        tcp.call(&["CONFIG", "SET", "tls-auth-clients", "no"]).await,
        ok()
    );
    for (name, file) in [
        ("tls-cert-file", "server.crt"),
        ("tls-key-file", "server.key"),
    ] {
        let set = tcp.call(&["CONFIG", "SET", name, &certs.file(file)]).await;
        assert_eq!(set, ok(), "{name}");
    }
    for name in ["tls-replication", "tls-cluster"] {
        assert_eq!(get(&mut tcp, name).await, pair(name, "no"));
        assert_eq!(
            tcp.call(&["CONFIG", "SET", name, "yes"]).await,
            set_failed(name, UNABLE_TO_UPDATE)
        );
        assert_eq!(get(&mut tcp, name).await, pair(name, "no"));
        assert_eq!(
            tcp.call(&["CONFIG", "SET", name, "maybe"]).await,
            set_failed(name, "argument must be 'yes' or 'no'")
        );
    }
    let ca = certs.file("ca.crt");
    assert_eq!(
        tcp.call(&[
            "CONFIG",
            "SET",
            "tls-ca-cert-file",
            &ca,
            "tls-replication",
            "yes"
        ])
        .await,
        ok()
    );
    assert_eq!(
        tcp.call(&["CONFIG", "SET", "tls-cert-file", "/nonexistent"])
            .await,
        set_failed("tls-cert-file", UNABLE_TO_UPDATE)
    );
    // Set to the value it has, it builds nothing, as Redis applies it
    // only when it changes.
    std::fs::write(certs.path("server.key"), "").unwrap();
    assert_eq!(
        tcp.call(&["CONFIG", "SET", "tls-replication", "yes"]).await,
        ok()
    );
    assert_eq!(
        tcp.call(&["CONFIG", "SET", "tls-cluster", "yes"]).await,
        set_failed("tls-cluster", UNABLE_TO_UPDATE)
    );
    assert_eq!(
        get(&mut tcp, "tls-cluster").await,
        pair("tls-cluster", "no")
    );
}

/// `MIGRATE` connects to its target over TLS while `tls-cluster` is on,
/// as Redis' `connTypeOfCluster` picks, showing the server's certificate,
/// which the target requires. Plain TCP to a TLS port fails as Redis'
/// does, and so does a target whose certificate the CA did not sign.
#[tokio::test]
async fn migrate_goes_over_tls_while_tls_cluster_is_on() {
    let certs = Certs::new();
    let (mut target, target_port) = start_tls(&certs, redis_rs::AuthClients::Yes).await;
    tls(&certs, target_port, &WITH_CERT).await;
    let (cert, key) = (certs.file("stranger.crt"), certs.file("stranger.key"));
    let (_stranger, stranger_port) =
        start_tls_with(&certs, redis_rs::AuthClients::No, move |config| {
            let mut tls = config.tls.settings_mut();
            tls.cert_file = Some(cert);
            tls.key_file = Some(key);
        })
        .await;
    listening(stranger_port).await;
    let (mut source, _) = start_tls(&certs, redis_rs::AuthClients::No).await;
    let port = target_port.to_string();
    assert_eq!(source.call(&["SET", "k", "v"]).await, ok());
    assert_eq!(
        source
            .call(&["MIGRATE", "127.0.0.1", &port, "k", "0", "1000"])
            .await,
        err("IOERR error or timeout reading to target instance")
    );
    assert_eq!(
        source.call(&["CONFIG", "SET", "tls-cluster", "yes"]).await,
        ok()
    );
    assert_eq!(
        source
            .call(&[
                "MIGRATE",
                "127.0.0.1",
                &stranger_port.to_string(),
                "k",
                "0",
                "1000"
            ])
            .await,
        err("IOERR error or timeout connecting to the client")
    );
    assert_eq!(
        source
            .call(&["MIGRATE", "127.0.0.1", &port, "k", "0", "1000"])
            .await,
        ok()
    );
    assert_eq!(target.call(&["GET", "k"]).await, bulk("v"));
    assert_eq!(source.call(&["EXISTS", "k"]).await, common::int(0));
}

/// MIGRATE's TLS handshake ends within its timeout as a whole, as a
/// target that sends a byte at a time, each well within it, would
/// otherwise hold the server past it.
#[tokio::test]
async fn a_migrate_handshake_that_trickles_is_cut_off() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let trickle_port = listener.local_addr().unwrap().port();
    let trickler = std::thread::spawn(move || {
        use std::io::Write;
        let (mut peer, _) = listener.accept().unwrap();
        // The header of a handshake record its body never completes.
        let _ = peer.write_all(&[0x16, 0x03, 0x03, 0x40, 0x00]);
        for _ in 0..40 {
            std::thread::sleep(Duration::from_millis(100));
            if peer.write_all(&[0]).is_err() {
                break;
            }
        }
    });
    let certs = Certs::new();
    let (mut source, _) = start_tls(&certs, redis_rs::AuthClients::No).await;
    assert_eq!(source.call(&["SET", "k", "v"]).await, ok());
    assert_eq!(
        source.call(&["CONFIG", "SET", "tls-cluster", "yes"]).await,
        ok()
    );
    let started = Instant::now();
    assert_eq!(
        source
            .call(&[
                "MIGRATE",
                "127.0.0.1",
                &trickle_port.to_string(),
                "k",
                "0",
                "500"
            ])
            .await,
        err("IOERR error or timeout connecting to the client")
    );
    let took = started.elapsed();
    assert!(took < Duration::from_secs(3), "took {took:?}");
    trickler.join().unwrap();
}
