//! TLS for clients, as Redis' `tls-*` settings configure it: a listener on
//! `tls-port`, whose clients go through a handshake before they are
//! served as those on the other sockets are.
//!
//! As Redis' `tlsConfigure`, the settings make a context, which the
//! listener's handshakes use: built when TLS is turned on, and again when
//! a setting changes while it is on. A context that fails to build changes
//! nothing, and `CONFIG SET` puts every value it set back.

use std::cell::{Cell, Ref, RefCell, RefMut};
use std::fs;
use std::future::poll_fn;
use std::io;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::rc::Rc;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use rustls::client::danger::HandshakeSignatureValid;
use rustls::crypto::{ring, CryptoProvider};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, UnixTime};
use rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use rustls::server::WebPkiClientVerifier;
use rustls::version::{TLS12, TLS13};
use rustls::{
    CertificateError, DigitallySignedStruct, DistinguishedName, RootCertStore, ServerConfig,
    SignatureScheme, SupportedCipherSuite, SupportedProtocolVersion,
};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::Notify;
use tokio_rustls::TlsAcceptor;

/// Redis' reason a `CONFIG SET` fails once the context does not build.
const UNABLE_TO_UPDATE: &str = "Unable to update TLS configuration. Check server logs.";
/// Redis' reason a `CONFIG SET tls-port` fails once the port cannot be bound.
const UNABLE_TO_LISTEN: &str = "Unable to listen on this port. Check server logs.";

/// Whether a client on `tls-port` must show a certificate the CA signed,
/// as Redis' `tls-auth-clients`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AuthClients {
    /// None is asked for.
    No,
    /// One is required.
    #[default]
    Yes,
    /// One is asked for, and checked if given.
    Optional,
}

impl AuthClients {
    /// In Redis' order, which its errors list them in.
    pub const NAMES: [&'static str; 3] = ["no", "yes", "optional"];
    const ALL: [AuthClients; 3] = [AuthClients::No, AuthClients::Yes, AuthClients::Optional];

    /// The mode at `i` in [`NAMES`](Self::NAMES).
    #[must_use]
    pub fn from_index(i: usize) -> Self {
        Self::ALL[i]
    }

    /// As `CONFIG GET` shows it.
    #[must_use]
    pub fn name(self) -> &'static str {
        Self::NAMES[self as usize]
    }
}

/// The `tls-*` settings, as Redis keeps them: an empty file name or list
/// is none, which `CONFIG GET` shows as empty.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TlsSettings {
    /// `tls-port`: 0 for no listener.
    pub port: u16,
    /// `tls-cert-file`: the server's certificate chain, in PEM.
    pub cert_file: Option<String>,
    /// `tls-key-file`: its private key, in PEM.
    pub key_file: Option<String>,
    /// `tls-ca-cert-file`: the CA certificates clients are checked
    /// against, in PEM.
    pub ca_cert_file: Option<String>,
    /// `tls-ca-cert-dir`: a directory of more of them.
    pub ca_cert_dir: Option<String>,
    /// `tls-protocols`: the versions to allow, split at each space.
    pub protocols: Option<String>,
    /// `tls-ciphersuites`: the TLS 1.3 cipher suites to allow, split at
    /// each colon.
    pub ciphersuites: Option<String>,
    /// `tls-auth-clients`.
    pub auth_clients: AuthClients,
}

/// A `tls-*` setting that `CONFIG SET` changes, and which may fail to
/// apply, or which one that may fail reads, as the context reads
/// `tls-auth-clients` to know whether it needs a CA.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TlsField {
    Port,
    AuthClients,
    CertFile,
    KeyFile,
    CaCertFile,
    CaCertDir,
    Protocols,
    Ciphersuites,
}

/// A checked value of a [`TlsField`].
#[derive(Clone, Debug)]
pub enum TlsValue {
    Port(u16),
    AuthClients(AuthClients),
    /// A file name or list, `None` if empty.
    Text(Option<String>),
}

impl TlsField {
    /// Its name, as Redis names it in errors.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            TlsField::Port => "tls-port",
            TlsField::AuthClients => "tls-auth-clients",
            TlsField::CertFile => "tls-cert-file",
            TlsField::KeyFile => "tls-key-file",
            TlsField::CaCertFile => "tls-ca-cert-file",
            TlsField::CaCertDir => "tls-ca-cert-dir",
            TlsField::Protocols => "tls-protocols",
            TlsField::Ciphersuites => "tls-ciphersuites",
        }
    }

    /// The text setting it is, if it is one.
    fn text(self, settings: &mut TlsSettings) -> Option<&mut Option<String>> {
        Some(match self {
            TlsField::Port | TlsField::AuthClients => return None,
            TlsField::CertFile => &mut settings.cert_file,
            TlsField::KeyFile => &mut settings.key_file,
            TlsField::CaCertFile => &mut settings.ca_cert_file,
            TlsField::CaCertDir => &mut settings.ca_cert_dir,
            TlsField::Protocols => &mut settings.protocols,
            TlsField::Ciphersuites => &mut settings.ciphersuites,
        })
    }

    /// Set `value` in `settings`, as Redis' set step: no file is read
    /// and no socket bound, which the applies do.
    fn store(self, settings: &mut TlsSettings, value: &TlsValue) {
        match (self.text(settings), value) {
            (Some(text), TlsValue::Text(value)) => text.clone_from(value),
            (None, &TlsValue::Port(port)) => settings.port = port,
            (None, &TlsValue::AuthClients(auth)) => settings.auth_clients = auth,
            _ => unreachable!("{} given the wrong kind of value", self.name()),
        }
    }
}

/// The server's TLS: its settings, the context they built, and the
/// listener on `tls-port`.
#[derive(Default)]
pub struct Tls {
    settings: RefCell<TlsSettings>,
    context: RefCell<Option<Rc<Context>>>,
    listener: RefCell<Option<TcpListener>>,
    /// Told when the listener changes, so the accept loop polls the new one.
    changed: Notify,
    /// Whether TLS has been set up, at startup or by `tls-port`, as Redis
    /// gives its TLS listener a connection type then, which INFO shows.
    named: Cell<bool>,
    /// Whether the last value stored of `tls-protocols`, and of
    /// `tls-ciphersuites`, changed it, as Redis applies those only then.
    lists_changed: [Cell<bool>; 2],
    /// How long a client has to finish its handshake, if not
    /// [`HANDSHAKE_TIMEOUT`].
    handshake_timeout: Cell<Option<Duration>>,
}

/// How long a client has to finish its TLS handshake before it is closed.
/// Redis has no such deadline: it makes the client before the handshake,
/// so `maxclients`, `timeout` and `CLIENT KILL` reach one that stalls.
/// This server makes the client only once the handshake is done, so the
/// deadline is what stops a peer from holding a socket forever.
pub const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

impl Tls {
    /// The settings.
    pub fn settings(&self) -> Ref<'_, TlsSettings> {
        self.settings.borrow()
    }

    /// The settings, to change before the server starts.
    pub fn settings_mut(&self) -> RefMut<'_, TlsSettings> {
        self.settings.borrow_mut()
    }

    /// How long a client has to finish its handshake.
    #[must_use]
    pub fn handshake_timeout(&self) -> Duration {
        self.handshake_timeout.get().unwrap_or(HANDSHAKE_TIMEOUT)
    }

    /// Give clients `timeout` to finish their handshake, instead of
    /// [`HANDSHAKE_TIMEOUT`].
    pub fn set_handshake_timeout(&self, timeout: Duration) {
        self.handshake_timeout.set(Some(timeout));
    }

    /// Set up TLS as the settings ask for at startup, as Redis'
    /// `initListeners`: the context, if TLS is on, then the listener.
    ///
    /// # Errors
    /// Returns Redis' error if the context does not build or the port
    /// cannot be bound, at which Redis exits.
    pub fn start(&self) -> anyhow::Result<()> {
        if self.settings().port == 0 {
            return Ok(());
        }
        if self.build_context().is_err() {
            anyhow::bail!("Failed to configure TLS. Check logs for more info.");
        }
        self.named.set(true);
        if self.bind().is_err() {
            anyhow::bail!(
                "Failed listening on port {} (tls), aborting.",
                self.settings().port
            );
        }
        Ok(())
    }

    /// Set `field` to `value`, as `CONFIG SET` sets every value before
    /// it applies any, so an apply sees every value its command sets.
    pub fn store(&self, field: TlsField, value: &TlsValue) {
        let mut settings = self.settings_mut();
        let before = settings.clone();
        field.store(&mut settings, value);
        if let Some(changed) = Self::list(field).map(|list| &self.lists_changed[list]) {
            changed.set(*settings != before);
        }
    }

    /// The index in `lists_changed` of a list setting.
    fn list(field: TlsField) -> Option<usize> {
        match field {
            TlsField::Protocols => Some(0),
            TlsField::Ciphersuites => Some(1),
            _ => None,
        }
    }

    /// As Redis' `applyTlsCfg`: the context built again from the settings
    /// while TLS is on. It is built each time, even from the same files,
    /// as Redis' file settings are volatile, so setting one again reads
    /// the files again, as for a renewed certificate.
    ///
    /// # Errors
    /// Returns Redis' reason if the context does not build.
    pub fn apply_context(&self) -> Result<(), &'static str> {
        if self.settings().port == 0 {
            return Ok(());
        }
        self.build_context()
    }

    /// [`Tls::apply_context`] for `tls-protocols` or `tls-ciphersuites`,
    /// only if the value stored last changed it: Redis applies a setting
    /// that is not volatile only when it changes. Unlike Redis, the
    /// restore of a failed `CONFIG SET` skips it too when it did not
    /// change, where Redis applies it again, which differs only if the
    /// files changed on disk since the context was built.
    ///
    /// # Errors
    /// Returns Redis' reason if the context does not build.
    pub fn apply_list(&self, field: TlsField) -> Result<(), &'static str> {
        match Self::list(field) {
            Some(list) if !self.lists_changed[list].get() => Ok(()),
            _ => self.apply_context(),
        }
    }

    /// As Redis' `applyTLSPort`, which runs only for a port that changed:
    /// nothing while the listener is on the port already, or while there
    /// is none and the port is 0. Otherwise a context, if there is none
    /// yet, as Redis keeps the one it has; then the listener is closed
    /// and, unless the port is 0, bound again. Unlike in Redis, setting a
    /// port whose listener was lost, as by a restore that could not bind
    /// it again, binds it again.
    ///
    /// # Errors
    /// Returns Redis' reason if the context does not build or the port
    /// cannot be bound.
    pub fn apply_port(&self) -> Result<(), &'static str> {
        let port = self.settings().port;
        if self.bound_port() == (port != 0).then_some(port) {
            return Ok(());
        }
        if self.context.borrow().is_none() {
            self.build_context()?;
        }
        self.named.set(true);
        self.listener.replace(None);
        self.changed.notify_one();
        if port == 0 {
            return Ok(());
        }
        self.bind().map_err(|()| UNABLE_TO_LISTEN)
    }

    /// The port the listener is on, if there is one.
    fn bound_port(&self) -> Option<u16> {
        let listener = self.listener.borrow();
        listener
            .as_ref()
            .and_then(|listener| listener.local_addr().ok())
            .map(|addr| addr.port())
    }

    /// Build the context from the settings, logging why it does not.
    fn build_context(&self) -> Result<(), &'static str> {
        match Context::build(&self.settings()) {
            Ok(context) => {
                *self.context.borrow_mut() = Some(Rc::new(context));
                Ok(())
            }
            Err(reason) => {
                eprintln!("{reason}");
                Err(UNABLE_TO_UPDATE)
            }
        }
    }

    /// The TLS listener's INFO field, as Redis' `getListensInfoString`
    /// gives it once TLS has been set up: its bind address while it
    /// listens, and its port unless that is 0.
    #[must_use]
    pub fn listener_info(&self) -> Option<String> {
        if !self.named.get() {
            return None;
        }
        let bind = if self.listener.borrow().is_some() {
            ",bind=127.0.0.1"
        } else {
            ""
        };
        let port = match self.settings().port {
            0 => String::new(),
            port => format!(",port={port}"),
        };
        Some(format!("name=tls{bind}{port}"))
    }

    /// Listen on `tls-port`, as the server listens on its port, logging
    /// why it cannot.
    fn bind(&self) -> Result<(), ()> {
        let addr = SocketAddrV4::new(Ipv4Addr::LOCALHOST, self.settings().port);
        let bound = TcpSocket::new_v4().and_then(|socket| {
            // As Redis' `anetListen`, so a port just closed binds again.
            socket.set_reuseaddr(true)?;
            socket.bind(addr.into())?;
            socket.listen(511)
        });
        match bound {
            Ok(listener) => {
                self.listener.replace(Some(listener));
                self.changed.notify_one();
                Ok(())
            }
            Err(e) => {
                eprintln!(
                    "Warning: Could not create server TCP listening socket {addr}: bind: {e}"
                );
                Err(())
            }
        }
    }

    /// The next client on `tls-port`, before its handshake; never while
    /// there is no listener.
    ///
    /// # Errors
    /// Returns an error if accepting fails.
    pub async fn accept(&self) -> io::Result<(TcpStream, SocketAddr)> {
        loop {
            let changed = self.changed.notified();
            let accepted = poll_fn(|cx| match &*self.listener.borrow() {
                Some(listener) => listener.poll_accept(cx),
                None => Poll::Pending,
            });
            tokio::select! {
                accepted = accepted => return accepted,
                () = changed => {}
            }
        }
    }

    /// What runs the handshake of a client just accepted, as the context
    /// and `tls-auth-clients` say now.
    #[must_use]
    pub fn acceptor(&self) -> Option<TlsAcceptor> {
        let auth = self.settings().auth_clients;
        let context = self.context.borrow();
        let server = &context.as_ref()?.servers[auth as usize];
        Some(TlsAcceptor::from(Arc::clone(server)))
    }

    /// Close the listener, as Redis does when it shuts down.
    pub fn close(&self) {
        self.listener.replace(None);
    }
}

/// What the settings built, as Redis' `SSL_CTX`: a server config for each
/// `tls-auth-clients` mode, which may change without a new context, as
/// Redis sets it on each connection.
pub struct Context {
    servers: [Arc<ServerConfig>; 3],
}

impl Context {
    /// The context `settings` make, as Redis' `tlsConfigure` builds it, or
    /// the line it logs for why it cannot.
    fn build(settings: &TlsSettings) -> Result<Self, String> {
        let Some(cert_file) = &settings.cert_file else {
            return Err("No tls-cert-file configured!".to_owned());
        };
        let Some(key_file) = &settings.key_file else {
            return Err("No tls-key-file configured!".to_owned());
        };
        if settings.auth_clients != AuthClients::No
            && settings.ca_cert_file.is_none()
            && settings.ca_cert_dir.is_none()
        {
            return Err(
                "Either tls-ca-cert-file or tls-ca-cert-dir must be specified when \
                tls-cluster, tls-replication or tls-auth-clients are enabled!"
                    .to_owned(),
            );
        }
        let versions = protocols(settings.protocols.as_deref())?;
        let chain = CertificateDer::pem_file_iter(cert_file)
            .and_then(Iterator::collect::<Result<Vec<_>, _>>)
            .map_err(|e| format!("Failed to load certificate: {cert_file}: {e}"))?;
        if chain.is_empty() {
            return Err(format!(
                "Failed to load certificate: {cert_file}: no certificate found"
            ));
        }
        let key = PrivateKeyDer::from_pem_file(key_file)
            .map_err(|e| format!("Failed to load private key: {key_file}: {e}"))?;
        let roots = Arc::new(ca_roots(settings)?);
        let provider = Arc::new(provider(settings.ciphersuites.as_deref())?);
        // As OpenSSL does, TLS 1.3 is off once no suite of it is allowed.
        let versions: Vec<&'static SupportedProtocolVersion> = versions
            .into_iter()
            .filter(|&version| {
                provider
                    .cipher_suites
                    .iter()
                    .any(|suite| suite.version() == version)
            })
            .collect();
        if versions.is_empty() {
            return Err("No protocol in tls-protocols has a cipher suite allowed".to_owned());
        }
        let server = |auth: AuthClients| -> Result<Arc<ServerConfig>, String> {
            let verifier: Arc<dyn ClientCertVerifier> = if auth == AuthClients::No {
                WebPkiClientVerifier::no_client_auth()
            } else if roots.is_empty() {
                // As OpenSSL, whose CA directory may hold no certificate:
                // every client's is then refused.
                Arc::new(NoRoots {
                    mandatory: auth == AuthClients::Yes,
                    schemes: provider
                        .signature_verification_algorithms
                        .supported_schemes(),
                })
            } else {
                // No CA named in the request, as Redis sets no list.
                let builder = WebPkiClientVerifier::builder_with_provider(
                    Arc::clone(&roots),
                    Arc::clone(&provider),
                )
                .clear_root_hint_subjects();
                let builder = if auth == AuthClients::Optional {
                    builder.allow_unauthenticated()
                } else {
                    builder
                };
                builder
                    .build()
                    .map_err(|e| format!("Failed to configure CA certificate(s): {e}"))?
            };
            ServerConfig::builder_with_provider(Arc::clone(&provider))
                .with_protocol_versions(&versions)
                .map_err(|e| format!("Failed to configure TLS: {e}"))?
                .with_client_cert_verifier(verifier)
                .with_single_cert(chain.clone(), key.clone_key())
                .map(Arc::new)
                .map_err(|e| format!("Failed to load private key: {key_file}: {e}"))
        };
        Ok(Context {
            servers: [
                server(AuthClients::No)?,
                server(AuthClients::Yes)?,
                server(AuthClients::Optional)?,
            ],
        })
    }
}

/// The versions `tls-protocols` allows, as Redis' `parseProtocolsConfig`
/// reads it: words split at each space, in any case, none being TLS 1.2
/// and 1.3. TLS 1.0 and 1.1 are known but never allowed, as rustls has
/// neither.
fn protocols(protocols: Option<&str>) -> Result<Vec<&'static SupportedProtocolVersion>, String> {
    let Some(protocols) = protocols else {
        return Ok(vec![&TLS12, &TLS13]);
    };
    let mut versions = Vec::new();
    for word in protocols.split(' ') {
        match word.to_ascii_lowercase().as_str() {
            "tlsv1" | "tlsv1.1" => {}
            "tlsv1.2" => versions.push(&TLS12),
            "tlsv1.3" => versions.push(&TLS13),
            _ => {
                return Err(
                    "Invalid tls-protocols specified. Use a combination of 'TLSv1', \
                    'TLSv1.1', 'TLSv1.2' and 'TLSv1.3'."
                        .to_owned(),
                )
            }
        }
    }
    if versions.is_empty() {
        return Err(
            "No protocol in tls-protocols is supported: this server has TLSv1.2 and TLSv1.3 only"
                .to_owned(),
        );
    }
    Ok(versions)
}

/// The cipher suites `tls-ciphersuites` allows for TLS 1.3, with every
/// TLS 1.2 one, as OpenSSL's `SSL_CTX_set_ciphersuites` reads it: names
/// split at each colon, those it does not know skipped, and an error only
/// if it knows none. OpenSSL's CCM suites are known, but rustls has
/// neither, so they allow nothing.
fn provider(ciphersuites: Option<&str>) -> Result<CryptoProvider, String> {
    // Deprecated as *ring* has no post-quantum key exchange, but kept
    // over `aws-lc-rs`, which needs CMake to build and is partly under
    // the OpenSSL licence.
    #[allow(deprecated)]
    let mut provider = ring::default_provider();
    let Some(names) = ciphersuites else {
        return Ok(provider);
    };
    let mut known = false;
    let mut tls13: Vec<SupportedCipherSuite> = Vec::new();
    for name in names.split(':') {
        let suite = match name {
            "TLS_AES_128_GCM_SHA256" => ring::cipher_suite::TLS13_AES_128_GCM_SHA256,
            "TLS_AES_256_GCM_SHA384" => ring::cipher_suite::TLS13_AES_256_GCM_SHA384,
            "TLS_CHACHA20_POLY1305_SHA256" => ring::cipher_suite::TLS13_CHACHA20_POLY1305_SHA256,
            "TLS_AES_128_CCM_SHA256" | "TLS_AES_128_CCM_8_SHA256" => {
                known = true;
                continue;
            }
            _ => continue,
        };
        known = true;
        if !tls13.contains(&suite) {
            tls13.push(suite);
        }
    }
    if !known {
        return Err(format!("Failed to configure ciphersuites: {names}"));
    }
    provider
        .cipher_suites
        .retain(|suite| suite.version() != &TLS13);
    tls13.append(&mut provider.cipher_suites);
    provider.cipher_suites = tls13;
    Ok(provider)
}

/// The CA certificates in `tls-ca-cert-file` and `tls-ca-cert-dir`. As
/// OpenSSL reads the directory only when it checks a certificate, a
/// directory that cannot be read, or a file in it that holds none, adds
/// none and is no error.
fn ca_roots(settings: &TlsSettings) -> Result<RootCertStore, String> {
    let mut roots = RootCertStore::empty();
    if let Some(file) = &settings.ca_cert_file {
        let certs = CertificateDer::pem_file_iter(file)
            .and_then(Iterator::collect::<Result<Vec<_>, _>>)
            .map_err(|e| format!("Failed to configure CA certificate(s) file/directory: {e}"))?;
        // As OpenSSL fails on a file in which it finds no certificate.
        let (added, _) = roots.add_parsable_certificates(certs);
        if added == 0 {
            return Err(format!(
                "Failed to configure CA certificate(s) file/directory: no certificate in {file}"
            ));
        }
    }
    if let Some(dir) = &settings.ca_cert_dir {
        for entry in fs::read_dir(dir).into_iter().flatten().flatten() {
            let path = entry.path();
            // Only what OpenSSL would look up: a regular file, which also
            // keeps a pipe from blocking the open.
            if !is_hash_link(&entry.file_name()) || !path.is_file() {
                continue;
            }
            if let Ok(certs) = CertificateDer::pem_file_iter(path) {
                roots.add_parsable_certificates(certs.flatten());
            }
        }
    }
    Ok(roots)
}

/// Whether `name` is one OpenSSL looks up in a CA directory: a subject
/// hash in lowercase hex and a number, as `c_rehash` and `openssl rehash`
/// name the links, such as `9d66eef0.0`. OpenSSL finds a certificate
/// only under its own subject's hash; this server does not check the
/// hash, but still leaves out every file not named so, such as a retired
/// CA whose link was removed.
fn is_hash_link(name: &std::ffi::OsStr) -> bool {
    let Some((hash, n)) = name.to_str().and_then(|name| name.split_once('.')) else {
        return false;
    };
    hash.len() == 8
        && hash.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        && !n.is_empty()
        && n.bytes().all(|b| b.is_ascii_digit())
}

/// Refuses every client certificate, for a context with no CA certificate
/// to check one against.
#[derive(Debug)]
struct NoRoots {
    mandatory: bool,
    schemes: Vec<SignatureScheme>,
}

impl ClientCertVerifier for NoRoots {
    fn client_auth_mandatory(&self) -> bool {
        self.mandatory
    }

    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        &[]
    }

    fn verify_client_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _now: UnixTime,
    ) -> Result<ClientCertVerified, rustls::Error> {
        Err(rustls::Error::InvalidCertificate(
            CertificateError::UnknownIssuer,
        ))
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Err(rustls::Error::InvalidCertificate(
            CertificateError::UnknownIssuer,
        ))
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Err(rustls::Error::InvalidCertificate(
            CertificateError::UnknownIssuer,
        ))
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.schemes.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn protocols_are_read_as_redis_reads_them() {
        assert_eq!(protocols(None).unwrap().len(), 2);
        assert_eq!(protocols(Some("TLSv1.2")).unwrap(), vec![&TLS12]);
        assert_eq!(protocols(Some("tlsv1.3 TLSV1.2")).unwrap().len(), 2);
        // Known, but not allowed by rustls, as long as another is.
        assert_eq!(
            protocols(Some("TLSv1 TLSv1.1 TLSv1.3")).unwrap(),
            vec![&TLS13]
        );
        assert!(protocols(Some("TLSv1.1")).is_err());
        // Every space splits, as Redis' `sdssplitlen` splits.
        for invalid in ["bogus", "TLSv1.2  TLSv1.3", "TLSv1.3 ", ""] {
            let error = protocols(Some(invalid)).unwrap_err();
            assert!(error.starts_with("Invalid tls-protocols"), "{invalid:?}");
        }
    }

    /// A port whose listener is gone, as after a rollback that could not
    /// bind it again, binds again when set, though its value is the same.
    #[tokio::test]
    async fn a_port_whose_listener_is_gone_binds_again_when_set() {
        let dir = tempfile::tempdir().unwrap();
        let key = rcgen::KeyPair::generate().unwrap();
        let cert = rcgen::CertificateParams::new(vec!["localhost".to_owned()])
            .unwrap()
            .self_signed(&key)
            .unwrap();
        let (cert_file, key_file) = (dir.path().join("cert.pem"), dir.path().join("key.pem"));
        fs::write(&cert_file, cert.pem()).unwrap();
        fs::write(&key_file, key.serialize_pem()).unwrap();
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let tls = Tls::default();
        *tls.settings_mut() = TlsSettings {
            port,
            cert_file: Some(cert_file.to_string_lossy().into_owned()),
            key_file: Some(key_file.to_string_lossy().into_owned()),
            auth_clients: AuthClients::No,
            ..TlsSettings::default()
        };
        tls.start().unwrap();
        tls.close();
        tls.store(TlsField::Port, &TlsValue::Port(port));
        assert!(tls.apply_port().is_ok());
        assert!(tls.listener.borrow().is_some());
    }

    #[test]
    fn only_hash_links_are_read_from_a_ca_directory() {
        for (name, read) in [
            ("9d66eef0.0", true),
            ("9d66eef0.12", true),
            ("9D66EEF0.0", false),
            ("ca.pem", false),
            ("9d66eef0", false),
            ("9d66eef0.", false),
            ("9d66eef.0", false),
            ("9d66eefg.0", false),
            ("9d66eef0.r0", false),
            ("9d66eef0.0.pem", false),
        ] {
            assert_eq!(is_hash_link(std::ffi::OsStr::new(name)), read, "{name}");
        }
    }

    #[test]
    fn ciphersuites_are_read_as_openssl_reads_them() {
        let tls13 = |names| {
            provider(Some(names))
                .unwrap()
                .cipher_suites
                .iter()
                .filter(|suite| suite.version() == &TLS13)
                .map(|suite| format!("{:?}", suite.suite()))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            tls13("TLS_CHACHA20_POLY1305_SHA256:bogus:TLS_AES_128_GCM_SHA256"),
            ["TLS13_CHACHA20_POLY1305_SHA256", "TLS13_AES_128_GCM_SHA256"]
        );
        assert_eq!(tls13("TLS_AES_128_CCM_SHA256"), Vec::<String>::new());
        // TLS 1.2's stay.
        let all = provider(Some("TLS_AES_128_GCM_SHA256")).unwrap();
        assert!(all.cipher_suites.iter().any(|s| s.version() == &TLS12));
        assert!(provider(Some("bogus")).is_err());
        assert!(provider(Some("")).is_err());
    }
}
