//! What secures a connection to a broker: TLS, on rustls with the ring provider (as the other
//! sources here are), and SASL: `PLAIN`, or `SCRAM-SHA-256` / `SCRAM-SHA-512` (RFC 5802 and
//! 7677), whose password never crosses the wire.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Instant;

use base64::Engine as _;

use crate::{Error, Result};

const B64: base64::engine::GeneralPurpose = base64::engine::general_purpose::STANDARD;

/// TLS for every connection a client opens: the public roots, and a CA's certificates when
/// one is given (a private CA, or a test's).
#[derive(Clone)]
pub struct Tls {
    config: Arc<rustls::ClientConfig>,
}

impl std::fmt::Debug for Tls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Tls")
    }
}

impl Tls {
    /// Trust the public roots, and the certificates in `ca_pem` (PEM) when given.
    pub fn new(ca_pem: Option<&[u8]>) -> Result<Tls> {
        let mut roots = rustls::RootCertStore::empty();
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        if let Some(pem) = ca_pem {
            let bad = |e: &dyn std::fmt::Display| Error::Config(format!("the CA's PEM: {e}"));
            let mut added = 0;
            for cert in rustls_pemfile::certs(&mut std::io::BufReader::new(pem)) {
                // Not the parser's words, which can quote a line of the file.
                let cert =
                    cert.map_err(|_| Error::Config("the CA is not PEM certificates".to_string()))?;
                roots.add(cert).map_err(|e| bad(&e))?;
                added += 1;
            }
            if added == 0 {
                return Err(Error::Config("the CA's PEM holds no certificate".into()));
            }
        }
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let config = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| Error::Config(format!("TLS: {e}")))?
            .with_root_certificates(roots)
            .with_no_client_auth();
        Ok(Tls {
            config: Arc::new(config),
        })
    }

    /// Trust the public roots, and the CA certificates in the PEM file at `ca_file` when given.
    pub fn with_ca_file(ca_file: Option<&std::path::Path>) -> Result<Tls> {
        match ca_file {
            None => Tls::new(None),
            Some(path) => {
                let pem = std::fs::read(path)
                    .map_err(|e| Error::Config(format!("{}: {e}", path.display())))?;
                Tls::new(Some(&pem)).map_err(|e| Error::Config(format!("{}: {e}", path.display())))
            }
        }
    }

    /// `tcp`, to `host`, under TLS: the handshake happens with the first bytes sent, under
    /// that request's deadline, and the certificate must name `host`.
    pub(crate) fn wrap(&self, host: &str, tcp: TcpStream) -> Result<Stream> {
        let name = rustls::pki_types::ServerName::try_from(host.to_string())
            .map_err(|e| Error::Config(format!("{host}: not a name TLS can check: {e}")))?;
        let conn = rustls::ClientConnection::new(self.config.clone(), name)
            .map_err(|e| Error::Io(format!("{host}: TLS: {e}")))?;
        Ok(Stream::Tls(Box::new(rustls::StreamOwned::new(
            conn,
            Socket::new(tcp),
        ))))
    }
}

/// A socket each read and write of which waits only until its deadline. One read of a TLS
/// stream can be several of the socket's (a record that arrives in pieces, a handshake's
/// messages), so a timeout set once before it would let each piece wait the whole time left:
/// here every one of them is held to the same deadline.
pub(crate) struct Socket {
    tcp: TcpStream,
    deadline: Option<Instant>,
}

impl Socket {
    pub(crate) fn new(tcp: TcpStream) -> Socket {
        Socket {
            tcp,
            deadline: None,
        }
    }

    /// The time left for one operation, set as its timeout; past the deadline, the error a
    /// timeout is.
    fn arm(&self, read: bool) -> std::io::Result<()> {
        let Some(deadline) = self.deadline else {
            return Ok(());
        };
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "the deadline passed",
            ));
        }
        if read {
            self.tcp.set_read_timeout(Some(left))
        } else {
            self.tcp.set_write_timeout(Some(left))
        }
    }
}

impl Read for Socket {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.arm(true)?;
        self.tcp.read(buf)
    }
}

impl Write for Socket {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.arm(false)?;
        self.tcp.write(buf)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.tcp.flush()
    }
}

/// A connection's bytes: plain, or under TLS.
pub(crate) enum Stream {
    Plain(Socket),
    Tls(Box<rustls::StreamOwned<rustls::ClientConnection, Socket>>),
}

impl Stream {
    /// Hold every read and write of the socket beneath, from now on, to `deadline`.
    pub fn set_deadline(&mut self, deadline: Instant) {
        match self {
            Stream::Plain(s) => s.deadline = Some(deadline),
            Stream::Tls(t) => t.sock.deadline = Some(deadline),
        }
    }
}

impl Read for Stream {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            Stream::Plain(s) => s.read(buf),
            Stream::Tls(t) => t.read(buf),
        }
    }
}

impl Write for Stream {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            Stream::Plain(s) => s.write(buf),
            Stream::Tls(t) => t.write(buf),
        }
    }
    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            Stream::Plain(s) => s.flush(),
            Stream::Tls(t) => t.flush(),
        }
    }
}

/// A SASL mechanism.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mechanism {
    /// The password, sent as it is: only under TLS.
    Plain,
    ScramSha256,
    ScramSha512,
}

impl Mechanism {
    /// The name a broker knows it by.
    pub fn name(self) -> &'static str {
        match self {
            Mechanism::Plain => "PLAIN",
            Mechanism::ScramSha256 => "SCRAM-SHA-256",
            Mechanism::ScramSha512 => "SCRAM-SHA-512",
        }
    }

    /// `plain`, `scram-sha-256` or `scram-sha-512`, in any case.
    pub fn parse(s: &str) -> Option<Mechanism> {
        match s.to_ascii_uppercase().as_str() {
            "PLAIN" => Some(Mechanism::Plain),
            "SCRAM-SHA-256" => Some(Mechanism::ScramSha256),
            "SCRAM-SHA-512" => Some(Mechanism::ScramSha512),
            _ => None,
        }
    }
}

/// Who a client authenticates as, and how.
#[derive(Clone)]
pub struct Sasl {
    pub mechanism: Mechanism,
    pub username: String,
    pub password: String,
}

impl std::fmt::Debug for Sasl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Sasl")
            .field("mechanism", &self.mechanism)
            .field("username", &self.username)
            .field("password", &"…")
            .finish()
    }
}

impl Sasl {
    /// Credentials from the environment: the user named, or read from `username_env`, and the
    /// password read from `password_env`. An error names the variable, never its value.
    pub fn from_env(
        mechanism: Mechanism,
        username: Option<&str>,
        username_env: Option<&str>,
        password_env: &str,
    ) -> Result<Sasl> {
        let var = |name: &str| {
            std::env::var(name)
                .ok()
                .filter(|v| !v.is_empty())
                .ok_or_else(|| Error::Config(format!("`{name}` is not set, or is empty")))
        };
        let username = match (username, username_env) {
            (Some(u), None) => u.to_string(),
            (None, Some(env)) => var(env)?,
            _ => {
                return Err(Error::Config(
                    "SASL needs a username, or the variable that holds one: one of the two".into(),
                ))
            }
        };
        Ok(Sasl {
            mechanism,
            username,
            password: var(password_env)?,
        })
    }

    /// `PLAIN`'s one message: authorization identity (none), user, password.
    pub(crate) fn plain(&self) -> Vec<u8> {
        format!("\0{}\0{}", self.username, self.password).into_bytes()
    }
}

/// SCRAM's hash.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Hash {
    Sha256,
    Sha512,
}

impl Hash {
    fn hmac(self) -> ring::hmac::Algorithm {
        match self {
            Hash::Sha256 => ring::hmac::HMAC_SHA256,
            Hash::Sha512 => ring::hmac::HMAC_SHA512,
        }
    }
    fn pbkdf2(self) -> ring::pbkdf2::Algorithm {
        match self {
            Hash::Sha256 => ring::pbkdf2::PBKDF2_HMAC_SHA256,
            Hash::Sha512 => ring::pbkdf2::PBKDF2_HMAC_SHA512,
        }
    }
    fn digest(self) -> &'static ring::digest::Algorithm {
        match self {
            Hash::Sha256 => &ring::digest::SHA256,
            Hash::Sha512 => &ring::digest::SHA512,
        }
    }
    fn len(self) -> usize {
        self.digest().output_len()
    }
}

/// The fewest iterations a server may ask for: what Kafka itself allows. Fewer would make a
/// stolen exchange cheap to guess the password from, and no broker asks for them.
const LEAST_ITERATIONS: u32 = 4096;

/// The most: Kafka's own limit for its SCRAM mechanisms. The derivation runs before the
/// server proves anything, and no timeout interrupts it, so a server asking for billions could
/// hold the client's CPU as long as it liked.
const MOST_ITERATIONS: u32 = 16_384;

/// One SCRAM exchange, from the client's side: its first message, its last once the
/// server's first is in, and the check of the server's last, which proves the server knew
/// the password too.
pub(crate) struct Scram {
    hash: Hash,
    password: String,
    nonce: String,
    first_bare: String,
    server_signature: Option<Vec<u8>>,
}

fn sasl_error(why: impl std::fmt::Display) -> Error {
    Error::Kafka {
        api: "SaslAuthenticate",
        code: 58,
        about: format!("SCRAM: {why}"),
    }
}

impl Scram {
    /// An exchange for `sasl` (a SCRAM mechanism), with a fresh random nonce.
    pub fn new(sasl: &Sasl) -> Result<Scram> {
        let mut raw = [0u8; 24];
        ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut raw)
            .map_err(|_| Error::Io("no randomness for a SCRAM nonce".into()))?;
        Scram::with_nonce(sasl, B64.encode(raw))
    }

    fn with_nonce(sasl: &Sasl, nonce: String) -> Result<Scram> {
        let hash = match sasl.mechanism {
            Mechanism::ScramSha256 => Hash::Sha256,
            Mechanism::ScramSha512 => Hash::Sha512,
            Mechanism::Plain => return Err(Error::Config("PLAIN is not SCRAM".into())),
        };
        // A name's `=` and `,` are escaped, as SCRAM's syntax needs.
        let username = sasl.username.replace('=', "=3D").replace(',', "=2C");
        Ok(Scram {
            hash,
            first_bare: format!("n={username},r={nonce}"),
            password: sasl.password.clone(),
            nonce,
            server_signature: None,
        })
    }

    /// The client's first message: no channel binding, the name and the nonce.
    pub fn client_first(&self) -> Vec<u8> {
        format!("n,,{}", self.first_bare).into_bytes()
    }

    /// The client's last message, from the server's first: the proof that this side knows
    /// the password, keyed to this exchange.
    pub fn client_final(&mut self, server_first: &[u8]) -> Result<Vec<u8>> {
        let text = std::str::from_utf8(server_first).map_err(|_| sasl_error("not text"))?;
        let (mut nonce, mut salt, mut iterations) = (None, None, None);
        for attr in text.split(',') {
            match attr.split_once('=') {
                Some(("r", v)) => nonce = Some(v),
                Some(("s", v)) => salt = Some(v),
                Some(("i", v)) => iterations = v.parse::<u32>().ok(),
                Some(("m", _)) => return Err(sasl_error("the server asks for an extension")),
                _ => {}
            }
        }
        let (Some(nonce), Some(salt), Some(iterations)) = (nonce, salt, iterations) else {
            return Err(sasl_error(format!(
                "the server's first message is not one: {text}"
            )));
        };
        // The server's nonce extends this side's: otherwise the exchange is another's.
        if !nonce.starts_with(&self.nonce) || nonce.len() == self.nonce.len() {
            return Err(sasl_error(
                "the server's nonce does not extend this client's",
            ));
        }
        if iterations < LEAST_ITERATIONS {
            return Err(sasl_error(format!(
                "the server asks for {iterations} iterations, fewer than {LEAST_ITERATIONS}"
            )));
        }
        if iterations > MOST_ITERATIONS {
            return Err(sasl_error(format!(
                "the server asks for {iterations} iterations, more than {MOST_ITERATIONS} \
                 (Kafka's own limit)"
            )));
        }
        let salt = B64
            .decode(salt)
            .map_err(|_| sasl_error("the salt is not base64"))?;
        let h = self.hash;
        let mut salted = vec![0u8; h.len()];
        ring::pbkdf2::derive(
            h.pbkdf2(),
            NonZeroU32::new(iterations).expect("at least LEAST_ITERATIONS"),
            &salt,
            self.password.as_bytes(),
            &mut salted,
        );
        let hmac = |key: &[u8], data: &[u8]| {
            ring::hmac::sign(&ring::hmac::Key::new(h.hmac(), key), data)
                .as_ref()
                .to_vec()
        };
        let client_key = hmac(&salted, b"Client Key");
        let stored_key = ring::digest::digest(h.digest(), &client_key);
        // `biws` is base64 of `n,,`: no channel binding, as the first message said.
        let without_proof = format!("c=biws,r={nonce}");
        let auth_message = format!("{},{text},{without_proof}", self.first_bare);
        let signature = hmac(stored_key.as_ref(), auth_message.as_bytes());
        let proof: Vec<u8> = client_key
            .iter()
            .zip(&signature)
            .map(|(k, s)| k ^ s)
            .collect();
        let server_key = hmac(&salted, b"Server Key");
        self.server_signature = Some(hmac(&server_key, auth_message.as_bytes()));
        Ok(format!("{without_proof},p={}", B64.encode(proof)).into_bytes())
    }

    /// The server's last message must carry the signature only a server that knows the
    /// password can make.
    pub fn verify(&self, server_final: &[u8]) -> Result<()> {
        let text = std::str::from_utf8(server_final).map_err(|_| sasl_error("not text"))?;
        if let Some(e) = text.strip_prefix("e=") {
            return Err(sasl_error(format!("the server refused: {e}")));
        }
        let got = text
            .split(',')
            .find_map(|a| a.strip_prefix("v="))
            .and_then(|v| B64.decode(v).ok())
            .ok_or_else(|| sasl_error("the server's last message has no signature"))?;
        let want = self
            .server_signature
            .as_deref()
            .ok_or_else(|| sasl_error("the server's last message came before its first"))?;
        let same =
            got.len() == want.len() && got.iter().zip(want).fold(0u8, |d, (a, b)| d | (a ^ b)) == 0;
        if same {
            Ok(())
        } else {
            Err(sasl_error(
                "the server's signature is wrong: it does not know the password",
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_ca_whose_pem_does_not_parse_is_refused_without_quoting_it() {
        // The parser's own words can quote a line of the file; the refusal must not.
        let e = Tls::new(Some(
            b"-----BEGIN SECRET-abc123\n-----END SECRET-abc123-----\n",
        ))
        .err()
        .unwrap()
        .to_string();
        assert!(
            e.contains("not PEM certificates") && !e.contains("abc123"),
            "{e}"
        );
    }

    #[test]
    fn many_reads_of_one_operation_share_its_deadline() {
        // What a TLS read can be: several of the socket's, here one byte each 30 ms. A timeout
        // set once would let each wait 300 ms and the whole take 3 s.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            for _ in 0..100 {
                if s.write_all(&[0]).is_err() {
                    return;
                }
                std::thread::sleep(std::time::Duration::from_millis(30));
            }
        });
        let mut socket = Socket::new(TcpStream::connect(addr).unwrap());
        socket.deadline = Some(Instant::now() + std::time::Duration::from_millis(300));
        let started = Instant::now();
        let mut buf = [0u8; 100];
        let err = socket.read_exact(&mut buf).unwrap_err();
        let took = started.elapsed();
        assert!(
            matches!(
                err.kind(),
                std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock
            ),
            "{err}"
        );
        assert!(
            took < std::time::Duration::from_millis(1_000),
            "it took {took:?}"
        );
    }

    fn sasl(mechanism: Mechanism, username: &str, password: &str) -> Sasl {
        Sasl {
            mechanism,
            username: username.into(),
            password: password.into(),
        }
    }

    #[test]
    fn scram_sha_256_makes_rfc_7677s_exchange() {
        // RFC 7677 §3, word for word.
        let s = sasl(Mechanism::ScramSha256, "user", "pencil");
        let mut scram = Scram::with_nonce(&s, "rOprNGfwEbeRWgbNEkqO".into()).unwrap();
        assert_eq!(scram.client_first(), b"n,,n=user,r=rOprNGfwEbeRWgbNEkqO");
        let server_first = b"r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,\
              s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096";
        let client_final = scram.client_final(server_first).unwrap();
        assert_eq!(
            String::from_utf8(client_final).unwrap(),
            "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,\
             p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="
        );
        scram
            .verify(b"v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=")
            .unwrap();
        // A server that does not know the password cannot sign.
        let wrong = scram.verify(b"v=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=");
        assert!(matches!(wrong, Err(Error::Kafka { code: 58, .. })));
        assert!(scram.verify(b"e=invalid-proof").is_err());
    }

    #[test]
    fn a_server_first_message_that_is_not_this_exchanges_is_refused() {
        let s = sasl(Mechanism::ScramSha512, "user", "pencil");
        let first = |server: &str| {
            Scram::with_nonce(&s, "abc".into())
                .unwrap()
                .client_final(server.as_bytes())
        };
        assert!(first("r=abcdef,s=c2FsdA==,i=4096").is_ok());
        // Another exchange's nonce, or this one's with nothing of the server's.
        assert!(first("r=xyzdef,s=c2FsdA==,i=4096").is_err());
        assert!(first("r=abc,s=c2FsdA==,i=4096").is_err());
        // Too few iterations or too many, a mandatory extension, a part missing.
        assert!(first("r=abcdef,s=c2FsdA==,i=1024").is_err());
        assert!(first("r=abcdef,s=c2FsdA==,i=16384").is_ok());
        assert!(first("r=abcdef,s=c2FsdA==,i=16385").is_err());
        assert!(first("r=abcdef,s=c2FsdA==,i=4294967295").is_err());
        assert!(first("m=ext,r=abcdef,s=c2FsdA==,i=4096").is_err());
        assert!(first("r=abcdef,i=4096").is_err());
    }

    #[test]
    fn names_are_escaped_and_the_password_never_shows() {
        let s = sasl(Mechanism::ScramSha256, "a=b,c", "hunter2");
        let scram = Scram::with_nonce(&s, "n".into()).unwrap();
        assert_eq!(scram.client_first(), b"n,,n=a=3Db=2Cc,r=n");
        assert!(!format!("{s:?}").contains("hunter2"));
        assert_eq!(
            sasl(Mechanism::Plain, "alice", "pw").plain(),
            b"\0alice\0pw"
        );
        assert_eq!(
            Mechanism::parse("scram-sha-512"),
            Some(Mechanism::ScramSha512)
        );
        assert_eq!(Mechanism::parse("GSSAPI"), None);
        // Two exchanges never share a nonce.
        let (a, b) = (Scram::new(&s).unwrap(), Scram::new(&s).unwrap());
        assert_ne!(a.client_first(), b.client_first());
    }
}
