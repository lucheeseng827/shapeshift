//! One connection to one broker: a request out, its response back, in order, with the
//! versions both ends speak agreed when it opens.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::{Duration, Instant};

use crate::api::Api;
use crate::security::{Mechanism, Sasl, Scram, Stream, Tls};
use crate::wire::{Reader, Writer};
use crate::{Error, Result};

/// The most a response may be. A larger size is a broken stream, or not Kafka.
const MOST_RESPONSE: usize = 256 << 20;
/// How much of a response is read at a time.
const CHUNK: usize = 64 << 10;

pub(crate) struct Conn {
    stream: Stream,
    pub addr: String,
    correlation: i32,
    client_id: String,
    /// What the broker speaks: its lowest and highest version of each request it knows.
    versions: HashMap<i16, (i16, i16)>,
}

impl Conn {
    /// Connect to `addr` (`host:port`), if `allow` lets it, under TLS when `tls` is given;
    /// ask the broker which versions it speaks; and authenticate when `sasl` is given.
    pub fn open(
        addr: &str,
        client_id: &str,
        timeout: Duration,
        allow: Option<&crate::client::HostCheck>,
        tls: Option<&Tls>,
        sasl: Option<&Sasl>,
    ) -> Result<Conn> {
        let (host, port) = addr
            .rsplit_once(':')
            .map(|(h, p)| (h.trim_start_matches('[').trim_end_matches(']'), p))
            .unwrap_or((addr, ""));
        if let Some(check) = allow {
            if !port.parse::<u16>().is_ok_and(|p| (check.0)(host, p)) {
                return Err(Error::Config(format!(
                    "{addr} is not among the hosts this client may reach"
                )));
            }
        }
        let io = |e: std::io::Error| Error::Io(format!("{addr}: {e}"));
        let mut last = None;
        let mut stream = None;
        for sa in addr.to_socket_addrs().map_err(io)? {
            match TcpStream::connect_timeout(&sa, timeout) {
                Ok(s) => {
                    stream = Some(s);
                    break;
                }
                Err(e) => last = Some(e),
            }
        }
        let stream = match (stream, last) {
            (Some(s), _) => s,
            (None, Some(e)) => return Err(io(e)),
            (None, None) => return Err(Error::Io(format!("{addr}: the name has no address"))),
        };
        stream.set_nodelay(true).map_err(io)?;
        let stream = match tls {
            Some(t) => t.wrap(host, stream)?,
            None => Stream::Plain(crate::security::Socket::new(stream)),
        };
        let mut conn = Conn {
            stream,
            addr: addr.to_string(),
            correlation: 0,
            client_id: client_id.to_string(),
            versions: HashMap::new(),
        };
        let body = conn.call(Api::ApiVersions, 1, &[], timeout)?;
        let (code, versions) = crate::api::api_versions(&body)?;
        if code != 0 {
            return Err(Error::kafka(Api::ApiVersions, code, None));
        }
        conn.versions = versions
            .into_iter()
            .map(|(k, lo, hi)| (k, (lo, hi)))
            .collect();
        if let Some(sasl) = sasl {
            conn.authenticate(sasl, timeout)?;
        }
        Ok(conn)
    }

    /// SASL, before any other request: the mechanism agreed, then its exchange, each message
    /// one SaslAuthenticate request.
    fn authenticate(&mut self, sasl: &Sasl, timeout: Duration) -> Result<()> {
        let v = self.version(Api::SaslHandshake)?;
        let body = self.call(
            Api::SaslHandshake,
            v,
            &crate::api::sasl_handshake_request(sasl.mechanism.name()),
            timeout,
        )?;
        let (code, offered) = crate::api::sasl_handshake_response(&body)?;
        if code != 0 {
            return Err(Error::kafka(
                Api::SaslHandshake,
                code,
                Some(&format!(
                    "{} asked for; the broker offers {}",
                    sasl.mechanism.name(),
                    offered.join(", ")
                )),
            ));
        }
        match sasl.mechanism {
            Mechanism::Plain => {
                self.sasl_round(&sasl.plain(), timeout)?;
            }
            Mechanism::ScramSha256 | Mechanism::ScramSha512 => {
                let mut scram = Scram::new(sasl)?;
                let server_first = self.sasl_round(&scram.client_first(), timeout)?;
                let client_final = scram.client_final(&server_first)?;
                let server_final = self.sasl_round(&client_final, timeout)?;
                scram.verify(&server_final)?;
            }
        }
        Ok(())
    }

    /// One message of a SASL exchange, and the broker's reply. A refusal is the broker's own
    /// error (`SASL_AUTHENTICATION_FAILED`), which names no password.
    fn sasl_round(&mut self, auth: &[u8], timeout: Duration) -> Result<Vec<u8>> {
        let v = self.version(Api::SaslAuthenticate)?;
        let body = self.call(
            Api::SaslAuthenticate,
            v,
            &crate::api::sasl_authenticate_request(auth),
            timeout,
        )?;
        let (code, message, reply) = crate::api::sasl_authenticate_response(&body)?;
        if code != 0 {
            return Err(Error::kafka(
                Api::SaslAuthenticate,
                code,
                message.as_deref(),
            ));
        }
        Ok(reply)
    }

    /// The highest version of `api` both this client and the broker speak.
    pub fn version(&self, api: Api) -> Result<i16> {
        let (ours_lo, ours_hi) = api.ours();
        let Some(&(lo, hi)) = self.versions.get(&api.key()) else {
            return Err(Error::Unsupported(format!(
                "{} does not offer {}",
                self.addr,
                api.name()
            )));
        };
        let v = ours_hi.min(hi);
        if v < ours_lo.max(lo) {
            return Err(Error::Unsupported(format!(
                "{} speaks {} v{lo} to v{hi}; this client speaks v{ours_lo} to v{ours_hi}",
                self.addr,
                api.name()
            )));
        }
        Ok(v)
    }

    /// Send one request and read its response's body (after the correlation id), all of it
    /// within `timeout`: one deadline for the whole exchange, however the broker sends it. A
    /// call that fails leaves the stream at an unknown point, so its connection is dropped.
    pub fn call(
        &mut self,
        api: Api,
        version: i16,
        body: &[u8],
        timeout: Duration,
    ) -> Result<Vec<u8>> {
        let deadline = Instant::now() + timeout;
        self.correlation = self.correlation.wrapping_add(1);
        let mut frame = Writer::new();
        frame
            .i32(0)
            .i16(api.key())
            .i16(version)
            .i32(self.correlation)
            .nullable_string(Some(&self.client_id))
            .raw(body);
        let size = (frame.buf.len() - 4) as i32;
        frame.buf[..4].copy_from_slice(&size.to_be_bytes());
        self.send(api, &frame.buf, deadline)?;

        let mut size = [0u8; 4];
        self.receive(api, &mut size, deadline)?;
        let size = i32::from_be_bytes(size);
        if size < 4 || size as usize > MOST_RESPONSE {
            return Err(Error::Protocol(format!(
                "{} answered {} with a response of {size} bytes",
                self.addr,
                api.name()
            )));
        }
        // Grown as the bytes arrive: a size alone allocates little.
        let mut buf = Vec::with_capacity((size as usize).min(CHUNK));
        let mut chunk = vec![0u8; CHUNK.min(size as usize)];
        while buf.len() < size as usize {
            let want = (size as usize - buf.len()).min(CHUNK);
            let n = self.receive_some(api, &mut chunk[..want], deadline)?;
            buf.extend_from_slice(&chunk[..n]);
        }
        let correlation = Reader::new(&buf).i32()?;
        if correlation != self.correlation {
            return Err(Error::Protocol(format!(
                "{} answered request {} with the response to {correlation}",
                self.addr, self.correlation
            )));
        }
        buf.drain(..4);
        Ok(buf)
    }

    /// The time left before `deadline`, or the error that it has passed.
    fn left(&self, api: Api, deadline: Instant) -> Result<Duration> {
        let d = deadline.saturating_duration_since(Instant::now());
        if d.is_zero() {
            return Err(Error::Io(format!(
                "{} ({}): timed out",
                self.addr,
                api.name()
            )));
        }
        Ok(d)
    }

    fn io(&self, api: Api, e: std::io::Error) -> Error {
        // A socket timeout reads as WouldBlock on Unix and TimedOut on Windows: both are the
        // deadline passing.
        match e.kind() {
            std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut => {
                Error::Io(format!("{} ({}): timed out", self.addr, api.name()))
            }
            // What rustls refuses: the broker's certificate, or a broker that does not speak
            // TLS at all.
            std::io::ErrorKind::InvalidData if matches!(self.stream, Stream::Tls(_)) => {
                Error::Io(format!(
                    "{}: TLS: {e} (the certificate is checked against the public roots and \
                     `ca_file`)",
                    self.addr
                ))
            }
            _ => Error::Io(format!("{} ({}): {e}", self.addr, api.name())),
        }
    }

    fn send(&mut self, api: Api, mut bytes: &[u8], deadline: Instant) -> Result<()> {
        // Every read and write of the socket beneath, a TLS handshake's reads too, waits only
        // until the deadline.
        self.stream.set_deadline(deadline);
        while !bytes.is_empty() {
            self.left(api, deadline)?;
            match self.stream.write(bytes) {
                Ok(0) => return Err(Error::Io(format!("{}: the connection closed", self.addr))),
                Ok(n) => bytes = &bytes[n..],
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                Err(e) => return Err(self.io(api, e)),
            }
        }
        // TLS holds what it was given until it is flushed.
        loop {
            self.left(api, deadline)?;
            match self.stream.flush() {
                Ok(()) => return Ok(()),
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                Err(e) => return Err(self.io(api, e)),
            }
        }
    }

    fn receive(&mut self, api: Api, out: &mut [u8], deadline: Instant) -> Result<()> {
        let mut n = 0;
        while n < out.len() {
            n += self.receive_some(api, &mut out[n..], deadline)?;
        }
        Ok(())
    }

    /// Read what has arrived into `out`, at least one byte, before `deadline`.
    fn receive_some(&mut self, api: Api, out: &mut [u8], deadline: Instant) -> Result<usize> {
        self.stream.set_deadline(deadline);
        loop {
            self.left(api, deadline)?;
            match self.stream.read(out) {
                Ok(0) => {
                    return Err(Error::Io(format!(
                        "{} ({}): the connection closed mid-response",
                        self.addr,
                        api.name()
                    )))
                }
                Ok(n) => return Ok(n),
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                Err(e) => return Err(self.io(api, e)),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;

    #[test]
    fn a_broker_that_trickles_its_answer_is_held_to_one_deadline() {
        // A server that reads the request, says 100 bytes follow, and sends one every 30 ms:
        // each read would meet a per-read timeout, and the whole would take 3 s.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        std::thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            let mut request = [0u8; 256];
            let _ = s.read(&mut request);
            let _ = s.write_all(&100i32.to_be_bytes());
            for _ in 0..100 {
                if s.write_all(&[0]).is_err() {
                    return;
                }
                std::thread::sleep(Duration::from_millis(30));
            }
        });
        let started = Instant::now();
        let err = match Conn::open(&addr, "test", Duration::from_millis(300), None, None, None) {
            Err(e) => e.to_string(),
            Ok(_) => panic!("the handshake finished"),
        };
        let took = started.elapsed();
        assert!(err.contains("timed out"), "{err}");
        assert!(took < Duration::from_millis(1_500), "it took {took:?}");
    }
}
