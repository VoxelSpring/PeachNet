//! Reliable messages on a dedicated Quinn connection.
//!
//! Each event uses one unidirectional stream. Each chunk uses the opening
//! half of one bidirectional stream, reserving the reverse half for future
//! use. Both carry a big-endian u32 length, the exact payload and FIN.
//! A cancelled write may finish with a partial frame, so readers check all
//! three parts. Different streams have no shared delivery order.

mod impaired;
pub use impaired::ImpairedLink;

use std::{
    io,
    net::{Ipv4Addr, SocketAddr},
    sync::Arc,
    time::Duration,
};

use crate::bandwidth::ChunkScheduler;
use quinn::rustls::{RootCertStore, pki_types::PrivatePkcs8KeyDer};
use quinn::{ClientConfig, Connection, Endpoint, RecvStream, SendStream, ServerConfig};
use tokio::time::{Instant, sleep_until, timeout};

pub const MAX_EVENT_BYTES: usize = 1024;
pub const MAX_CHUNK_BYTES: usize = 4 * 1024 * 1024;

/// Trust only the supplied DER-encoded root or self-signed certificate.
/// Quinn still verifies the hostname passed to Endpoint::connect.
pub fn client_config(trusted_der: &[u8]) -> io::Result<ClientConfig> {
    let mut roots = RootCertStore::empty();
    roots
        .add(trusted_der.to_vec().into())
        .map_err(io::Error::other)?;
    ClientConfig::with_root_certificates(Arc::new(roots)).map_err(io::Error::other)
}

/// Keep this value alive for the duration of a loopback exercise.
pub struct LocalPair {
    pub client: Connection,
    pub server: Connection,
    _room: LocalRoom,
}

/// Multiple real loopback connections on a shared server endpoint. Keep this
/// alive while exercising the sessions. Only for controlled local tests.
pub struct LocalRoom {
    listener: Endpoint,
    dialer: Endpoint,
    client_tls: ClientConfig,
}

impl LocalRoom {
    /// Generate one fresh TLS identity. Requires a Tokio networking runtime.
    pub fn new() -> io::Result<Self> {
        let identity = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()])
            .map_err(io::Error::other)?;
        let cert = identity.cert.der().clone();
        let key = PrivatePkcs8KeyDer::from(identity.signing_key.serialize_der());
        let client_tls = client_config(cert.as_ref())?;
        let server_tls =
            ServerConfig::with_single_cert(vec![cert], key.into()).map_err(io::Error::other)?;

        let bind = (Ipv4Addr::LOCALHOST, 0).into();
        let listener = Endpoint::server(server_tls, bind)?;
        let dialer = Endpoint::client(bind)?;
        Ok(Self {
            listener,
            dialer,
            client_tls,
        })
    }

    /// Pair one client with its accepted connection. Dial serially to avoid
    /// mixing up the order of independent handshakes.
    pub async fn connect(&mut self) -> io::Result<(Connection, Connection)> {
        self.connect_to(self.listener.local_addr()?).await
    }

    async fn connect_to(&mut self, address: SocketAddr) -> io::Result<(Connection, Connection)> {
        let connecting = self
            .dialer
            .connect_with(self.client_tls.clone(), address, "localhost")
            .map_err(io::Error::other)?;
        let accept = async {
            let incoming = self.listener.accept().await.ok_or_else(|| {
                io::Error::new(io::ErrorKind::NotConnected, "loopback endpoint closed")
            })?;
            incoming.await.map_err(io::Error::other)
        };
        let dial = async { connecting.await.map_err(io::Error::other) };
        timeout(Duration::from_secs(10), async {
            tokio::try_join!(dial, accept)
        })
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "QUIC loopback handshake"))?
    }
}

/// Connect two real IPv4 loopback endpoints using a fresh, in-memory TLS identity.
/// Requires a Tokio runtime with networking and time enabled.
pub async fn localhost_pair() -> io::Result<LocalPair> {
    let mut room = LocalRoom::new()?;
    let (client, server) = room.connect().await?;
    Ok(LocalPair {
        client,
        server,
        _room: room,
    })
}

fn validate(len: usize, max: usize, kind: io::ErrorKind) -> io::Result<()> {
    if !(1..=max).contains(&len) {
        return Err(io::Error::new(kind, "invalid PeachNet frame length"));
    }
    Ok(())
}

async fn send_header(stream: &mut SendStream, len: usize, priority: i32) -> io::Result<()> {
    stream.set_priority(priority).map_err(io::Error::other)?;
    stream
        .write_all(&(len as u32).to_be_bytes())
        .await
        .map_err(io::Error::other)
}

async fn read_frame(mut stream: RecvStream, max: usize) -> io::Result<Vec<u8>> {
    let mut header = [0; 4];
    stream
        .read_exact(&mut header)
        .await
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;
    let len = u32::from_be_bytes(header) as usize;
    validate(len, max, io::ErrorKind::InvalidData)?;
    // Keep the entire frame on the ordered read path. Switching to unordered
    // read_to_end after a header can reject a valid retransmitted body as TooLong.
    let mut body = Vec::with_capacity(len.min(16 * 1024));
    while body.len() < len {
        let chunk = stream
            .read_chunk(len - body.len(), true)
            .await
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?
            .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "short frame"))?;
        body.extend_from_slice(&chunk.bytes);
    }
    if stream
        .read_chunk(1, true)
        .await
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?
        .is_some()
    {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "trailing bytes"));
    }
    Ok(body)
}

/// Queue one 1–1024 byte event. Success means local FIN, not peer processing.
/// Concurrent sends may complete in any order. Use event IDs before retrying
/// a cancelled send, since it might already have reached the peer.
pub async fn send_event(conn: &Connection, data: &[u8]) -> io::Result<()> {
    validate(data.len(), MAX_EVENT_BYTES, io::ErrorKind::InvalidInput)?;
    let mut stream = conn.open_uni().await.map_err(io::Error::other)?;
    send_header(&mut stream, data.len(), 1).await?;
    stream.write_all(data).await.map_err(io::Error::other)?;
    stream.finish().map_err(io::Error::other)
}

/// Receive one event. Concurrent calls consume different streams and may
/// complete out of order. Cancelling after acceptance discards that event.
pub async fn recv_event(conn: &Connection) -> io::Result<Vec<u8>> {
    let stream = conn.accept_uni().await.map_err(io::Error::other)?;
    read_event(stream).await
}

pub(crate) async fn read_event(stream: RecvStream) -> io::Result<Vec<u8>> {
    read_frame(stream, MAX_EVENT_BYTES).await
}

/// Queue a 1 byte–4 MiB chunk at a lower stream priority than events.
/// The nonzero payload budget applies to this transfer. Divide a shared
/// budget among concurrent calls and tag chunks with IDs for reassembly.
/// Cancellation can leave a truncated stream. FIN is not an application ACK.
pub async fn send_chunk(conn: &Connection, data: &[u8], bytes_per_second: u32) -> io::Result<()> {
    send_chunk_with_budget(conn, data, bytes_per_second, None).await
}

pub(crate) async fn send_chunk_with_budget(
    conn: &Connection,
    data: &[u8],
    bytes_per_second: u32,
    budget: Option<&ChunkScheduler>,
) -> io::Result<()> {
    validate(data.len(), MAX_CHUNK_BYTES, io::ErrorKind::InvalidInput)?;
    if bytes_per_second == 0 {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "zero rate"));
    }
    let _permit = match budget {
        Some(shared) => Some(shared.acquire().await?),
        None => None,
    };
    let (mut stream, _reply) = conn.open_bi().await.map_err(io::Error::other)?;
    send_header(&mut stream, data.len(), -1).await?;
    // Shared pacing uses ~31 ms quanta to tolerate coarse timer resolution;
    // standalone pacing retains its 10 ms cumulative deadlines.
    let block = match budget {
        Some(shared) => (bytes_per_second as usize / 32)
            .clamp(1, 16 * 1024)
            .min(shared.quantum()),
        None => (bytes_per_second as usize / 100).clamp(1, 16 * 1024),
    };
    let start = Instant::now();
    let mut scheduled = 0_u64;
    for part in data.chunks(block) {
        scheduled += part.len() as u64;
        let nanos = (scheduled * 1_000_000_000).div_ceil(u64::from(bytes_per_second));
        sleep_until(start + Duration::from_nanos(nanos)).await;
        if let Some(shared) = budget {
            shared.pace(part.len()).await;
        }
        stream.write_all(part).await.map_err(io::Error::other)?;
    }
    stream.finish().map_err(io::Error::other)
}

/// Receive one chunk independently of event streams. Calls may complete out
/// of order. Cancelling an accepted transfer discards its partial contents.
pub async fn recv_chunk(conn: &Connection) -> io::Result<Vec<u8>> {
    let (reply, stream) = conn.accept_bi().await.map_err(io::Error::other)?;
    // The sender can have already closed its unused receive half. Failure
    // to finish this empty reply must not invalidate an incoming chunk.
    drop(reply);
    read_frame(stream, MAX_CHUNK_BYTES).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn paced_chunk_and_bidirectional_events() -> io::Result<()> {
        let pair = localhost_pair().await?;
        let (a, b) = (&pair.client, &pair.server);
        let payload = vec![7; 32 * 1024];
        let event = [1; MAX_EVENT_BYTES];
        let start = Instant::now();
        let exchange = async {
            let (_, received, _, sent, _, back) = tokio::try_join!(
                send_chunk(a, &payload, 256 * 1024),
                recv_chunk(b),
                send_event(a, &event),
                recv_event(b),
                send_event(b, b"ok"),
                recv_event(a),
            )?;
            assert_eq!(received, payload);
            assert_eq!(sent, event);
            assert_eq!(back, b"ok");
            Ok::<(), io::Error>(())
        };
        timeout(Duration::from_secs(5), exchange).await.unwrap()?;
        assert!(start.elapsed() >= Duration::from_millis(125));
        Ok(())
    }

    #[tokio::test]
    async fn event_arrives_while_chunk_is_stalled() -> io::Result<()> {
        let pair = localhost_pair().await?;
        let (a, b) = (&pair.client, &pair.server);
        let (mut stream, _reply) = a.open_bi().await.map_err(io::Error::other)?;
        send_header(&mut stream, 42, -1).await?;
        let stalled = recv_chunk(b);
        tokio::pin!(stalled);
        send_event(a, b"fire").await?;
        tokio::select! {
            event = recv_event(b) => assert_eq!(event?, b"fire"),
            _ = &mut stalled => panic!("incomplete chunk returned before FIN"),
            _ = tokio::time::sleep(Duration::from_secs(3)) => panic!("event blocked"),
        }
        drop(stream);
        let result = timeout(Duration::from_secs(3), stalled).await.unwrap();
        assert!(result.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn bounds_and_incomplete_frames() -> io::Result<()> {
        let pair = localhost_pair().await?;
        let (a, b) = (&pair.client, &pair.server);
        assert!(send_event(a, &[]).await.is_err());
        assert!(send_event(a, &[0; MAX_EVENT_BYTES + 1]).await.is_err());
        assert!(send_chunk(a, &[1], 0).await.is_err());
        assert!(
            send_chunk(a, &vec![0; MAX_CHUNK_BYTES + 1], 1)
                .await
                .is_err()
        );
        let mut extra = a.open_uni().await.map_err(io::Error::other)?;
        send_header(&mut extra, 1, 1).await?;
        extra.write_all(&[1, 2]).await.map_err(io::Error::other)?;
        extra.finish().map_err(io::Error::other)?;
        assert_eq!(
            recv_event(b).await.unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        for length in [0, 2, MAX_EVENT_BYTES + 1] {
            let mut stream = a.open_uni().await.map_err(io::Error::other)?;
            send_header(&mut stream, length, 1).await?;
            stream.write_all(&[1]).await.map_err(io::Error::other)?;
            stream.finish().map_err(io::Error::other)?;
            let result = timeout(Duration::from_secs(3), recv_event(b))
                .await
                .unwrap();
            assert!(result.is_err());
        }
        Ok(())
    }
}
