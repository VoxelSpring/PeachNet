use std::{
    io,
    sync::{Arc, OnceLock},
    time::Duration,
};

use quinn::Connection;
use tokio::sync::{Mutex, mpsc, watch};
use tokio::task::JoinSet;
use tokio::time::timeout;

use crate::quic;
use crate::{ChunkBudget, ChunkStats, bandwidth::ChunkScheduler};

pub const MAX_SNAPSHOT_BYTES: usize = 1024;
const STATE: u8 = 1;
const EVENT_QUEUE: usize = 128;

/// Local receive limits. These do not change the wire protocol.
#[derive(Clone, Copy, Debug)]
pub struct SessionConfig {
    /// Concurrent QUIC event readers, from 1 through 128.
    pub event_readers: usize,
    /// Deadline for a complete accepted event, including its FIN.
    /// Applies to QUIC event streams, not the ordered KCP lane.
    pub event_read_timeout: Duration,
    /// Aggregate bulk payload pacing and transfer concurrency. None preserves
    /// per-call pacing only. Does not limit event or snapshot traffic.
    pub chunk_budget: Option<ChunkBudget>,
}

impl Default for SessionConfig {
    fn default() -> Self {
        Self {
            event_readers: 16,
            event_read_timeout: Duration::from_secs(5),
            chunk_budget: None,
        }
    }
}

#[cfg(feature = "kcp")]
const KCP: u8 = 2;

/// Only the reliable event lane changes between modes. A conversation ID is
/// an agreement between peers, not a credential. QUIC provides transport security.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Mode {
    #[default]
    Quic,
    #[cfg(feature = "kcp")]
    Kcp { conv: u32 },
}

impl Mode {
    fn hello(self) -> [u8; 8] {
        let (kind, conv) = match self {
            Self::Quic => (0, 0u32),
            #[cfg(feature = "kcp")]
            Self::Kcp { conv } => (1, conv),
        };
        let [a, b, c, d] = conv.to_be_bytes();
        [b'P', b'N', 1, kind, a, b, c, d]
    }
}

/// One independently decodable snapshot. Use strictly increasing ticks per session.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Snapshot {
    pub tick: u64,
    pub data: Vec<u8>,
}

type Snapshots = watch::Sender<Option<Snapshot>>;
type Events = mpsc::Sender<Vec<u8>>;

/// Owns a dedicated QUIC connection. Dropping the session closes the connection.
/// Wait for application acknowledgments before dropping it. Use Arc to share it.
pub struct Session {
    conn: Connection,
    snapshots: Mutex<watch::Receiver<Option<Snapshot>>>,
    events: Mutex<mpsc::Receiver<Vec<u8>>>,
    #[cfg(feature = "kcp")]
    outgoing: Option<Events>,
    drivers: JoinSet<()>,
    failure: Arc<OnceLock<io::Error>>,
    chunks: Option<ChunkScheduler>,
}

fn malformed() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid PeachNet packet")
}

fn disconnected() -> io::Error {
    io::ErrorKind::NotConnected.into()
}

impl Session {
    /// Run on both endpoints concurrently after authenticating the QUIC peer.
    /// The first unidirectional stream in each direction is reserved for a
    /// version, mode and conversation check. No other protocol may use conn.
    pub async fn open(conn: Connection, mode: Mode) -> io::Result<Self> {
        Self::open_with_config(conn, mode, SessionConfig::default()).await
    }

    /// Open with bounded parallel QUIC reads. Malformed or timed-out event
    /// streams fail the session; a reliable event is never silently skipped.
    pub async fn open_with_config(
        conn: Connection,
        mode: Mode,
        config: SessionConfig,
    ) -> io::Result<Self> {
        if !(1..=EVENT_QUEUE).contains(&config.event_readers) || config.event_read_timeout.is_zero()
        {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        if let Some(budget) = config.chunk_budget {
            budget.validate()?;
        }
        let hello = mode.hello();
        let exchange = async {
            if conn.max_datagram_size().unwrap_or_default() < 1101 {
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "need 1101-byte QUIC datagrams",
                ));
            }
            let (_, peer) =
                tokio::try_join!(quic::send_event(&conn, &hello), quic::recv_event(&conn))?;
            if peer != hello {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "PeachNet version or mode mismatch",
                ));
            }
            Ok(())
        };
        let result = timeout(Duration::from_secs(5), exchange)
            .await
            .unwrap_or_else(|_| Err(io::ErrorKind::TimedOut.into()));
        if let Err(err) = result {
            conn.close(1u32.into(), b"PeachNet handshake failed");
            return Err(err);
        }
        let (state_tx, state_rx) = watch::channel(None);
        let (event_tx, event_rx) = mpsc::channel(EVENT_QUEUE);
        let mut drivers = JoinSet::new();
        let peer = conn.clone();
        let failure = Arc::new(OnceLock::new());
        let reason = Arc::clone(&failure);
        #[cfg(feature = "kcp")]
        let mut outgoing = None;
        match mode {
            Mode::Quic => {
                drivers.spawn(async move {
                    if let Err(error) = drive_quic(&peer, state_tx, event_tx, config).await {
                        let _ = reason.set(error);
                        peer.close(2u32.into(), b"PeachNet stream or datagram error");
                    }
                });
            }
            #[cfg(feature = "kcp")]
            Mode::Kcp { conv } => {
                let lane = crate::kcp_lane::KcpLane::new(conv)?;
                let (tx, rx) = mpsc::channel(EVENT_QUEUE);
                outgoing = Some(tx);
                drivers.spawn(async move {
                    if let Err(error) = drive_kcp(&peer, state_tx, event_tx, rx, lane).await {
                        let _ = reason.set(error);
                        peer.close(3u32.into(), b"PeachNet KCP lane error");
                    }
                });
            }
        }
        Ok(Self {
            conn,
            snapshots: Mutex::new(state_rx),
            events: Mutex::new(event_rx),
            #[cfg(feature = "kcp")]
            outgoing,
            drivers,
            failure,
            chunks: config.chunk_budget.map(ChunkScheduler::new),
        })
    }

    /// Local cause of a stopped receive driver. Never forwarded to the peer.
    pub fn driver_error(&self) -> Option<&io::Error> {
        self.failure.get()
    }

    /// Best effort. A newer datagram can replace an older queued datagram.
    pub fn send_snapshot(&self, tick: u64, data: &[u8]) -> io::Result<()> {
        if !(1..=MAX_SNAPSHOT_BYTES).contains(&data.len()) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let mut packet = Vec::with_capacity(9 + data.len());
        packet.push(STATE);
        packet.extend_from_slice(&tick.to_be_bytes());
        packet.extend_from_slice(data);
        self.conn
            .send_datagram(packet.into())
            .map_err(io::Error::other)
    }

    /// Wait for the newest unseen state. Older and duplicate ticks are discarded.
    pub async fn recv_snapshot(&self) -> io::Result<Snapshot> {
        let mut rx = self.snapshots.lock().await;
        rx.changed().await.map_err(|_| disconnected())?;
        rx.borrow_and_update().clone().ok_or_else(disconnected)
    }

    /// Poll at a fixed simulation tick without waiting for the network.
    pub fn try_recv_snapshot(&mut self) -> io::Result<Option<Snapshot>> {
        let rx = self.snapshots.get_mut();
        match rx.has_changed() {
            Ok(true) => Ok(rx.borrow_and_update().clone()),
            Ok(false) => Ok(None),
            Err(_) => {
                let last = rx.borrow_and_update();
                if last.has_changed() {
                    Ok(last.clone())
                } else {
                    Err(disconnected())
                }
            }
        }
    }

    /// Queue an event. Use an explicit application acknowledgment for world edits.
    /// KCP applies bounded backpressure. Independent QUIC streams can reorder.
    pub async fn send_event(&self, data: &[u8]) -> io::Result<()> {
        #[cfg(feature = "kcp")]
        if let Some(tx) = &self.outgoing {
            if !(1..=quic::MAX_EVENT_BYTES).contains(&data.len()) {
                return Err(io::ErrorKind::InvalidInput.into());
            }
            return tx.send(data.to_vec()).await.map_err(|_| disconnected());
        }
        quic::send_event(&self.conn, data).await
    }

    /// Cancellation-safe. A single consumer should process the event sequence.
    pub async fn recv_event(&self) -> io::Result<Vec<u8>> {
        self.events
            .lock()
            .await
            .recv()
            .await
            .ok_or_else(disconnected)
    }

    /// Poll a reliable event without stalling other players on a quiet peer.
    pub fn try_recv_event(&mut self) -> io::Result<Option<Vec<u8>>> {
        match self.events.get_mut().try_recv() {
            Ok(packet) => Ok(Some(packet)),
            Err(mpsc::error::TryRecvError::Empty) => Ok(None),
            Err(mpsc::error::TryRecvError::Disconnected) => Err(disconnected()),
        }
    }

    /// Enforce per-call pacing and the optional shared session bulk budget.
    pub async fn send_chunk(&self, data: &[u8], bytes_per_second: u32) -> io::Result<()> {
        quic::send_chunk_with_budget(&self.conn, data, bytes_per_second, self.chunks.as_ref()).await
    }

    /// Bulk payload admission counters when a shared budget is configured.
    pub fn chunk_stats(&self) -> Option<ChunkStats> {
        self.chunks.as_ref().map(ChunkScheduler::stats)
    }

    /// Keep this future alive until completion. Cancelling it discards the chunk.
    pub async fn recv_chunk(&self) -> io::Result<Vec<u8>> {
        quic::recv_chunk(&self.conn).await
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.drivers.abort_all();
        self.conn.close(0u32.into(), b"session closed");
    }
}

fn receive_state(tx: &Snapshots, packet: &[u8]) -> io::Result<()> {
    if !(10..=MAX_SNAPSHOT_BYTES + 9).contains(&packet.len()) || packet[0] != STATE {
        return Err(malformed());
    }
    let tick = u64::from_be_bytes(packet[1..9].try_into().unwrap());
    tx.send_if_modified(|latest| {
        if latest.as_ref().is_some_and(|s| s.tick >= tick) {
            return false;
        }
        *latest = Some(Snapshot {
            tick,
            data: packet[9..].to_vec(),
        });
        true
    });
    Ok(())
}

async fn drive_quic(
    conn: &Connection,
    states: Snapshots,
    events: Events,
    config: SessionConfig,
) -> io::Result<()> {
    // Each accepted stream owns its partially read frame until completion.
    // Bound readers (including completed tasks) independently of the event queue.
    let reliable = async {
        let mut readers = JoinSet::new();
        loop {
            tokio::select! {
                stream = conn.accept_uni(), if readers.len() < config.event_readers => {
                    let stream = stream.map_err(io::Error::other)?;
                    readers.spawn(async move {
                        timeout(config.event_read_timeout, quic::read_event(stream))
                            .await
                            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "event read deadline"))?
                    });
                }
                result = readers.join_next(), if !readers.is_empty() => {
                    let event = result.expect("reader exists").map_err(io::Error::other)??;
                    events.send(event).await.map_err(|_| disconnected())?;
                }
            }
        }
    };
    let realtime = async {
        loop {
            let packet = conn.read_datagram().await.map_err(io::Error::other)?;
            receive_state(&states, &packet)?;
        }
    };
    tokio::select! {
        result = reliable => result,
        result = realtime => result,
    }
}

#[cfg(feature = "kcp")]
async fn drive_kcp(
    conn: &Connection,
    states: Snapshots,
    events: Events,
    mut outgoing: mpsc::Receiver<Vec<u8>>,
    mut lane: crate::kcp_lane::KcpLane,
) -> io::Result<()> {
    use tokio::time::{Instant, MissedTickBehavior, interval};
    let start = Instant::now();
    let mut timer = interval(Duration::from_millis(10));
    timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = timer.tick() => {
                lane.update(start.elapsed().as_millis() as u32)?;
            }
            event = outgoing.recv(), if lane.pending() < EVENT_QUEUE => {
                let event = event.ok_or_else(disconnected)?;
                lane.send(&event)?;
                lane.flush(start.elapsed().as_millis() as u32)?;
            }
            packet = conn.read_datagram() => {
                let packet = packet.map_err(io::Error::other)?;
                match packet.first() {
                    Some(&STATE) => receive_state(&states, &packet)?,
                    Some(&KCP) => lane.input(&packet[1..])?,
                    _ => return Err(malformed()),
                }
            }
        }
        while let Some(bytes) = lane.pop_segment() {
            let mut packet = Vec::with_capacity(1 + bytes.len());
            packet.push(KCP);
            packet.extend_from_slice(&bytes);
            conn.send_datagram(packet.into())
                .map_err(io::Error::other)?;
        }
        // If the game stops reading, leave data in the KCP receive window so the
        // peer has to slow down. Never block snapshot processing on that window.
        while events.capacity() != 0 {
            let Some(event) = lane.recv()? else { break };
            events.try_send(event).map_err(|_| disconnected())?;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_newer_well_formed_snapshots_are_published() {
        let (tx, mut rx) = watch::channel(None);
        let mut packet = [0u8; 10];
        packet[0] = STATE;
        for tick in [0, 5, 3, 5] {
            packet[8] = tick;
            receive_state(&tx, &packet).unwrap();
        }
        assert_eq!(rx.borrow_and_update().as_ref().unwrap().tick, 5);
        assert!(receive_state(&tx, &packet[..9]).is_err());
        assert!(receive_state(&tx, &[0; 10]).is_err());
        assert!(receive_state(&tx, &[]).is_err());
        assert!(!rx.has_changed().unwrap());
    }
}
