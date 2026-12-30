//! Experimental ordered events carried inside authenticated QUIC datagrams.

use std::io::{self, ErrorKind, Write};
use std::sync::mpsc::{self, Receiver, SyncSender};

use kcp::{KCP_OVERHEAD, Kcp};

const MTU: usize = 1100;
const MAX_EVENT: usize = 1024;
const MAX_PENDING: usize = 128;
const INTERVAL_MS: u32 = 10;
// Bound KCP's ACK list even if the same packet is submitted repeatedly.
const MAX_PUSHES_PER_FLUSH: usize = 512;

struct Output(SyncSender<Vec<u8>>);

impl Write for Output {
    fn write(&mut self, packet: &[u8]) -> io::Result<usize> {
        self.0
            .try_send(packet.to_vec())
            .map_err(|_| io::Error::other("KCP output not drained"))?;
        Ok(packet.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// One conversation per peer and session. Use only over a congestion-controlled
/// transport. The caller supplies time and drives both directions, including ACKs.
pub struct KcpLane {
    kcp: Kcp<Output>,
    output: Receiver<Vec<u8>>,
    last_flush: Option<u32>,
    clock_ms: u32,
    pushes: usize,
    failed: bool,
}

impl KcpLane {
    /// Both peers must agree on the conversation ID for this session.
    pub fn new(conv: u32) -> io::Result<Self> {
        let (sender, output) = mpsc::sync_channel(MAX_PENDING);
        let mut kcp = Kcp::new(conv, Output(sender));
        kcp.set_mtu(MTU)?;
        // QUIC already enforces the connection's congestion window.
        kcp.set_nodelay(true, INTERVAL_MS as i32, 2, true);
        kcp.set_maximum_resend_times(8);
        Ok(Self {
            kcp,
            output,
            last_flush: None,
            clock_ms: 0,
            pushes: 0,
            failed: false,
        })
    }

    /// Enqueue a single 1..=1024 byte message. Retry on WouldBlock after ACKs.
    pub fn send(&mut self, payload: &[u8]) -> io::Result<()> {
        self.check_link()?;
        if !(1..=MAX_EVENT).contains(&payload.len()) {
            return Err(io::Error::new(ErrorKind::InvalidInput, "invalid KCP event"));
        }
        if self.pending() >= MAX_PENDING {
            return Err(ErrorKind::WouldBlock.into());
        }
        self.kcp.send(payload)?;
        Ok(())
    }

    /// Consume a full datagram after removing the outer lane identifier.
    pub fn input(&mut self, segment: &[u8]) -> io::Result<()> {
        self.check_link()?;
        let pushes = validate(segment, self.kcp.conv())?;
        if self.pushes + pushes > MAX_PUSHES_PER_FLUSH {
            return Err(ErrorKind::WouldBlock.into());
        }
        self.kcp.input(segment)?;
        self.pushes += pushes;
        Ok(())
    }

    /// Drive the timers every 10 ms, including while idle. Use monotonic
    /// milliseconds. Drain output after each update. Discard the lane on error.
    pub fn update(&mut self, now_ms: u32) -> io::Result<()> {
        self.drive(now_ms, false)
    }

    /// Send a newly queued event now, even between two periodic updates.
    /// Drain the resulting packets and continue periodic updates for retries.
    pub fn flush(&mut self, now_ms: u32) -> io::Result<()> {
        self.drive(now_ms, true)
    }

    fn drive(&mut self, now_ms: u32, force: bool) -> io::Result<()> {
        self.check_link()?;
        if let Some(last) = self.last_flush {
            let elapsed = now_ms.wrapping_sub(last);
            if elapsed < INTERVAL_MS && !force {
                return Ok(());
            }
            // Keep the dependency's signed timestamp arithmetic in range.
            self.clock_ms = self
                .clock_ms
                .checked_add(elapsed)
                .filter(|&time| time < i32::MAX as u32 - 60_000)
                .ok_or(ErrorKind::TimedOut)?;
        }
        self.last_flush = Some(now_ms);
        self.pushes = 0;
        let result = self
            .kcp
            .update(self.clock_ms)
            .and_then(|()| if force { self.kcp.flush() } else { Ok(()) });
        if let Err(error) = result {
            // A partial flush cannot safely be resumed by the caller.
            self.failed = true;
            return Err(error.into());
        }
        self.check_link()
    }

    /// One output packet per QUIC datagram. Never concatenate packets.
    pub fn pop_segment(&mut self) -> Option<Vec<u8>> {
        self.output.try_recv().ok()
    }

    /// Read the next in-order event, if available.
    pub fn recv(&mut self) -> io::Result<Option<Vec<u8>>> {
        let len = match self.kcp.peeksize() {
            Ok(len) => len,
            Err(kcp::Error::RecvQueueEmpty) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let mut event = vec![0; len];
        self.kcp.recv(&mut event)?;
        Ok(Some(event))
    }

    /// Count queued and in-flight messages awaiting KCP acknowledgment.
    pub fn pending(&self) -> usize {
        self.kcp.wait_snd()
    }

    fn check_link(&self) -> io::Result<()> {
        if self.failed {
            return Err(ErrorKind::BrokenPipe.into());
        }
        if self.kcp.is_dead_link() {
            return Err(ErrorKind::TimedOut.into());
        }
        Ok(())
    }
}

// KCP can pack multiple headers into one datagram. Validate all of them
// before KCP mutates its queues. Messages fit one segment, so frg must be 0.
fn validate(mut packet: &[u8], conv: u32) -> io::Result<usize> {
    if !(KCP_OVERHEAD..=MTU).contains(&packet.len()) {
        return Err(ErrorKind::InvalidData.into());
    }
    let mut pushes = 0;
    while !packet.is_empty() {
        let (header, rest) = packet
            .split_at_checked(KCP_OVERHEAD)
            .ok_or(ErrorKind::InvalidData)?;
        if kcp::get_conv(header) != conv || header[5] != 0 {
            return Err(ErrorKind::InvalidData.into());
        }
        let len = u32::from_le_bytes(header[20..24].try_into().unwrap()) as usize;
        // PUSH carries an event. ACK, WASK and WINS have no payload.
        match header[4] {
            81 if (1..=MAX_EVENT).contains(&len) => pushes += 1,
            82..=84 if len == 0 => {}
            _ => return Err(ErrorKind::InvalidData.into()),
        }
        packet = rest.get(len..).ok_or(ErrorKind::InvalidData)?;
    }
    Ok(pushes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn immediate_flush_does_not_wait_for_timer_or_duplicate() -> io::Result<()> {
        let mut tx = KcpLane::new(5)?;
        let mut rx = KcpLane::new(5)?;
        tx.update(0)?;
        tx.send(b"fire")?;
        tx.flush(1)?;
        rx.input(&tx.pop_segment().unwrap())?;
        assert_eq!(rx.recv()?.as_deref(), Some(b"fire".as_slice()));
        tx.flush(1)?;
        assert!(tx.pop_segment().is_none());
        Ok(())
    }

    #[test]
    fn recovers_first_loss_and_delivers_duplicate_only_once() -> io::Result<()> {
        fn assert_send<T: Send>() {}
        assert_send::<KcpLane>();
        let mut tx = KcpLane::new(7)?;
        let mut rx = KcpLane::new(7)?;
        tx.send(&[1; MAX_EVENT])?;
        tx.send(&[2; MAX_EVENT])?;
        tx.update(0)?;
        let lost = tx.pop_segment().unwrap();
        let second = tx.pop_segment().unwrap();
        assert!(lost.len() <= MTU && second.len() <= MTU);
        rx.input(&second)?;
        rx.input(&second)?;
        assert_eq!(rx.recv()?, None);
        for now in (0..=1000).step_by(10) {
            rx.update(now)?;
            while let Some(packet) = rx.pop_segment() {
                tx.input(&packet)?;
            }
            tx.update(now)?;
            while let Some(packet) = tx.pop_segment() {
                rx.input(&packet)?;
            }
        }
        assert_eq!(tx.pending(), 0);
        rx.input(&lost)?;
        assert_eq!(rx.recv()?, Some(vec![1; MAX_EVENT]));
        assert_eq!(rx.recv()?, Some(vec![2; MAX_EVENT]));
        assert_eq!(rx.recv()?, None);
        Ok(())
    }

    #[test]
    fn validates_all_packed_messages_before_delivery() -> io::Result<()> {
        let mut tx = KcpLane::new(7)?;
        let mut rx = KcpLane::new(7)?;
        tx.send(b"a")?;
        tx.send(b"b")?;
        tx.update(0)?;
        let packet = tx.pop_segment().unwrap();
        assert_eq!(packet.len(), 2 * (KCP_OVERHEAD + 1));
        let mut wrong = packet.clone();
        kcp::set_conv(&mut wrong[KCP_OVERHEAD + 1..], 8);
        assert_eq!(rx.input(&wrong).unwrap_err().kind(), ErrorKind::InvalidData);
        assert!(rx.input(&packet[..packet.len() - 1]).is_err());
        assert!(rx.input(&[0; MTU + 1]).is_err());
        assert!(rx.input(&[]).is_err());
        assert_eq!(rx.recv()?, None);
        rx.input(&packet)?;
        assert_eq!(rx.recv()?, Some(b"a".to_vec()));
        assert_eq!(rx.recv()?, Some(b"b".to_vec()));
        Ok(())
    }

    #[test]
    fn enforces_send_limits_and_times_out_without_acks() -> io::Result<()> {
        let mut tx = KcpLane::new(1)?;
        assert!(tx.send(&[]).is_err());
        assert!(tx.send(&[0; MAX_EVENT + 1]).is_err());
        for _ in 0..MAX_PENDING {
            tx.send(b"x")?;
        }
        assert_eq!(tx.send(b"x").unwrap_err().kind(), ErrorKind::WouldBlock);
        for now in (0..=30_000).step_by(10) {
            if let Err(error) = tx.update(now) {
                assert_eq!(error.kind(), ErrorKind::TimedOut);
                assert_eq!(tx.send(b"x").unwrap_err().kind(), ErrorKind::TimedOut);
                return Ok(());
            }
            while tx.pop_segment().is_some() {}
        }
        panic!("KCP did not detect a dead link");
    }

    #[test]
    fn bounds_ack_backlog_until_next_flush() -> io::Result<()> {
        let mut tx = KcpLane::new(1)?;
        let mut rx = KcpLane::new(1)?;
        tx.send(b"x")?;
        tx.update(0)?;
        let packet = tx.pop_segment().unwrap();
        rx.update(u32::MAX - 5)?;
        for _ in 0..MAX_PUSHES_PER_FLUSH {
            rx.input(&packet)?;
        }
        rx.update(0)?;
        assert_eq!(rx.input(&packet).unwrap_err().kind(), ErrorKind::WouldBlock);
        rx.update(4)?;
        rx.input(&packet)?;
        assert_eq!(rx.recv()?, Some(b"x".to_vec()));
        assert_eq!(rx.recv()?, None);
        Ok(())
    }
}
