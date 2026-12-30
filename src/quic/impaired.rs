//! Controlled loopback only. Every path has its own IPv4 socket and two
//! fixed peers. Only encrypted QUIC packets between those endpoints pass.

use std::{
    io,
    net::{Ipv4Addr, SocketAddr},
    time::Duration,
};

use quinn::Connection;
use tokio::{
    net::UdpSocket,
    sync::oneshot,
    task::JoinHandle,
    time::{Instant, sleep_until},
};

use super::LocalRoom;
use crate::simulation::{Link, Profile, Stats};

/// Handle for one real-time packet simulation. Drops stop forwarding.
/// Handshake traffic passes through unchanged until enable() is called.
pub struct ImpairedLink {
    enable: Option<oneshot::Sender<()>>,
    stop: oneshot::Sender<()>,
    task: JoinHandle<io::Result<[Stats; 2]>>,
}

impl ImpairedLink {
    /// Enable the selected impairments after both peers are ready.
    pub fn enable(&mut self) -> io::Result<()> {
        if let Some(tx) = self.enable.take() {
            tx.send(()).map_err(|_| io::ErrorKind::NotConnected)?;
        }
        Ok(())
    }

    /// Stop delivery and return counters for client to server, then reverse.
    /// Packets still in flight count toward admitted bytes and are discarded.
    pub async fn finish(self) -> io::Result<[Stats; 2]> {
        let _ = self.stop.send(());
        self.task.await.map_err(io::Error::other)?
    }
}

impl LocalRoom {
    /// Connect via a dedicated local socket. A seed fixes the impairment draws,
    /// though real QUIC packet boundaries and OS scheduling can vary per run.
    pub async fn connect_impaired(
        &mut self,
        seed: u64,
        profile: Profile,
    ) -> io::Result<(Connection, Connection, ImpairedLink)> {
        let links = [
            Link::new(seed, profile)?,
            Link::new(seed.wrapping_add(1), profile)?,
        ];
        let peers = [self.dialer.local_addr()?, self.listener.local_addr()?];
        let socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let address = socket.local_addr()?;
        let (enable, start) = oneshot::channel();
        let (stop, end) = oneshot::channel();
        let task = tokio::spawn(forward(socket, peers, links, start, end));
        let path = ImpairedLink {
            enable: Some(enable),
            stop,
            task,
        };
        let (client, server) = self.connect_to(address).await?;
        Ok((client, server, path))
    }
}

async fn forward(
    socket: UdpSocket,
    peers: [SocketAddr; 2],
    mut links: [Link; 2],
    mut start: oneshot::Receiver<()>,
    mut stop: oneshot::Receiver<()>,
) -> io::Result<[Stats; 2]> {
    let mut active = false;
    let mut buffer = vec![0; 65536];
    let epoch = Instant::now();
    let now_ms = || epoch.elapsed().as_millis() as u64;
    loop {
        let now = now_ms();
        for (i, link) in links.iter_mut().enumerate() {
            while let Some(packet) = link.recv(now) {
                socket.send_to(&packet, peers[1 - i]).await?;
            }
        }
        let due = links.iter().filter_map(Link::next_delivery_ms).min();
        tokio::select! {
            biased;
            _ = &mut stop => return Ok(links.map(|link| link.stats())),
            result = &mut start, if !active => {
                result.map_err(|_| io::ErrorKind::Interrupted)?;
                active = true;
            }
            _ = sleep_until(epoch + Duration::from_millis(due.unwrap_or(0))), if due.is_some() => {}
            incoming = socket.recv_from(&mut buffer) => {
                let (len, source) = incoming?;
                let Some(i) = peers.iter().position(|&peer| source == peer) else { continue };
                if active {
                    links[i].send(now_ms(), buffer[..len].to_vec());
                } else {
                    socket.send_to(&buffer[..len], peers[1 - i]).await?;
                }
            }
        }
    }
}
