use std::{io, time::Duration};

use peach_net::{CommandCursor, MAX_SNAPSHOT_BYTES, Mode, Outcome, Session, quic::localhost_pair};
use tokio::time::timeout;

async fn exercise(mode: Mode) -> io::Result<()> {
    let mut cursor = CommandCursor::default();
    let mut boards = 2;
    for expected in [Outcome::Applied, Outcome::Duplicate] {
        let pair = localhost_pair().await?;
        let (client, server) = tokio::try_join!(
            Session::open(pair.client.clone(), mode),
            Session::open(pair.server.clone(), mode),
        )?;
        for data in [&[][..], &[1; MAX_SNAPSHOT_BYTES + 1]] {
            assert!(client.send_snapshot(1, data).is_err());
            assert!(client.send_event(data).await.is_err());
        }
        // Lose an application acknowledgment, then reconnect and resend the same edit.
        let region = vec![6; 8192];
        let send = async {
            client.send_snapshot(0, b"position")?;
            client.send_event(&1u64.to_be_bytes()).await?;
            server.send_chunk(&region, 128 * 1024).await
        };
        let ((), state, event, chunk) = tokio::try_join!(
            send,
            server.recv_snapshot(),
            server.recv_event(),
            client.recv_chunk(),
        )?;
        assert_eq!(state.tick, 0);
        assert_eq!(state.data, b"position");
        assert_eq!(chunk, region);
        let id = u64::from_be_bytes(event.try_into().unwrap());
        let outcome = cursor.apply(id, || {
            boards -= 1;
            Ok::<_, io::Error>(())
        })?;
        assert_eq!(outcome, expected);
        assert_eq!(boards, 1);
        cursor = CommandCursor::resume(cursor.committed());
        drop(client);
        assert!(server.recv_event().await.is_err());
        assert!(server.recv_snapshot().await.is_err());
    }
    Ok(())
}

#[tokio::test]
async fn quic_mixed_traffic_and_reconnect() -> io::Result<()> {
    timeout(Duration::from_secs(10), exercise(Mode::Quic))
        .await
        .unwrap()
}

#[cfg(feature = "kcp")]
#[tokio::test]
async fn kcp_mixed_traffic_and_reconnect() -> io::Result<()> {
    timeout(Duration::from_secs(10), exercise(Mode::Kcp { conv: 314 }))
        .await
        .unwrap()
}

#[cfg(feature = "kcp")]
#[tokio::test]
async fn incompatible_peers_fail_the_handshake() -> io::Result<()> {
    for mode in [Mode::Quic, Mode::Kcp { conv: 2 }] {
        let pair = localhost_pair().await?;
        let (client, server) = tokio::join!(
            Session::open(pair.client.clone(), mode),
            Session::open(pair.server.clone(), Mode::Kcp { conv: 1 }),
        );
        assert!(client.is_err() && server.is_err());
    }
    Ok(())
}

#[tokio::test]
async fn wrong_wire_version_rejected_before_delivering_any_messages() -> io::Result<()> {
    let pair = localhost_pair().await?;
    let (client, sent) = tokio::join!(
        Session::open(pair.client.clone(), Mode::Quic),
        peach_net::quic::send_event(&pair.server, b"PN\x02\0\0\0\0\0"),
    );
    sent?;
    assert_eq!(client.err().unwrap().kind(), io::ErrorKind::InvalidData);
    Ok(())
}
