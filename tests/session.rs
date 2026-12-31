use std::{io, time::Duration};

use peach_net::{
    CommandCursor, MAX_SNAPSHOT_BYTES, Mode, Outcome, Session, SessionConfig, quic::localhost_pair,
};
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

#[tokio::test]
async fn incomplete_event_body_and_fin_do_not_block_other_events_or_snapshots() -> io::Result<()> {
    timeout(Duration::from_secs(10), async {
        let pair = localhost_pair().await?;
        let (client, server) = tokio::try_join!(
            Session::open(pair.client.clone(), Mode::Quic),
            Session::open(pair.server.clone(), Mode::Quic),
        )?;
        let mut slow = pair.client.open_uni().await.map_err(io::Error::other)?;
        slow.write_all(&1u32.to_be_bytes())
            .await
            .map_err(io::Error::other)?;
        client.send_snapshot(1, b"barrier")?;
        server.recv_snapshot().await?;
        for (tick, event) in [(2, b"first".as_slice()), (3, b"second".as_slice())] {
            client.send_event(event).await?;
            assert_eq!(
                timeout(Duration::from_secs(1), server.recv_event())
                    .await
                    .unwrap()?,
                event
            );
            client.send_snapshot(tick, event)?;
            assert_eq!(server.recv_snapshot().await?.data, event);
            // After the first pass the body is complete, but FIN is still missing.
            if tick == 2 {
                slow.write_all(b"x").await.map_err(io::Error::other)?;
            }
        }
        slow.finish().map_err(io::Error::other)?;
        assert_eq!(server.recv_event().await?, b"x");
        Ok(())
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn reader_limit_backpressures_events_while_snapshots_keep_advancing() -> io::Result<()> {
    timeout(Duration::from_secs(10), async {
        let pair = localhost_pair().await?;
        let config = SessionConfig {
            event_readers: 1,
            ..SessionConfig::default()
        };
        let (client, server) = tokio::try_join!(
            Session::open(pair.client.clone(), Mode::Quic),
            Session::open_with_config(pair.server.clone(), Mode::Quic, config),
        )?;
        let mut slow = pair.client.open_uni().await.map_err(io::Error::other)?;
        slow.write_all(&1u32.to_be_bytes())
            .await
            .map_err(io::Error::other)?;
        client.send_snapshot(1, b"barrier")?;
        server.recv_snapshot().await?;
        client.send_event(b"queued").await?;
        assert!(
            timeout(Duration::from_millis(100), server.recv_event())
                .await
                .is_err()
        );
        client.send_snapshot(2, b"fresh")?;
        assert_eq!(server.recv_snapshot().await?.tick, 2);
        slow.write_all(b"x").await.map_err(io::Error::other)?;
        slow.finish().map_err(io::Error::other)?;
        assert_eq!(server.recv_event().await?, b"x");
        assert_eq!(server.recv_event().await?, b"queued");
        Ok(())
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn an_event_deadline_closes_the_session_with_a_local_reason() -> io::Result<()> {
    for body in [b"".as_slice(), b"x".as_slice()] {
        let pair = localhost_pair().await?;
        let config = SessionConfig {
            event_read_timeout: Duration::from_millis(100),
            ..SessionConfig::default()
        };
        let (_client, server) = tokio::try_join!(
            Session::open(pair.client.clone(), Mode::Quic),
            Session::open_with_config(pair.server.clone(), Mode::Quic, config),
        )?;
        let mut slow = pair.client.open_uni().await.map_err(io::Error::other)?;
        slow.write_all(&1u32.to_be_bytes())
            .await
            .map_err(io::Error::other)?;
        slow.write_all(body).await.map_err(io::Error::other)?;
        assert!(
            timeout(Duration::from_secs(3), server.recv_event())
                .await
                .unwrap()
                .is_err()
        );
        assert_eq!(
            server.driver_error().unwrap().kind(),
            io::ErrorKind::TimedOut
        );
    }
    Ok(())
}

#[tokio::test]
async fn invalid_receive_limits_fail_before_the_handshake() -> io::Result<()> {
    let pair = localhost_pair().await?;
    for config in [
        SessionConfig {
            event_readers: 0,
            ..SessionConfig::default()
        },
        SessionConfig {
            event_readers: 129,
            ..SessionConfig::default()
        },
        SessionConfig {
            event_read_timeout: Duration::ZERO,
            ..SessionConfig::default()
        },
    ] {
        assert_eq!(
            Session::open_with_config(pair.client.clone(), Mode::Quic, config)
                .await
                .err()
                .unwrap()
                .kind(),
            io::ErrorKind::InvalidInput
        );
    }
    Ok(())
}
