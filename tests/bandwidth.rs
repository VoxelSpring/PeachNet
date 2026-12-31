use std::{io, time::Duration};

use peach_net::{ChunkBudget, Mode, Session, SessionConfig, quic::localhost_pair};
use tokio::time::{Instant, timeout};

#[tokio::test]
async fn concurrent_chunks_share_one_budget_and_leave_control_traffic_live() -> io::Result<()> {
    timeout(Duration::from_secs(10), async {
        let pair = localhost_pair().await?;
        let config = SessionConfig {
            chunk_budget: Some(ChunkBudget {
                bytes_per_second: 32 * 1024,
                concurrent_transfers: 2,
            }),
            ..SessionConfig::default()
        };
        let (client, server) = tokio::try_join!(
            Session::open(pair.client.clone(), Mode::Quic),
            Session::open_with_config(pair.server.clone(), Mode::Quic, config),
        )?;
        let payload = vec![7; 4096];
        let start = Instant::now();
        let send = async {
            tokio::try_join!(
                server.send_chunk(&payload, 1024 * 1024),
                server.send_chunk(&payload, 1024 * 1024),
                server.send_chunk(&payload, 1024 * 1024),
                server.send_chunk(&payload, 1024 * 1024),
            )?;
            Ok::<_, io::Error>(())
        };
        let receive = async {
            for _ in 0..4 {
                assert_eq!(client.recv_chunk().await?, payload);
            }
            Ok::<_, io::Error>(())
        };
        let controls = async {
            tokio::time::sleep(Duration::from_millis(30)).await;
            assert_eq!(server.chunk_stats().unwrap().active_transfers, 2);
            assert!(server.chunk_stats().unwrap().scheduled_bytes < 16 * 1024);
            server.send_event(b"control").await?;
            assert_eq!(
                timeout(Duration::from_secs(1), client.recv_event())
                    .await
                    .unwrap()?,
                b"control"
            );
            server.send_snapshot(1, b"fresh")?;
            assert_eq!(
                timeout(Duration::from_secs(1), client.recv_snapshot())
                    .await
                    .unwrap()?
                    .tick,
                1
            );
            Ok::<_, io::Error>(())
        };
        tokio::try_join!(send, receive, controls)?;
        assert!(start.elapsed() >= Duration::from_millis(500));
        let stats = server.chunk_stats().unwrap();
        assert_eq!(stats.scheduled_bytes, 16 * 1024);
        assert_eq!(stats.active_transfers, 0);
        assert_eq!(stats.peak_active_transfers, 2);
        Ok(())
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn cancelling_a_live_transfer_releases_the_shared_slot() -> io::Result<()> {
    timeout(Duration::from_secs(5), async {
        let pair = localhost_pair().await?;
        let config = SessionConfig {
            chunk_budget: Some(ChunkBudget {
                bytes_per_second: 1024,
                concurrent_transfers: 1,
            }),
            ..SessionConfig::default()
        };
        let (_client, server) = tokio::try_join!(
            Session::open(pair.client.clone(), Mode::Quic),
            Session::open_with_config(pair.server.clone(), Mode::Quic, config),
        )?;
        let payload = vec![1; 4096];
        assert!(
            timeout(
                Duration::from_millis(30),
                server.send_chunk(&payload, 1024 * 1024)
            )
            .await
            .is_err()
        );
        assert_eq!(server.chunk_stats().unwrap().active_transfers, 0);
        server.send_chunk(b"next", 1024 * 1024).await?;
        assert_eq!(server.chunk_stats().unwrap().active_transfers, 0);
        Ok(())
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn invalid_shared_limits_fail_before_the_handshake() -> io::Result<()> {
    let pair = localhost_pair().await?;
    for budget in [
        ChunkBudget {
            bytes_per_second: 0,
            concurrent_transfers: 1,
        },
        ChunkBudget {
            bytes_per_second: 1024,
            concurrent_transfers: 0,
        },
        ChunkBudget {
            bytes_per_second: 1024,
            concurrent_transfers: 65,
        },
    ] {
        let config = SessionConfig {
            chunk_budget: Some(budget),
            ..SessionConfig::default()
        };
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
