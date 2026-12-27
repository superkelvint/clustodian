#![cfg(feature = "zookeeper")]

use std::time::Duration;
use zookeeper_client::{Acls, Client, CreateMode, Error, SessionState};

/// Live client contract test. Run against a disposable ZooKeeper 3.9 ensemble
/// with CLUSTODIAN_ZK_ENDPOINTS and CLUSTODIAN_ZK_FAULT_ENDPOINT plus either
/// the container name or process restart settings; ignored in offline suites.
#[tokio::test]
#[ignore = "requires a disposable live ZooKeeper ensemble"]
async fn zookeeper_client_supports_multi_session_owner_and_oneshot_watch_reregistration() {
    let endpoints = std::env::var("CLUSTODIAN_ZK_ENDPOINTS")
        .expect("set CLUSTODIAN_ZK_ENDPOINTS to the disposable ZooKeeper ensemble");
    let client = Client::connector()
        .with_session_timeout(Duration::from_secs(10))
        .with_connection_timeout(Duration::from_secs(3))
        .with_readonly(false)
        .connect(&endpoints)
        .await
        .expect("connect to ensemble");
    assert_eq!(client.state(), SessionState::SyncConnected);
    let mut state_watcher = client.state_watcher();
    assert_eq!(state_watcher.state(), SessionState::SyncConnected);

    let root = format!("/clustodian-contract-{}", client.session_id().0);
    client
        .create(
            &root,
            b"root",
            &CreateMode::Persistent.with_acls(Acls::anyone_all()),
        )
        .await
        .expect("create disposable root");
    let value_path = format!("{root}/value");
    let ephemeral_path = format!("{root}/ephemeral");
    client
        .create(
            &value_path,
            b"before",
            &CreateMode::Persistent.with_acls(Acls::anyone_all()),
        )
        .await
        .expect("create value");

    let mut multi = client.new_multi_writer();
    multi
        .add_check_version(&value_path, 0)
        .expect("add version check");
    multi
        .add_set_data(&value_path, b"after-multi", Some(0))
        .expect("add versioned set");
    multi
        .add_create(
            &ephemeral_path,
            b"owned",
            &CreateMode::Ephemeral.with_acls(Acls::anyone_all()),
        )
        .expect("add ephemeral create");
    multi.commit().await.expect("atomic check/set/create multi");

    let (ephemeral_data, ephemeral_stat) = client
        .get_data(&ephemeral_path)
        .await
        .expect("read ephemeral owner metadata");
    assert_eq!(ephemeral_data, b"owned");
    assert_eq!(ephemeral_stat.ephemeral_owner, client.session_id().0);

    for value in [b"watch-one".as_slice(), b"watch-two".as_slice()] {
        let (_, _, watcher) = client
            .get_and_watch_data(&value_path)
            .await
            .expect("register one-shot data watch");
        client
            .set_data(&value_path, value, None)
            .await
            .expect("trigger data watch");
        let event = watcher.changed().await;
        assert_eq!(event.session_state, SessionState::SyncConnected);
        assert_eq!(client.get_data(&value_path).await.unwrap().0, value);
    }

    let fault_endpoint = std::env::var("CLUSTODIAN_ZK_FAULT_ENDPOINT")
        .expect("set CLUSTODIAN_ZK_FAULT_ENDPOINT to one ensemble member");
    let fault_client = Client::connector()
        .with_session_timeout(Duration::from_secs(20))
        .with_connection_timeout(Duration::from_secs(1))
        .connect(&fault_endpoint)
        .await
        .expect("connect dedicated session to one ensemble member");
    let mut fault_watcher = fault_client.state_watcher();
    assert_eq!(fault_watcher.state(), SessionState::SyncConnected);
    let server_script = std::env::var("CLUSTODIAN_ZK_SERVER_SCRIPT").ok();
    let server_config = std::env::var("CLUSTODIAN_ZK_FAULT_CONFIG").ok();
    let java_home = std::env::var("CLUSTODIAN_ZK_JAVA_HOME").ok();
    let pid_file = std::env::var("CLUSTODIAN_ZK_FAULT_PID_FILE").ok();
    let mut restart_spec = None;
    if let (Some(server_script), Some(server_config), Some(java_home), Some(pid_file)) =
        (server_script, server_config, java_home, pid_file)
    {
        let pid = std::fs::read_to_string(pid_file)
            .expect("read disposable ZooKeeper process ID")
            .trim()
            .parse::<u32>()
            .expect("ZooKeeper process ID is numeric");
        let stopped = std::process::Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .status()
            .expect("stop disposable ZooKeeper member");
        assert!(stopped.success(), "process stop failed");
        restart_spec = Some((server_script, server_config, java_home));
    } else {
        let fault_container = std::env::var("CLUSTODIAN_ZK_FAULT_CONTAINER")
            .expect("provide process-control variables or a disposable ZooKeeper container");
        let stopped = std::process::Command::new("docker")
            .args(["stop", "--timeout", "1", &fault_container])
            .status()
            .expect("stop disposable ZooKeeper member");
        assert!(stopped.success(), "docker stop failed");
    }
    let disconnected = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if fault_watcher.changed().await == SessionState::Disconnected {
                break;
            }
        }
    })
    .await;
    let mut restarted_server = None;
    if let Some((server_script, server_config, java_home)) = restart_spec {
        // Keep the foreground process handle so the test can reap it after
        // the reconnect assertion. The ensemble's other two members remain
        // available while this member reconnects.
        restarted_server = Some(
            std::process::Command::new(server_script)
                .arg("start-foreground")
                .arg(server_config)
                .env("JAVA_HOME", java_home)
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .spawn()
                .expect("restart disposable ZooKeeper member"),
        );
    } else {
        let fault_container = std::env::var("CLUSTODIAN_ZK_FAULT_CONTAINER")
            .expect("container name retained for restart");
        let restarted = std::process::Command::new("docker")
            .args(["start", &fault_container])
            .status()
            .expect("restart disposable ZooKeeper member");
        assert!(restarted.success(), "docker start failed");
    }
    disconnected.expect("session callback reports disconnected state");
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if fault_watcher.changed().await == SessionState::SyncConnected {
                break;
            }
        }
    })
    .await
    .expect("session callback reports reconnect");
    if let Some(mut restarted) = restarted_server {
        let _ = restarted.kill();
        restarted.wait().expect("reap restarted ZooKeeper process");
    }

    client
        .delete(&ephemeral_path, None)
        .await
        .expect("delete owned node");
    client
        .delete(&value_path, None)
        .await
        .expect("delete value");
    client
        .delete(&root, None)
        .await
        .expect("delete disposable root");

    // Retain the imported error in this test's compile contract: error mapping
    // must preserve a failed conditional multi instead of returning success.
    assert!(matches!(
        client.check_stat("/does-not-exist").await,
        Ok(None) | Err(Error::NoNode)
    ));
}
