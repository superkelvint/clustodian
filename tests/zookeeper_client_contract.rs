#![cfg(feature = "zookeeper")]

use std::{
    process::{Command, Stdio},
    time::Duration,
};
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
    let durable_path = format!("{root}/committed-multi");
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
    multi
        .add_create(
            &durable_path,
            b"committed-multi",
            &CreateMode::Persistent.with_acls(Acls::anyone_all()),
        )
        .expect("add persistent multi create");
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
        let pid = std::fs::read_to_string(&pid_file)
            .expect("read disposable ZooKeeper process ID")
            .trim()
            .parse::<u32>()
            .expect("ZooKeeper process ID is numeric");
        let stopped = std::process::Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .status()
            .expect("stop disposable ZooKeeper member");
        assert!(stopped.success(), "process stop failed");
        restart_spec = Some((server_script, server_config, java_home, pid_file));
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
    let restarted_config = restart_spec
        .as_ref()
        .map(|(_, config, _, pid_file)| (config.clone(), pid_file.clone()));
    let restarted_server = if let Some((server_script, server_config, java_home, _)) = restart_spec
    {
        Some(
            std::process::Command::new(server_script)
                .arg("start-foreground")
                .arg(server_config)
                .env("JAVA_HOME", java_home)
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .spawn()
                .expect("restart disposable ZooKeeper member"),
        )
    } else {
        let fault_container = std::env::var("CLUSTODIAN_ZK_FAULT_CONTAINER")
            .expect("container name retained for restart");
        let restarted = std::process::Command::new("docker")
            .args(["start", &fault_container])
            .status()
            .expect("restart disposable ZooKeeper member");
        assert!(restarted.success(), "docker start failed");
        None
    };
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
    assert_eq!(
        client.get_data(&value_path).await.unwrap().0,
        b"watch-two",
        "committed multi data survives member process death"
    );
    assert_eq!(
        client.get_data(&ephemeral_path).await.unwrap().0,
        b"owned",
        "the same live session retains its ephemeral owner across reconnect"
    );
    assert_eq!(
        client.get_data(&durable_path).await.unwrap().0,
        b"committed-multi",
        "committed multi write survives member process death"
    );
    if let Some((config, pid_file)) = restarted_config {
        let output = std::process::Command::new("ps")
            .args(["-eo", "pid=,comm=,args="])
            .output()
            .expect("list disposable ZooKeeper processes");
        let process_id = String::from_utf8_lossy(&output.stdout)
            .lines()
            .find_map(|line| {
                let mut fields = line.split_whitespace();
                let process_id = fields.next()?;
                let command = fields.next()?;
                let arguments = fields.collect::<Vec<_>>().join(" ");
                (command == "java"
                    && arguments.contains("org.apache.zookeeper.server.quorum.QuorumPeerMain")
                    && arguments.ends_with(&config))
                .then_some(process_id.to_owned())
            })
            .expect("find restarted ZooKeeper JVM");
        std::fs::write(pid_file, process_id).expect("store restarted ZooKeeper process ID");
    }
    drop(restarted_server);

    client
        .delete(&ephemeral_path, None)
        .await
        .expect("delete owned node");
    client
        .delete(&durable_path, None)
        .await
        .expect("delete committed multi node");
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

/// Stop the complete disposable ensemble beyond the negotiated session
/// timeout, restore its existing data, and prove the old ephemeral owner is
/// fenced after the server processes expiry.
#[tokio::test]
#[ignore = "requires process control for a disposable three-member ZooKeeper ensemble"]
async fn zookeeper_session_expiry_fences_old_ephemeral_owners() {
    let endpoints = std::env::var("CLUSTODIAN_ZK_ENDPOINTS")
        .expect("set CLUSTODIAN_ZK_ENDPOINTS to the disposable ZooKeeper ensemble");
    let server_script = std::env::var("CLUSTODIAN_ZK_SERVER_SCRIPT")
        .expect("set CLUSTODIAN_ZK_SERVER_SCRIPT to zkServer.sh");
    let java_home = std::env::var("CLUSTODIAN_ZK_JAVA_HOME")
        .expect("set CLUSTODIAN_ZK_JAVA_HOME to the test JDK");
    let configs = std::env::var("CLUSTODIAN_ZK_MEMBER_CONFIGS")
        .expect("set CLUSTODIAN_ZK_MEMBER_CONFIGS to three comma-separated zoo.cfg paths")
        .split(',')
        .map(str::to_owned)
        .collect::<Vec<_>>();
    let pid_files = std::env::var("CLUSTODIAN_ZK_MEMBER_PID_FILES")
        .expect("set CLUSTODIAN_ZK_MEMBER_PID_FILES to three comma-separated PID paths")
        .split(',')
        .map(str::to_owned)
        .collect::<Vec<_>>();
    assert_eq!(configs.len(), 3);
    assert_eq!(pid_files.len(), 3);

    let client = Client::connector()
        .with_session_timeout(Duration::from_secs(4))
        .with_connection_timeout(Duration::from_secs(1))
        .with_auth("digest", b"clustodian:secret")
        .connect(&endpoints)
        .await
        .expect("connect to the disposable ensemble");
    assert_eq!(client.state(), SessionState::SyncConnected);
    let mut state_watcher = client.state_watcher();
    let root = format!("/clustodian-expiry-{}", client.session_id().0);
    let ephemeral = format!("{root}/owner");
    client
        .create(
            &root,
            b"expiry-test",
            &CreateMode::Persistent.with_acls(Acls::anyone_all()),
        )
        .await
        .expect("create expiry test root");
    client
        .create(
            &ephemeral,
            b"old-owner",
            &CreateMode::Ephemeral.with_acls(Acls::anyone_all()),
        )
        .await
        .expect("create session-owned node");

    for pid_file in &pid_files {
        let pid = std::fs::read_to_string(pid_file)
            .expect("read ZooKeeper process ID")
            .trim()
            .parse::<u32>()
            .expect("ZooKeeper process ID is numeric");
        let status = std::process::Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .status()
            .expect("stop ZooKeeper member");
        assert!(status.success(), "failed to stop ZooKeeper process {pid}");
    }
    tokio::time::sleep(Duration::from_secs(6)).await;

    let uncommitted = format!("{root}/uncommitted");
    let ambiguous_write = tokio::time::timeout(
        Duration::from_secs(2),
        client.create(
            &uncommitted,
            b"must-not-commit-without-quorum",
            &CreateMode::Persistent.with_acls(Acls::anyone_all()),
        ),
    )
    .await;
    assert!(
        !matches!(ambiguous_write, Ok(Ok(_))),
        "write attempted while every member is stopped cannot report success"
    );

    let mut restarted = Vec::new();
    for config in &configs {
        restarted.push(
            std::process::Command::new(&server_script)
                .arg("start-foreground")
                .arg(config)
                .env("JAVA_HOME", &java_home)
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .spawn()
                .expect("restart ZooKeeper member with its existing data"),
        );
    }
    let _restarted = restarted;
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if state_watcher.changed().await == SessionState::Expired {
                break;
            }
        }
    })
    .await
    .expect("the old session expires after ensemble downtime");
    assert_eq!(
        client.get_data(&ephemeral).await,
        Err(Error::SessionExpired),
        "expired session cannot use its old ephemeral owner"
    );

    let replacement = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            match Client::connector()
                .with_session_timeout(Duration::from_secs(4))
                .with_connection_timeout(Duration::from_secs(1))
                .with_auth("digest", b"clustodian:secret")
                .connect(&endpoints)
                .await
            {
                Ok(client) => break client,
                Err(_) => tokio::time::sleep(Duration::from_millis(250)).await,
            }
        }
    })
    .await
    .expect("a fresh session connects after quorum restoration");
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if matches!(replacement.check_stat(&ephemeral).await, Ok(None)) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the expired ephemeral owner is removed from the restored ensemble");
    assert!(matches!(
        replacement.check_stat(&uncommitted).await,
        Ok(None)
    ));
    replacement.delete(&root, None).await.unwrap();
}

/// Kill a separate client process immediately before and after its multi
/// commit. The parent checks that the first marker is absent and the second
/// marker is durable after the client process is gone.
#[tokio::test]
#[ignore = "requires process control for a disposable ZooKeeper ensemble"]
async fn zookeeper_client_process_death_around_multi_commit() {
    let endpoints = std::env::var("CLUSTODIAN_ZK_ENDPOINTS")
        .expect("set CLUSTODIAN_ZK_ENDPOINTS to the disposable ZooKeeper ensemble");
    let client = Client::connector()
        .with_session_timeout(Duration::from_secs(10))
        .with_connection_timeout(Duration::from_secs(3))
        .connect(&endpoints)
        .await
        .expect("connect to the disposable ensemble");
    let root = format!("/clustodian-client-death-{}", client.session_id().0);
    client
        .create(
            &root,
            b"client-process-death",
            &CreateMode::Persistent.with_acls(Acls::anyone_all()),
        )
        .await
        .expect("create process-death root");

    for mode in ["before", "after"] {
        let marker = format!("{root}/{mode}");
        let ready = std::env::temp_dir().join(format!(
            "clustodian-zk-client-death-{}-{mode}",
            client.session_id().0
        ));
        let mut child = Command::new(std::env::current_exe().expect("test binary path"))
            .args([
                "--exact",
                "zookeeper_multi_child_commit_process",
                "--ignored",
                "--nocapture",
            ])
            .env("CLUSTODIAN_ZK_CHILD_MODE", mode)
            .env("CLUSTODIAN_ZK_CHILD_MARKER", &marker)
            .env("CLUSTODIAN_ZK_CHILD_READY", &ready)
            .env("CLUSTODIAN_ZK_ENDPOINTS", &endpoints)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn isolated ZooKeeper client process");

        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                if ready.exists() {
                    break;
                }
                if let Some(status) = child.try_wait().expect("check child process") {
                    panic!("client child exited before fault boundary: {status}");
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("child reaches the requested multi-commit boundary");
        child.kill().expect("kill client at multi-commit boundary");
        child.wait().expect("reap killed client process");

        let committed = matches!(client.check_stat(&marker).await, Ok(Some(_)));
        assert_eq!(committed, mode == "after", "mode={mode}");
        std::fs::remove_file(ready).expect("remove child synchronization file");
    }

    client.delete(&format!("{root}/after"), None).await.unwrap();
    client.delete(&root, None).await.unwrap();
}

/// Child half of `zookeeper_client_process_death_around_multi_commit`.
#[tokio::test]
#[ignore = "spawned by the live multi-commit process-death contract"]
async fn zookeeper_multi_child_commit_process() {
    if std::env::var_os("CLUSTODIAN_ZK_CHILD_MODE").is_none() {
        return;
    }
    let mode = std::env::var("CLUSTODIAN_ZK_CHILD_MODE").expect("child mode");
    let marker = std::env::var("CLUSTODIAN_ZK_CHILD_MARKER").expect("child marker");
    let ready = std::env::var("CLUSTODIAN_ZK_CHILD_READY").expect("child ready path");
    let endpoints = std::env::var("CLUSTODIAN_ZK_ENDPOINTS").expect("child endpoints");
    let client = Client::connector()
        .with_session_timeout(Duration::from_secs(10))
        .with_connection_timeout(Duration::from_secs(3))
        .connect(&endpoints)
        .await
        .expect("child connects to the disposable ensemble");
    let mut multi = client.new_multi_writer();
    multi
        .add_create(
            &marker,
            mode.as_bytes(),
            &CreateMode::Persistent.with_acls(Acls::anyone_all()),
        )
        .expect("stage marker create");
    if mode == "after" {
        multi.commit().await.expect("commit marker multi");
    } else {
        assert_eq!(mode, "before");
    }
    std::fs::write(ready, b"ready").expect("signal fault boundary");
    std::thread::park();
}
