//! The "Remove a lost or stolen computer" procedure from `docs/usage.md`,
//! driven through the real CLI: one TLS hub and three computers, each with its
//! own home directory.

feanorfs_test_support::isolate_test_process!();

use feanorfs_client::{ApiClient, Config, SyncCtx, WorkspaceInvite};
use feanorfs_common::{encode_hub_invite, unpack_bytes_with_policy, HubInvite, LegacyPolicy};
use feanorfs_server::{prepare_tls, resolve_or_create_auth_token, run_http_server, ServeOptions};
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::Duration;

struct Computer {
    home: PathBuf,
    folder: PathBuf,
}

impl Computer {
    fn new(root: &Path, name: &str) -> Self {
        let home = root.join(name);
        let folder = home.join("project");
        std::fs::create_dir_all(&folder).unwrap();
        Self { home, folder }
    }

    fn run(&self, args: &[&str], stdin: &str) -> Output {
        let mut child = Command::new(env!("CARGO_BIN_EXE_feanorfs"))
            .args(args)
            .current_dir(&self.folder)
            .env("HOME", &self.home)
            .env("USERPROFILE", &self.home)
            .env("FEANORFS_HOME", self.home.join(".feanorfs"))
            .env("FEANORFS_CREDENTIAL_STORE", "file")
            .env_remove("FEANORFS_AGENT")
            .env_remove("FEANORFS_AGENT_DIR")
            .env_remove("FEANORFS_WORKSPACE_ROOT")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut input = child.stdin.take().unwrap();
        // A command that never reads stdin may already have closed it.
        let _ = input.write_all(stdin.as_bytes());
        drop(input);
        child.wait_with_output().unwrap()
    }

    fn ok(&self, args: &[&str], stdin: &str) -> String {
        let output = self.run(args, stdin);
        let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
        assert!(
            output.status.success(),
            "{args:?} failed\n{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        stdout
    }

    /// `feanorfs start <capability> <folder>`, with the capability on stdin.
    fn start(&self, capability: &str) -> String {
        self.ok(
            &["start", "--invite-stdin", "--no-watch", "--accept-join"],
            capability,
        )
    }

    fn config(&self) -> Config {
        let state = self
            .home
            .join(".feanorfs/workspaces")
            .join(feanorfs_agent_core::workspace_state_id(&self.folder).unwrap());
        serde_json::from_slice(&std::fs::read(state.join("config.json")).unwrap()).unwrap()
    }

    /// The `fnr1` invite that `feanorfs pair` delivers to the other computer.
    fn pairing_invite(&self) -> String {
        let config = self.config();
        feanorfs_client::encode_invite(&WorkspaceInvite {
            server_url: config.server_url,
            workspace_id: config.workspace_id,
            server_token: config.server_password,
            encryption_key: config.encryption_password.unwrap(),
            tls_ca_pem: config.tls_ca_pem,
            hub_local: false,
            relay: config.relay,
            mesh: config.mesh,
            ignore_policy: None,
        })
        .unwrap()
    }

    /// Marks the hub as running on this machine, so commands connect to it
    /// directly instead of waiting for local name discovery to time out.
    fn is_on_hub_machine(&self, hub_data: &Path, port: u16) {
        let marker = self.home.join(".feanorfs/hub-data");
        std::fs::create_dir_all(marker.join("tls")).unwrap();
        std::fs::copy(
            hub_data.join("tls/ca-cert.pem"),
            marker.join("tls/ca-cert.pem"),
        )
        .unwrap();
        std::fs::write(marker.join("listen-port"), port.to_string()).unwrap();
    }

    fn write(&self, name: &str, content: &str) {
        std::fs::write(self.folder.join(name), content).unwrap();
    }

    fn read(&self, name: &str) -> String {
        std::fs::read_to_string(self.folder.join(name)).unwrap()
    }
}

async fn start_hub(
    data_dir: &Path,
    port: u16,
) -> (tokio::task::JoinHandle<anyhow::Result<()>>, String) {
    let mut options = ServeOptions {
        data_dir: data_dir.to_path_buf(),
        port,
        ..ServeOptions::default()
    };
    options.token = resolve_or_create_auth_token(data_dir, None, false).unwrap();
    let invite = HubInvite {
        server_url: format!("https://127.0.0.1:{port}"),
        server_token: options.token.clone(),
        tls_ca_pem: prepare_tls(&mut options).unwrap().unwrap().public_ca_pem,
        relay: None,
        mesh: None,
    };
    let api = ApiClient::new_with_tls(
        &invite.server_url,
        invite.server_token.as_deref(),
        invite.tls_ca_pem.as_deref(),
    )
    .unwrap();
    let hub = tokio::spawn(run_http_server(options));
    for _ in 0..200 {
        if api.get_workspaces().await.is_ok() {
            return (hub, encode_hub_invite(&invite).unwrap());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("hub did not become ready");
}

#[tokio::test(flavor = "multi_thread")]
async fn lost_computer_is_cut_off_and_the_others_keep_working() {
    let root = tempfile::tempdir().unwrap();
    let hub_data = root.path().join("hub");
    let port = std::net::TcpListener::bind(("127.0.0.1", 0))
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let (hub, hub_invite) = start_hub(&hub_data, port).await;

    let first = Computer::new(root.path(), "first");
    let second = Computer::new(root.path(), "second");
    let lost = Computer::new(root.path(), "lost");
    for computer in [&first, &second, &lost] {
        computer.is_on_hub_machine(&hub_data, port);
    }
    first.write("shared.txt", "shared");
    first.write("edited.txt", "original");
    first.write(".env", "TOKEN=old");
    first.start(&hub_invite);
    second.start(&first.pairing_invite());
    lost.start(&first.pairing_invite());
    assert_eq!(second.read(".env"), "TOKEN=old");
    assert_eq!(lost.read(".env"), "TOKEN=old");
    let stolen = lost.config();
    let old_key = stolen.encryption_password.clone().unwrap();

    // Work on the second computer that has not reached the hub yet.
    second.write("edited.txt", "unsynced edit");
    second.write("second-only.txt", "unsynced file");

    // Hub: stop, replace the CA and token, restart.
    hub.abort();
    let _ = hub.await;
    let bundle = root.path().join("hub-recovery.json");
    let mut rotated = Err(anyhow::anyhow!("rotation did not run"));
    for _ in 0..100 {
        rotated = feanorfs_server::rotate_hub_identity(
            &hub_data,
            &bundle,
            "lost computer passphrase",
            false,
        );
        if rotated.is_ok() {
            break;
        }
        // The aborted hub may still be releasing its runtime lock.
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    rotated.unwrap();
    let (hub, hub_invite) = start_hub(&hub_data, port).await;
    first.is_on_hub_machine(&hub_data, port);
    second.is_on_hub_machine(&hub_data, port);

    // The lost computer is locked out before anything else happens.
    assert!(!lost.run(&["sync", "--no-watch"], "").status.success());

    // First computer: trust the new hub identity, replace the key, resume.
    first.start(&hub_invite);
    let rekeyed = first.ok(&["migrate", "--rekey"], "");
    first.ok(&["start", "--no-watch"], "");
    let new = first.config();
    let new_key = new.encryption_password.clone().unwrap();
    assert_ne!(new_key, old_key);
    assert!(!rekeyed.contains(&new_key), "rekey printed the new key");
    first.write("after-rekey.txt", "published after the rekey");
    first.ok(&["sync", "--no-watch"], "");

    // Second computer: pair into the folder it already has.
    let joined = second.start(&first.pairing_invite());
    assert!(!joined.contains(&new_key), "join printed the new key");
    assert_eq!(second.config().encryption_password, new.encryption_password);
    assert_eq!(second.read("edited.txt"), "unsynced edit");
    assert_eq!(second.read("second-only.txt"), "unsynced file");
    assert_eq!(second.read("shared.txt"), "shared");
    assert_eq!(second.read("after-rekey.txt"), "published after the rekey");

    // The unsynced edit waits as an ordinary conflict; nothing else does.
    let conflicts = second.ok(&["conflicts", "list"], "");
    assert!(conflicts.contains("edited.txt"), "{conflicts}");
    assert!(!conflicts.contains("shared.txt"), "{conflicts}");
    second.ok(&["conflicts", "keep", "edited.txt", "--local"], "");
    second.ok(&["sync", "--no-watch"], "");
    first.ok(&["sync", "--no-watch"], "");
    assert_eq!(first.read("edited.txt"), "unsynced edit");
    assert_eq!(first.read("second-only.txt"), "unsynced file");

    // With everyone reconnected, replace the leaked secret.
    first.write(".env", "TOKEN=new");
    first.ok(&["sync", "--no-watch"], "");
    second.ok(&["sync", "--no-watch"], "");
    assert_eq!(second.read(".env"), "TOKEN=new");

    // The lost computer still cannot sync, and got nothing after the rekey.
    assert!(!lost.run(&["sync", "--no-watch"], "").status.success());
    assert_eq!(lost.read(".env"), "TOKEN=old");
    assert!(!lost.folder.join("after-rekey.txt").exists());

    // Its token fails even for a thief who accepts the replacement CA.
    let thief = ApiClient::new_with_tls(
        &new.server_url,
        stolen.server_password.as_deref(),
        new.tls_ca_pem.as_deref(),
    )
    .unwrap();
    assert!(thief.get_head(&new.workspace_id).await.is_err());

    // Its key opens nothing published since, even with full access to the hub.
    let api = ApiClient::new_with_tls(
        &new.server_url,
        new.server_password.as_deref(),
        new.tls_ca_pem.as_deref(),
    )
    .unwrap();
    let scratch = tempfile::tempdir().unwrap();
    let db = feanorfs_client::open_client_db(scratch.path())
        .await
        .unwrap();
    let head = api.get_head(&new.workspace_id).await.unwrap().unwrap();
    let view = SyncCtx::from_config(&api, &db, scratch.path(), &new).unwrap();
    let files = feanorfs_agent_core::SnapshotEngine::new(&view)
        .load_files(&head)
        .await
        .unwrap();
    assert_eq!(files.len(), 5);
    for file in files.values() {
        let sealed = api.download_file(&file.hash).await.unwrap();
        let open =
            |key: &str| unpack_bytes_with_policy(&sealed, key, &file.path, LegacyPolicy::Reject);
        assert!(open(&new_key).is_ok(), "{}", file.path);
        assert!(open(&old_key).is_err(), "{}", file.path);
    }
    let old_scratch = tempfile::tempdir().unwrap();
    let old_db = feanorfs_client::open_client_db(old_scratch.path())
        .await
        .unwrap();
    let old_config = Config {
        encryption_password: Some(old_key),
        ..new
    };
    let old_view = SyncCtx::from_config(&api, &old_db, old_scratch.path(), &old_config).unwrap();
    assert!(feanorfs_agent_core::SnapshotEngine::new(&old_view)
        .load_files(&head)
        .await
        .is_err());

    hub.abort();
}
