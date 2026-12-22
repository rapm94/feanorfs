//! End-to-end mesh evidence: a signed capability's LAN candidate must win
//! through the real production endpoint selection and record attempt stats.

feanorfs_test_support::isolate_test_process!();

use feanorfs_client::Config;
use feanorfs_common::{MeshCandidate, MeshCandidateKind, MeshConfig, MeshTransport};
use std::net::SocketAddr;

const TOKEN: &str = "mesh-evidence-token";

/// Both tests read the process-wide mesh state, so they take turns.
static MESH_STATE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn mesh_state() -> feanorfs_agent_core::mesh::MeshState {
    feanorfs_agent_core::mesh::MeshStateStore::open(
        &feanorfs_agent_core::global_state_root().unwrap(),
    )
    .unwrap()
    .snapshot()
    .unwrap()
}

/// Serves a private TLS hub on every interface and returns its port and CA.
async fn spawn_hub(data_dir: &std::path::Path, lan: std::net::IpAddr) -> (u16, String) {
    let listener = std::net::TcpListener::bind((std::net::Ipv4Addr::UNSPECIFIED, 0)).unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);

    let mut options = feanorfs_server::ServeOptions {
        data_dir: data_dir.to_path_buf(),
        port,
        token: Some(TOKEN.into()),
        ..feanorfs_server::ServeOptions::default()
    };
    let identity = feanorfs_server::prepare_tls(&mut options).unwrap().unwrap();
    let ca = identity.public_ca_pem.unwrap();
    let server = tokio::spawn(feanorfs_server::run_http_server(options));

    let url = format!("https://{lan}:{port}");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while std::time::Instant::now() < deadline {
        if server.is_finished() {
            panic!("evidence hub stopped before readiness");
        }
        let api =
            feanorfs_agent_core::ApiClient::new_with_tls(&url, Some(TOKEN), Some(&ca)).unwrap();
        if api.get_workspaces().await.is_ok() {
            return (port, ca);
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    panic!("TLS hub did not become ready on {url}");
}

fn lan_ipv4() -> Option<std::net::IpAddr> {
    if_addrs::get_if_addrs()
        .ok()?
        .into_iter()
        .find_map(|interface| match interface.ip() {
            std::net::IpAddr::V4(address)
                if !address.is_loopback() && !address.is_unspecified() =>
            {
                Some(std::net::IpAddr::V4(address))
            }
            _ => None,
        })
}

#[tokio::test]
async fn capability_lan_candidate_reaches_the_hub_and_records_stats() {
    let Some(lan) = lan_ipv4() else {
        panic!("this evidence test requires one non-loopback IPv4 interface");
    };

    let _turn = MESH_STATE.lock().await;
    let data = tempfile::tempdir().unwrap();
    let (port, ca) = spawn_hub(data.path(), lan).await;
    let url = format!("https://{lan}:{port}");

    // The hub advertises itself exactly like the automatic private hub does:
    // signed node id plus its bounded LAN/Direct interface candidates.
    let host_identity = feanorfs_agent_core::mesh::MachineIdentity::load_or_create().unwrap();
    let advertised = SocketAddr::new(lan, port);
    let mesh = MeshConfig::new(
        host_identity.node_id(),
        vec![MeshCandidate::new(MeshTransport::Tcp, MeshCandidateKind::Lan, advertised).unwrap()],
    )
    .unwrap();

    let workspace = tempfile::tempdir().unwrap();
    let config = Config {
        // The leaf SAN carries every interface IP, so this URL is valid; the
        // capability candidate must still WIN selection before any resolver.
        server_url: url.clone(),
        workspace_id: "fsw1-meshevidence0000000000000000".into(),
        encryption_password: Some("a".repeat(64)),
        server_password: Some(TOKEN.into()),
        tls_ca_pem: Some(ca),
        format_version: 3,
        hub_local: false,
        relay: None,
        mesh: Some(mesh),
    };
    feanorfs_client::save_config(workspace.path(), &config).unwrap();

    // The configured URL cannot resolve, so ONLY the capability's direct
    // candidate can connect. Public selection must return an authenticated client.
    let api = feanorfs_client::open_api_client(workspace.path(), &config)
        .await
        .unwrap();
    assert!(api.get_workspaces().await.is_ok());

    let state = mesh_state();
    assert!(
        state.tcp().successes() >= 1,
        "the winning direct dial must be recorded in mesh attempt stats"
    );
    let last = state.last_path().expect("winning path cached");
    assert_eq!(last.candidate().address(), advertised);
}

/// The hub got a new address, so the saved one no longer answers. The first
/// open falls back and must repair the saved address, so the next open wins the
/// direct race instead of waiting for the dead address again.
#[tokio::test]
async fn outdated_lan_candidate_is_replaced_after_an_authenticated_fallback() {
    let lan = lan_ipv4().expect("this evidence test requires one non-loopback IPv4 interface");
    let _turn = MESH_STATE.lock().await;
    let data_dir = feanorfs_agent_core::global_state_root()
        .unwrap()
        .join("hub-data");
    std::fs::create_dir_all(&data_dir).unwrap();
    let (port, ca) = spawn_hub(&data_dir, lan).await;
    std::fs::write(data_dir.join("listen-port"), port.to_string()).unwrap();

    // TEST-NET-1 never routes to a hub.
    let outdated: SocketAddr = format!("192.0.2.1:{port}").parse().unwrap();
    let stable_url = format!("https://{}:{port}", feanorfs_common::hub_mdns_hostname(&ca));
    // The saved URL is either the hub's stable name or the outdated address.
    for server_url in [stable_url, format!("https://{outdated}")] {
        assert_outdated_candidate_is_repaired(server_url, &ca, lan, outdated).await;
    }
}

async fn assert_outdated_candidate_is_repaired(
    server_url: String,
    ca: &str,
    lan: std::net::IpAddr,
    outdated: SocketAddr,
) {
    let workspace = tempfile::tempdir().unwrap();
    let config = Config {
        server_url,
        workspace_id: "fsw1-meshoutdated0000000000000000".into(),
        encryption_password: Some("a".repeat(64)),
        server_password: Some(TOKEN.into()),
        tls_ca_pem: Some(ca.to_string()),
        format_version: 3,
        hub_local: false,
        relay: None,
        mesh: Some(
            MeshConfig::new(
                feanorfs_common::NodeId::from_public_key([7_u8; 32]),
                vec![
                    MeshCandidate::new(MeshTransport::Tcp, MeshCandidateKind::Lan, outdated)
                        .unwrap(),
                ],
            )
            .unwrap(),
        ),
    };
    feanorfs_client::save_config(workspace.path(), &config).unwrap();

    let before = mesh_state().tcp().successes();
    feanorfs_client::open_api_client(workspace.path(), &config)
        .await
        .unwrap();
    assert_eq!(mesh_state().tcp().successes(), before);

    let repaired = feanorfs_client::load_config(workspace.path()).unwrap();
    let addresses = repaired
        .mesh
        .as_ref()
        .unwrap()
        .candidates()
        .iter()
        .map(MeshCandidate::address)
        .collect::<Vec<_>>();
    assert!(!addresses.contains(&outdated));
    assert!(addresses.contains(&SocketAddr::new(lan, outdated.port())));

    feanorfs_client::open_api_client(workspace.path(), &repaired)
        .await
        .unwrap();
    let state = mesh_state();
    assert_eq!(state.tcp().successes(), before + 1);
    assert_eq!(state.tcp().consecutive_failures(), 0);
}
