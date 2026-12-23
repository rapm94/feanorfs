use axum::extract::ws::WebSocketUpgrade;
use axum::extract::{ConnectInfo, Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{oneshot, Mutex};

use super::relay_common::{
    relay, valid_lower_hex, wait_for_peer, AdmittedSocket, ForwardPolicy, PeerWaitPolicy,
    RelayAdmission,
};
use super::AppState;

const SESSION_HEX_BYTES: usize = 16;
const SESSION_HEX_LEN: usize = SESSION_HEX_BYTES * 2;
const MAX_PENDING_OFFERS: usize = 1024;
const MAX_RELAY_CONNECTIONS: usize = 4096;
const MAX_SOCKETS_PER_SOURCE: usize = 8;
const MAX_FRAME_BYTES: usize = 16 * 1024;
const MAX_RELAYED_FRAMES: usize = 8;
const SESSION_TTL: Duration = Duration::from_secs(15 * 60);
const EXCHANGE_TIMEOUT: Duration = Duration::from_secs(30);
const SOCKET_WRITE_TIMEOUT: Duration = Duration::from_secs(5);

// Peer wait policy: an offer waits up to SESSION_TTL (15 min) for its join,
// and each Ping heartbeat must be answered within SOCKET_WRITE_TIMEOUT (5 s).
const PAIR_PEER_WAIT: PeerWaitPolicy = PeerWaitPolicy {
    expiry: SESSION_TTL,
    heartbeat_write_timeout: SOCKET_WRITE_TIMEOUT,
};

// Forwarding policy: at most MAX_RELAYED_FRAMES (8) PAKE handshake frames
// total across both directions (heartbeats included), each message at most
// MAX_FRAME_BYTES (16 KiB), no idle timeout (the relay is additionally bounded
// by EXCHANGE_TIMEOUT (30 s) at the call site), and writes bounded by
// SOCKET_WRITE_TIMEOUT (5 s).
const PAIR_FORWARD: ForwardPolicy = ForwardPolicy {
    max_frames: Some(MAX_RELAYED_FRAMES),
    max_bytes: None,
    max_message_bytes: MAX_FRAME_BYTES,
    idle_timeout: None,
    write_timeout: SOCKET_WRITE_TIMEOUT,
};

#[derive(Clone)]
pub(crate) struct PairRelayState {
    pending: Arc<Mutex<HashMap<String, PendingOffer>>>,
    admission: RelayAdmission,
}

impl Default for PairRelayState {
    fn default() -> Self {
        Self {
            pending: Arc::new(Mutex::new(HashMap::new())),
            admission: RelayAdmission::new(
                MAX_RELAY_CONNECTIONS,
                MAX_SOCKETS_PER_SOURCE,
                MAX_FRAME_BYTES,
            ),
        }
    }
}

struct PendingOffer {
    created_at: Instant,
    join: oneshot::Sender<AdmittedSocket>,
}

pub(crate) async fn handle_pair_relay(
    Path((session, role)): Path<(String, String)>,
    State(state): State<AppState>,
    connect: Option<axum::Extension<ConnectInfo<std::net::SocketAddr>>>,
    headers: HeaderMap,
    upgrade: WebSocketUpgrade,
) -> Response {
    if !valid_session_id(&session) {
        return StatusCode::BAD_REQUEST.into_response();
    }
    if !matches!(role.as_str(), "offer" | "join") {
        return StatusCode::NOT_FOUND.into_response();
    }
    let relay = state.pair_relay.clone();
    let admission = relay.admission.clone();
    admission.upgrade(connect, &headers, upgrade, move |admitted| async move {
        if role == "offer" {
            relay.offer(session, admitted).await;
        } else {
            relay.join(session, admitted).await;
        }
    })
}

impl PairRelayState {
    async fn offer(&self, session: String, mut admitted: AdmittedSocket) {
        let socket = &mut admitted.socket;
        let (join, joined) = oneshot::channel();
        {
            let mut pending = self.pending.lock().await;
            prune_expired(&mut pending);
            if pending.len() >= MAX_PENDING_OFFERS || pending.contains_key(&session) {
                return;
            }
            pending.insert(
                session.clone(),
                PendingOffer {
                    created_at: Instant::now(),
                    join,
                },
            );
        }

        let mut peer = match wait_for_peer(socket, joined, PAIR_PEER_WAIT).await {
            Some(peer) => peer,
            None => {
                self.pending.lock().await.remove(&session);
                return;
            }
        };

        let _ = tokio::time::timeout(
            EXCHANGE_TIMEOUT,
            relay(&mut admitted.socket, &mut peer.socket, PAIR_FORWARD),
        )
        .await;
    }

    async fn join(&self, session: String, admitted: AdmittedSocket) {
        let offer = {
            let mut pending = self.pending.lock().await;
            prune_expired(&mut pending);
            pending.remove(&session)
        };
        let Some(offer) = offer else {
            return;
        };
        let _ = offer.join.send(admitted);
    }
}

fn prune_expired(pending: &mut HashMap<String, PendingOffer>) {
    pending.retain(|_, offer| offer.created_at.elapsed() < SESSION_TTL && !offer.join.is_closed());
}

fn valid_session_id(session: &str) -> bool {
    valid_lower_hex(session, SESSION_HEX_LEN)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relay_session_ids_are_128_bit_lowercase_hex() {
        assert!(valid_session_id("0123456789abcdef0123456789abcdef"));
        assert!(!valid_session_id("0123456789ABCDEF0123456789ABCDEF"));
        assert!(!valid_session_id("0123456789abcdef"));
        assert!(!valid_session_id("../../../../../../../../etc/passwd"));
    }

    #[test]
    fn relay_connection_admission_is_globally_bounded() {
        let relay = PairRelayState::default();
        let permits = (0..MAX_RELAY_CONNECTIONS)
            .map(|_| {
                relay
                    .admission
                    .connections
                    .clone()
                    .try_acquire_owned()
                    .unwrap()
            })
            .collect::<Vec<_>>();
        assert!(relay
            .admission
            .connections
            .clone()
            .try_acquire_owned()
            .is_err());
        drop(permits);
        assert_eq!(
            relay.admission.connections.available_permits(),
            MAX_RELAY_CONNECTIONS
        );
    }

    #[tokio::test]
    async fn expired_and_closed_offers_are_pruned() {
        let (open, _receiver) = oneshot::channel();
        let (closed, receiver) = oneshot::channel();
        drop(receiver);
        let mut pending = HashMap::from([
            (
                "open".into(),
                PendingOffer {
                    created_at: Instant::now(),
                    join: open,
                },
            ),
            (
                "closed".into(),
                PendingOffer {
                    created_at: Instant::now(),
                    join: closed,
                },
            ),
        ]);

        prune_expired(&mut pending);
        assert!(pending.contains_key("open"));
        assert!(!pending.contains_key("closed"));
    }
}
