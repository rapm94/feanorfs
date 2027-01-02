use axum::{
    extract::{Query, State},
    http::{HeaderMap, StatusCode},
    Json,
};
use feanorfs_common::hub_contract::{is_supported_format_version, ManifestWriteOutcome};
use feanorfs_common::{canonical_manifest_hashes, is_valid_hash};

use super::guards::{ensure_client_format, ensure_migration_access};
use super::{AppState, FormatQuery, HeadQuery, ManifestQuery};

pub(super) async fn handle_manifest(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<ManifestQuery>,
    body: axum::body::Bytes,
) -> Result<StatusCode, (StatusCode, String)> {
    let _publication_guard = state.publication_lock.read().await;
    ensure_client_format(&state, &query.workspace_id, &headers)
        .await
        .map_err(|status| (status, String::new()))?;
    ensure_migration_access(&state, &query.workspace_id, &headers)
        .await
        .map_err(|status| (status, String::new()))?;
    if body.len() > crate::MAX_MANIFEST_BYTES {
        return Err((StatusCode::PAYLOAD_TOO_LARGE, String::new()));
    }
    let manifest = std::str::from_utf8(&body)
        .map_err(|_| (StatusCode::BAD_REQUEST, "manifest is not UTF-8".to_string()))?;
    let hashes = canonical_manifest_hashes(&query.snapshot_id, manifest)
        .map_err(|_| (StatusCode::BAD_REQUEST, "invalid manifest".to_string()))?;
    // One blocking hop for the whole closure instead of one async hop per hash.
    let blobs_dir = state.storage_dir.join("blobs");
    let (hashes, missing) = tokio::task::spawn_blocking(move || {
        for (index, hash) in hashes.iter().enumerate() {
            if !blobs_dir.join(hash).try_exists()? {
                return Ok::<_, std::io::Error>((hashes, Some(index)));
            }
        }
        Ok((hashes, None))
    })
    .await
    .map_err(|error| {
        tracing::error!(?error, "manifest blob existence task failed");
        (StatusCode::INTERNAL_SERVER_ERROR, String::new())
    })?
    .map_err(|error| {
        tracing::error!(?error, "failed to check manifest blob existence");
        (StatusCode::INTERNAL_SERVER_ERROR, String::new())
    })?;
    if let Some(index) = missing {
        return Err((
            StatusCode::PRECONDITION_FAILED,
            format!("manifest references missing blob {}", hashes[index]),
        ));
    }
    let stored = state
        .db
        .store_canonical_manifest(&query.workspace_id, &query.snapshot_id, &hashes)
        .await
        .map_err(manifest_storage_error)?;
    match stored {
        ManifestWriteOutcome::Stored | ManifestWriteOutcome::Unchanged => Ok(StatusCode::OK),
        ManifestWriteOutcome::Conflict => Err((
            StatusCode::BAD_REQUEST,
            "snapshot manifest is immutable".to_string(),
        )),
        ManifestWriteOutcome::Capacity => Err((
            StatusCode::INSUFFICIENT_STORAGE,
            "snapshot list storage is full until the hub's next garbage collection".to_string(),
        )),
    }
}

/// Only immutable uploads are safe to retry. Preserve permanent storage
/// failures and never infer the outcome of a head CAS from a busy database.
fn manifest_storage_error(error: anyhow::Error) -> (StatusCode, String) {
    let busy = match error.downcast_ref::<sqlx::Error>() {
        Some(sqlx::Error::PoolTimedOut) => true,
        Some(sqlx::Error::Database(db)) => db
            .code()
            .and_then(|code| code.parse::<u32>().ok())
            // The low byte is the primary SQLITE_BUSY or SQLITE_LOCKED code.
            .is_some_and(|code| matches!(code & 0xff, 5 | 6)),
        _ => false,
    };
    if busy {
        tracing::warn!("manifest storage is busy");
        (StatusCode::SERVICE_UNAVAILABLE, String::new())
    } else {
        tracing::error!(?error, "failed to store snapshot reachability manifest");
        (StatusCode::INTERNAL_SERVER_ERROR, String::new())
    }
}

pub(super) async fn handle_set_format(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<FormatQuery>,
) -> Result<StatusCode, (StatusCode, String)> {
    let guard = state.publication_lock.read().await;
    ensure_client_format(&state, &query.workspace_id, &headers)
        .await
        .map_err(|status| (status, String::new()))?;
    ensure_migration_access(&state, &query.workspace_id, &headers)
        .await
        .map_err(|status| (status, String::new()))?;
    if !is_supported_format_version(query.format_version) {
        return Err((
            StatusCode::BAD_REQUEST,
            "only format version 3 is accepted".to_string(),
        ));
    }
    // Re-stamping an already stamped workspace is a no-op, so read the marker
    // under the shared lock instead of stalling every publisher behind an
    // exclusive one. A pending migration fence keeps the write path: stamping
    // again is what releases it atomically.
    let current = state
        .db
        .workspace_format(&query.workspace_id)
        .await
        .map_err(|error| {
            tracing::error!(?error, "failed to read workspace format");
            (StatusCode::INTERNAL_SERVER_ERROR, String::new())
        })?;
    let fenced = state
        .db
        .migration_token(&query.workspace_id)
        .await
        .map_err(|error| {
            tracing::error!(?error, "failed to read workspace migration fence");
            (StatusCode::INTERNAL_SERVER_ERROR, String::new())
        })?
        .is_some();
    if current == query.format_version && !fenced {
        return Ok(StatusCode::OK);
    }
    drop(guard);
    let _write_guard = state.publication_lock.write().await;
    // Re-run admission after the upgrade: the format or migration fence may
    // have changed while only the shared lock was held.
    ensure_client_format(&state, &query.workspace_id, &headers)
        .await
        .map_err(|status| (status, String::new()))?;
    ensure_migration_access(&state, &query.workspace_id, &headers)
        .await
        .map_err(|status| (status, String::new()))?;
    state
        .db
        .set_workspace_format(&query.workspace_id, query.format_version)
        .await
        .map_err(|error| {
            tracing::error!(?error, "failed to set workspace format");
            (StatusCode::INTERNAL_SERVER_ERROR, String::new())
        })?;
    Ok(StatusCode::OK)
}

pub(super) async fn handle_begin_migration(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HeadQuery>,
) -> Result<StatusCode, (StatusCode, String)> {
    let _publication_guard = state.publication_lock.write().await;
    ensure_client_format(&state, &query.workspace_id, &headers)
        .await
        .map_err(|status| (status, String::new()))?;
    let token = headers
        .get("x-feanorfs-migration")
        .and_then(|value| value.to_str().ok())
        .filter(|token| is_valid_hash(token))
        .ok_or((
            StatusCode::BAD_REQUEST,
            "missing or invalid migration token".to_string(),
        ))?;
    match state.db.begin_migration(&query.workspace_id, token).await {
        Ok(feanorfs_common::hub_contract::MigrationWriteOutcome::Acquired) => Ok(StatusCode::OK),
        Ok(feanorfs_common::hub_contract::MigrationWriteOutcome::LockedByOther) => Err((
            StatusCode::LOCKED,
            "workspace migration is already locked".to_string(),
        )),
        Err(error) => {
            tracing::error!(?error, "failed to begin workspace migration");
            Err((StatusCode::INTERNAL_SERVER_ERROR, String::new()))
        }
    }
}

pub(super) async fn handle_get_format(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HeadQuery>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    ensure_client_format(&state, &query.workspace_id, &headers).await?;
    let format_version = state
        .db
        .workspace_format(&query.workspace_id)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(Json(
        serde_json::json!({ "format_version": format_version }),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::{sqlite::SqliteConnectOptions, Connection as _, SqliteConnection};
    use std::time::Duration;

    #[tokio::test]
    async fn only_transient_manifest_storage_errors_request_a_retry() {
        let temp = tempfile::tempdir().unwrap();
        let options = SqliteConnectOptions::new()
            .filename(temp.path().join("busy.sqlite"))
            .create_if_missing(true)
            .busy_timeout(Duration::ZERO);
        let mut owner = SqliteConnection::connect_with(&options).await.unwrap();
        let mut other = SqliteConnection::connect_with(&options).await.unwrap();
        let transaction = owner.begin_with("BEGIN IMMEDIATE").await.unwrap();
        let busy = sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut other)
            .await
            .unwrap_err();
        assert_eq!(
            manifest_storage_error(busy.into()).0,
            StatusCode::SERVICE_UNAVAILABLE
        );
        transaction.rollback().await.unwrap();
        let permanent = sqlx::query("INSERT INTO nonexistent VALUES (1)")
            .execute(&mut other)
            .await
            .unwrap_err();
        assert_eq!(
            manifest_storage_error(permanent.into()).0,
            StatusCode::INTERNAL_SERVER_ERROR
        );
        assert_eq!(
            manifest_storage_error(sqlx::Error::PoolTimedOut.into()).0,
            StatusCode::SERVICE_UNAVAILABLE
        );
    }
}
