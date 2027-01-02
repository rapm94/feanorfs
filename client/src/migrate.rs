use crate::api::ApiClient;
use crate::commands::do_pull_only_with_config;
use crate::local::{load_config, save_config, validate_e2ee_key, ClientDb, Config};
use anyhow::{Context, Result};
use feanorfs_common::LegacyPolicy;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::Path;

const JOURNAL_PATH: &str = "migration-v3.json";
const NEW_KEY_HINT: &str = "This folder has a new encryption key. Run `feanorfs start` here, then `feanorfs pair` once for each other computer, and export a new recovery kit.";

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum MigrationPhase {
    Pulling,
    Resealing,
    Resealed,
    HeadPublished,
    Stamped,
}

#[derive(Deserialize, Serialize)]
struct MigrationJournal {
    workspace_id: String,
    old_key: String,
    target_key: String,
    fence_token: String,
    phase: MigrationPhase,
    resealed: u32,
    /// Present only after synchronization, even when the captured head is absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    publication: Option<MigrationPublication>,
}

#[derive(Deserialize, Serialize)]
struct MigrationPublication {
    source_head: Option<String>,
    candidate_id: Option<String>,
}

/// Migrates one legacy workspace to encrypted format-v3 snapshots.
pub async fn migrate_workspace(base: &Path, rekey: bool) -> Result<()> {
    #[cfg(feature = "serve")]
    crate::migrate_sqlite::migrate_workspace_stores(base).await?;

    let mut config = load_config(base)?;
    if config.format_version >= 3 {
        if let Some(journal) = load_journal(base).await? {
            anyhow::ensure!(
                journal.workspace_id == config.workspace_id,
                "migration journal belongs to another workspace"
            );
            // A crash after saving the final config can leave only cleanup.
            // Never remove a journal while it still owns an uncommitted key.
            if matches!(journal.phase, MigrationPhase::Stamped)
                && config.encryption_password.as_deref() == Some(journal.target_key.as_str())
            {
                remove_journal(base).await?;
                println!("Migration finalization complete. Workspace is format v3.");
                return Ok(());
            }
            anyhow::ensure!(
                rekey,
                "an unfinished migration journal remains; resume with 'feanorfs migrate --rekey' before continuing"
            );
        }
        if rekey {
            return rekey_format_v3(base, config).await;
        }
        println!("Workspace is already format v3.");
        return Ok(());
    }
    let db = crate::open_client_db(base).await?;
    let api = crate::open_api_client(base, &config).await?;
    // Preserve a CA-verified endpoint migration performed while opening the
    // client before later format/key updates write this configuration.
    config = load_config(base)?;
    let existing = load_journal(base).await?;
    if existing.is_none() && api.workspace_format(&config.workspace_id).await? >= 3 {
        let mut resumed = config.clone();
        resumed.format_version = 3;
        do_pull_only_with_config(&api, &db, base, &resumed, false).await?;
        api.set_workspace_format(&resumed.workspace_id, 3).await?;
        db.drop_legacy_snapshot_tables().await?;
        save_config(base, &resumed)?;
        println!("Migration complete. This client now uses format v3.");
        return Ok(());
    }

    let mut journal = match existing {
        Some(journal) => {
            anyhow::ensure!(
                journal.workspace_id == config.workspace_id,
                "migration journal belongs to another workspace"
            );
            journal
        }
        None => {
            let old_key = config
                .encryption_password
                .clone()
                .context("no encryption key configured")?;
            let target_key = if rekey {
                feanorfs_common::generate_password()?
            } else {
                old_key.clone()
            };
            if rekey {
                validate_e2ee_key(&target_key, 3)?;
            }
            let journal = MigrationJournal {
                workspace_id: config.workspace_id.clone(),
                old_key,
                target_key,
                fence_token: feanorfs_common::generate_password()?,
                phase: MigrationPhase::Pulling,
                resealed: 0,
                publication: None,
            };
            write_journal(base, &journal).await?;
            journal
        }
    };
    if journal.target_key != journal.old_key {
        ensure_old_key_unused(base).await?;
    }
    let api = crate::open_api_client(base, &config)
        .await?
        .with_migration_token(journal.fence_token.clone());
    if !matches!(journal.phase, MigrationPhase::Stamped) {
        api.begin_migration(&config.workspace_id).await?;
    }

    if matches!(journal.phase, MigrationPhase::Pulling) {
        println!("Pulling latest from mirror...");
        let mut source = config.clone();
        source.encryption_password = Some(journal.old_key.clone());
        do_pull_only_with_config(&api, &db, base, &source, false).await?;
        ensure_hydrated(&db).await?;
        journal.publication = Some(MigrationPublication {
            source_head: api.get_head(&config.workspace_id).await?,
            candidate_id: None,
        });
        journal.phase = MigrationPhase::Resealing;
        write_journal(base, &journal).await?;
    }

    let mut target = config.clone();
    target.encryption_password = Some(journal.target_key.clone());
    target.format_version = 2;
    if matches!(journal.phase, MigrationPhase::Resealing) {
        anyhow::ensure!(
            journal.publication.is_some(),
            "older migration journal lacks a source-head binding; preserving recovery state for manual recovery"
        );
        let entries = db.get_cache_entries().await?;
        journal.resealed = 0;
        for (path, entry) in entries {
            if entry.deleted_at.is_none() {
                db.delete_cache_entry(&path).await?;
                journal.resealed += 1;
            }
        }
        println!("Pushing re-sealed blobs...");
        reseal_files(&api, &db, base, &target).await?;
        migration_failpoint(base, "after_reseal_upload").await?;
        journal.phase = MigrationPhase::Resealed;
        write_journal(base, &journal).await?;
    }

    if matches!(journal.phase, MigrationPhase::Resealed) {
        let ctx = feanorfs_agent_core::SyncCtx::from_config(&api, &db, base, &target)?;
        let files = feanorfs_agent_core::conflicts::load_server_view(&ctx).await?;
        let snapshots = feanorfs_agent_core::SnapshotEngine::new(&ctx);
        if journal.target_key == journal.old_key {
            snapshots.publish_server_view(&files, "migrate").await?;
        } else {
            publish_journaled_rekey(base, &mut journal, &snapshots, &files).await?;
        }
        journal.phase = MigrationPhase::HeadPublished;
        write_journal(base, &journal).await?;
    }

    if matches!(journal.phase, MigrationPhase::HeadPublished) {
        if journal.target_key != journal.old_key {
            clear_snapshot_refs(base).await?;
        }
        api.set_workspace_format(&config.workspace_id, 3).await?;
        journal.phase = MigrationPhase::Stamped;
        write_journal(base, &journal).await?;
    }

    migration_failpoint(base, "after_format_stamp").await?;
    db.drop_legacy_snapshot_tables().await?;
    config.encryption_password = Some(journal.target_key.clone());
    config.format_version = 3;
    save_config(base, &config)?;
    remove_journal(base).await?;

    if journal.target_key != journal.old_key {
        println!("{NEW_KEY_HINT}");
    }
    println!(
        "Migration complete. Workspace is now format v3. Re-sealed {} file(s).",
        journal.resealed
    );
    Ok(())
}

async fn rekey_format_v3(base: &Path, mut config: Config) -> Result<()> {
    ensure_old_key_unused(base).await?;
    let db = crate::open_client_db(base).await?;
    let api = crate::open_api_client(base, &config).await?;
    // Opening the endpoint can authenticate and persist a DHCP-resilient URL.
    config = load_config(base)?;

    let mut journal = match load_journal(base).await? {
        Some(journal) => {
            anyhow::ensure!(
                journal.workspace_id == config.workspace_id,
                "migration journal belongs to another workspace"
            );
            anyhow::ensure!(
                journal.target_key != journal.old_key,
                "format-v3 rekey journal does not contain a new encryption key"
            );
            journal
        }
        None => {
            let old_key = config
                .encryption_password
                .clone()
                .context("no encryption key configured")?;
            let target_key = feanorfs_common::generate_password()?;
            validate_e2ee_key(&target_key, 3)?;
            let journal = MigrationJournal {
                workspace_id: config.workspace_id.clone(),
                old_key,
                target_key,
                fence_token: feanorfs_common::generate_password()?,
                phase: MigrationPhase::Pulling,
                resealed: 0,
                publication: None,
            };
            write_journal(base, &journal).await?;
            journal
        }
    };

    let api = api.with_migration_token(journal.fence_token.clone());
    if !matches!(journal.phase, MigrationPhase::Stamped) {
        api.begin_migration(&config.workspace_id).await?;
    }

    if matches!(journal.phase, MigrationPhase::Pulling) {
        println!("Synchronizing latest workspace state...");
        let mut source = config.clone();
        source.encryption_password = Some(journal.old_key.clone());
        crate::commands::do_sync(
            &api,
            &db,
            base,
            &source.workspace_id,
            source.encryption_password.as_deref(),
            false,
        )
        .await?;
        anyhow::ensure!(
            db.list_pending_conflict_paths().await?.is_empty(),
            "resolve workspace conflicts before rekeying"
        );
        ensure_hydrated(&db).await?;
        journal.publication = Some(MigrationPublication {
            source_head: api.get_head(&config.workspace_id).await?,
            candidate_id: None,
        });
        journal.phase = MigrationPhase::Resealing;
        write_journal(base, &journal).await?;
    }

    let mut target = config.clone();
    target.encryption_password = Some(journal.target_key.clone());
    if matches!(journal.phase, MigrationPhase::Resealing) {
        anyhow::ensure!(
            journal.publication.is_some(),
            "older migration journal lacks a source-head binding; preserving recovery state for manual recovery"
        );
        let entries = db.get_cache_entries().await?;
        journal.resealed = 0;
        for (path, entry) in entries {
            if entry.deleted_at.is_none() {
                db.delete_cache_entry(&path).await?;
                journal.resealed += 1;
            }
        }
        println!("Pushing re-sealed blobs...");
        reseal_v3_files(&api, &db, base, &target).await?;
        migration_failpoint(base, "after_reseal_upload").await?;
        journal.phase = MigrationPhase::Resealed;
        write_journal(base, &journal).await?;
    }

    if matches!(journal.phase, MigrationPhase::Resealed) {
        let files = scan_rekeyed_view(&db, base, &target).await?;
        let ctx = feanorfs_agent_core::SyncCtx::from_config(&api, &db, base, &target)?;
        let snapshots = feanorfs_agent_core::SnapshotEngine::new(&ctx);
        publish_journaled_rekey(base, &mut journal, &snapshots, &files).await?;
        journal.phase = MigrationPhase::HeadPublished;
        write_journal(base, &journal).await?;
    }

    if matches!(journal.phase, MigrationPhase::HeadPublished) {
        clear_snapshot_refs(base).await?;
        // Setting the existing format marker also atomically releases the migration fence.
        api.set_workspace_format(&config.workspace_id, 3).await?;
        journal.phase = MigrationPhase::Stamped;
        write_journal(base, &journal).await?;
    }

    migration_failpoint(base, "after_format_stamp").await?;
    db.drop_legacy_snapshot_tables().await?;
    config.encryption_password = Some(journal.target_key.clone());
    save_config(base, &config)?;
    remove_journal(base).await?;

    println!("{NEW_KEY_HINT}");
    println!(
        "Rekey complete. Workspace remains format v3. Re-sealed {} file(s).",
        journal.resealed
    );
    Ok(())
}

async fn publish_journaled_rekey(
    base: &Path,
    journal: &mut MigrationJournal,
    snapshots: &feanorfs_agent_core::SnapshotEngine<'_, '_>,
    files: &HashMap<String, feanorfs_common::FileState>,
) -> Result<()> {
    let publication = journal.publication.as_ref().context(
        "older migration journal lacks a source-head binding; preserving recovery state for manual recovery",
    )?;
    if publication.candidate_id.is_none() {
        let id = snapshots.prepare_rekeyed_view(files, "migrate").await?;
        journal.publication.as_mut().unwrap().candidate_id = Some(id);
        write_journal(base, journal).await?;
        migration_failpoint(base, "before_head_publish").await?;
    }
    let publication = journal.publication.as_ref().unwrap();
    snapshots
        .publish_prepared_rekeyed_view(
            publication.source_head.as_deref(),
            publication.candidate_id.as_deref().unwrap(),
        )
        .await?;
    migration_failpoint(base, "after_head_publish").await?;
    Ok(())
}

async fn ensure_hydrated(db: &ClientDb) -> Result<()> {
    let entries = db.get_cache_entries().await?;
    let dehydrated: Vec<_> = entries
        .into_iter()
        .filter(|(_, entry)| !entry.hydrated && entry.deleted_at.is_none())
        .map(|(path, _)| path)
        .collect();
    anyhow::ensure!(
        dehydrated.is_empty(),
        "cannot migrate with unhydrated placeholders; hydrate: {}",
        dehydrated.join(", ")
    );
    Ok(())
}

async fn reseal_files(api: &ApiClient, db: &ClientDb, base: &Path, config: &Config) -> Result<()> {
    let password = config
        .encryption_password
        .as_deref()
        .context("no migration target key")?;
    let files = crate::local::scan_local_directory(base, db, Some(password)).await?;
    let read_root = feanorfs_agent_core::workspace_read::WorkspaceReadRoot::open(base)?;
    for state in files.values().filter(|state| !state.deleted) {
        let (content, _) = read_root
            .read_regular_stable(
                &state.path,
                feanorfs_agent_core::large_file::LEGACY_SINGLE_BLOB_LIMIT_BYTES,
            )
            .await?;
        let packed = feanorfs_common::pack_bytes(&content, password, &state.path)?;
        anyhow::ensure!(
            feanorfs_common::hash_bytes(&packed) == state.hash,
            "worktree changed during migration: {}",
            state.path
        );
        api.upload_file(&config.workspace_id, state, packed).await?;
    }
    Ok(())
}

async fn scan_rekeyed_view(
    db: &ClientDb,
    base: &Path,
    config: &Config,
) -> Result<HashMap<String, feanorfs_common::FileState>> {
    let password = config
        .encryption_password
        .as_deref()
        .context("no migration target key")?;
    crate::local::scan_local_directory(base, db, Some(password)).await
}

async fn reseal_v3_files(
    api: &ApiClient,
    db: &ClientDb,
    base: &Path,
    config: &Config,
) -> Result<()> {
    let files = scan_rekeyed_view(db, base, config).await?;
    let ctx = feanorfs_agent_core::SyncCtx::from_config(api, db, base, config)?;
    let read_root = feanorfs_agent_core::workspace_read::WorkspaceReadRoot::open(base)?;
    for state in files.values().filter(|state| !state.deleted) {
        if feanorfs_agent_core::large_file::uses_chunk_transport(state.size) {
            feanorfs_agent_core::large_file::upload(&ctx, &state.path, &state.hash).await?;
            continue;
        }
        let (content, _) = read_root
            .read_regular_stable(
                &state.path,
                feanorfs_agent_core::large_file::CHUNK_THRESHOLD_BYTES,
            )
            .await?;
        let packed = feanorfs_common::pack_bytes(&content, ctx.password_str(), &state.path)?;
        anyhow::ensure!(
            feanorfs_common::hash_bytes(&packed) == state.hash,
            "worktree changed during migration: {}",
            state.path
        );
        api.upload_object(&config.workspace_id, &state.hash, packed)
            .await?;
    }
    Ok(())
}

/// Drops the local sync state sealed with the current key, so this folder can
/// follow a workspace that another computer rekeyed. Working files stay: content
/// that differs from the mirror becomes an ordinary conflict on the next sync.
pub async fn forget_replaced_key(base: &Path) -> Result<()> {
    ensure_old_key_unused(base).await?;
    let db = crate::open_client_db(base).await?;
    let entries = db.get_cache_entries().await?;
    let read_root = feanorfs_agent_core::workspace_read::WorkspaceReadRoot::open(base)?;
    let placeholders: Vec<_> = entries
        .values()
        .filter(|entry| !entry.hydrated && entry.deleted_at.is_none())
        .filter(|entry| {
            read_root
                .open_regular(&entry.path)
                .and_then(|file| Ok(file.metadata()?.len() == 0))
                .unwrap_or(false)
        })
        .map(|entry| entry.path.as_str())
        .collect();
    anyhow::ensure!(
        placeholders.is_empty(),
        "delete these empty lazy placeholders so they download again, then retry: {}",
        placeholders.join(", ")
    );
    clear_snapshot_refs(base).await?;
    db.delete_cache_entries(&entries.into_keys().collect::<Vec<_>>())
        .await
}

/// A running watcher keeps the key it started with and caches hashes made with
/// it; agent workspaces are sealed with it.
async fn ensure_old_key_unused(base: &Path) -> Result<()> {
    anyhow::ensure!(
        !crate::is_watching(base),
        "automatic sync is running with this folder's current encryption key; run `feanorfs stop` in this folder, then retry"
    );
    let agents = feanorfs_agent_core::paths::agents_dir(base)?;
    match tokio::fs::read_dir(agents).await {
        Ok(mut entries) => anyhow::ensure!(
            entries.next_entry().await?.is_none(),
            "clean or land agent workspaces before rekeying"
        ),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    Ok(())
}

async fn clear_snapshot_refs(base: &Path) -> Result<()> {
    let state = feanorfs_agent_core::ensure_workspace_state(base)?;
    for relative in ["refs/workspace", "refs/last-synced"] {
        match tokio::fs::remove_file(state.join(relative)).await {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

async fn load_journal(base: &Path) -> Result<Option<MigrationJournal>> {
    let state = feanorfs_agent_core::ensure_workspace_state(base)?;
    match tokio::fs::read(state.join(JOURNAL_PATH)).await {
        Ok(bytes) => Ok(Some(serde_json::from_slice(&bytes)?)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

async fn write_journal(base: &Path, journal: &MigrationJournal) -> Result<()> {
    let bytes = serde_json::to_vec_pretty(journal)?;
    let state = feanorfs_agent_core::ensure_workspace_state(base)?;
    crate::fs_util::atomic_write_durable(&state, JOURNAL_PATH, &bytes).await
}

async fn remove_journal(base: &Path) -> Result<()> {
    let state = feanorfs_agent_core::ensure_workspace_state(base)?;
    match tokio::fs::remove_file(state.join(JOURNAL_PATH)).await {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

async fn migration_failpoint(base: &Path, point: &str) -> Result<()> {
    let path = feanorfs_agent_core::ensure_workspace_state(base)?.join("migration-failpoint");
    if tokio::fs::read_to_string(path)
        .await
        .is_ok_and(|configured| configured.trim() == point)
    {
        anyhow::bail!("injected migration failure at {point}");
    }
    Ok(())
}

pub fn legacy_policy_for_config(config: &Config) -> LegacyPolicy {
    feanorfs_agent_core::legacy_policy_for_config(config)
}
