use clap::Subcommand;

use feanorfs_client::{commands, watch};
use std::path::Path;

use super::util::terminal_line;

use super::util::output_json;

const MAX_SYMLINK_EXAMPLES: usize = 5;

#[derive(Subcommand)]
pub enum SyncAction {
    /// Show local and remote differences
    Status,
    /// Upload local changes to the server (encrypted). Prefer `sync --up`.
    #[command(hide = true, visible_alias = "sync-up")]
    Push,
    /// Download remote changes from the server. Prefer `sync --down`.
    #[command(hide = true, visible_alias = "sync-down")]
    Pull {
        /// Defer downloading raw blob contents and create 0-byte placeholders instead
        #[arg(long)]
        lazy: bool,
    },
    /// Perform a bidirectional sync (pull and push)
    Sync {
        /// Upload local changes only (same as legacy `push`)
        #[arg(long, conflicts_with = "down")]
        up: bool,
        /// Download remote changes only (same as legacy `pull`)
        #[arg(long, conflicts_with = "up")]
        down: bool,
        /// Defer downloading raw blob contents and create 0-byte placeholders instead.
        /// Lazy sync can leave 0-byte placeholders; prefer full sync unless bandwidth is tight.
        #[arg(long)]
        lazy: bool,
        /// Perform the sync once and exit without entering the real-time watch loop
        #[arg(long)]
        no_watch: bool,
    },
    /// Watch for local changes and sync them in real time (legacy — `sync` enters watch by default)
    #[command(hide = true)]
    Watch,
    /// Remove ignored paths already tracked on the server
    #[command(hide = true)]
    PruneIgnored {
        /// List paths that would be pruned without deleting
        #[arg(long)]
        dry_run: bool,
    },
}

pub async fn run(current_dir: &Path, action: SyncAction, json: bool) -> anyhow::Result<()> {
    match action {
        SyncAction::Status => run_status(current_dir, json).await,
        SyncAction::Push => run_push(current_dir, json).await,
        SyncAction::Pull { lazy } => run_pull(current_dir, json, lazy).await,
        SyncAction::Sync {
            up,
            down,
            lazy,
            no_watch,
        } => run_sync(current_dir, json, up, down, lazy, no_watch).await,
        SyncAction::Watch => run_watch(current_dir).await,
        SyncAction::PruneIgnored { dry_run } => run_prune(current_dir, json, dry_run).await,
    }
}

async fn run_status(current_dir: &Path, json: bool) -> anyhow::Result<()> {
    let (config, db, api) = crate::open_workspace(current_dir).await?;
    if !json {
        println!("Scanning workspace directory...");
    }
    let result = commands::do_status(
        &api,
        &db,
        current_dir,
        &config.workspace_id,
        config.encryption_password.as_deref(),
    )
    .await?;
    if json {
        output_json(&result)?;
        return Ok(());
    }
    let mut has_changes = false;
    if !result.upload_required.is_empty() {
        has_changes = true;
        println!("\nLocal changes not yet on the mirror (run 'feanorfs sync --up'):");
        for path in &result.upload_required {
            if let Some(f) = result.local_files.get(path) {
                if f.deleted {
                    println!("  [delete]     {path}");
                } else {
                    println!("  [modify/add] {path}");
                }
            } else {
                println!("  [modify/add] {path}");
            }
        }
    }
    if !result.download_required.is_empty() {
        has_changes = true;
        println!("\nChanges on other machines to download (run 'feanorfs sync --down'):");
        for f in &result.download_required {
            println!(
                "  [download]   {} ({:.1} KB)",
                f.path,
                f.size as f64 / 1024.0
            );
        }
    }
    if !result.delete_local.is_empty() {
        has_changes = true;
        println!("\nFiles removed on other machines (run 'feanorfs sync --down'):");
        for path in &result.delete_local {
            println!("  [delete]     {path}");
        }
    }
    if !has_changes {
        println!("\nMirror is {}.", result.mirror_state);
    } else {
        println!("\nMirror state: {}", result.mirror_state);
    }
    let activity = &result.agent_activity;
    if activity.auto_coordinate == Some(true) {
        println!("Automatic coordination enabled on this computer while watching.");
    }
    for agent in &activity.agents {
        let snapshot = agent
            .settled_snapshot
            .as_deref()
            .map(|id| format!(" at {}", &id[..8]))
            .unwrap_or_default();
        println!(
            "  {}  {}{}",
            terminal_line(&agent.name),
            agent.state,
            snapshot
        );
        if matches!(
            agent.state,
            "interrupted" | "pending" | "blocked" | "ambiguous"
        ) {
            println!("    Inspect the worktree and claims with `feanorfs agent status` and `feanorfs agent next`.");
        }
    }
    if let Some(runner) = &activity.runner {
        println!(
            "Runner {}  {:?}  {} queued",
            terminal_line(&runner.agent),
            runner.phase,
            runner.pending_count
        );
        if runner.attention.is_some() {
            println!("    Inspect `feanorfs agent runner status` before retrying.");
        }
    }
    if activity.incomplete {
        println!("Some agent activity is unavailable or truncated.");
    }
    if result.offline_backlog > 0 {
        println!(
            "  {} local change(s) waiting to sync when online.",
            result.offline_backlog
        );
    }
    if let Some(ref warn) = result.server_rollback_warning {
        println!("  Warning: {warn}");
    }
    if let Some(mismatch) = &result.git_baseline_mismatch {
        println!(
            "  Warning: this clone is on git {} but the shared work was published on {}. \
             Align branches before editing (see `feanorfs status` docs: Changing Git branches).",
            terminal_line(&mismatch.local.short()),
            terminal_line(&mismatch.shared.short())
        );
    }
    if !result.skipped_symlinks.is_empty() {
        println!("  {}", skipped_symlink_summary(&result.skipped_symlinks));
    }
    for line in feanorfs_common::tray_contract::activity_lines(result.continuous, result.resolution)
    {
        println!("{line}");
    }
    for command in
        feanorfs_common::tray_contract::activity_commands(result.continuous, result.resolution)
    {
        println!("Next: {command}");
    }
    Ok(())
}

fn skipped_symlink_summary(paths: &[String]) -> String {
    let examples = paths
        .iter()
        .take(MAX_SYMLINK_EXAMPLES)
        .map(String::as_str)
        .collect::<Vec<_>>()
        .join(", ");
    if paths.len() <= MAX_SYMLINK_EXAMPLES {
        format!(
            "Skipped {} symlink(s) (not synced): {examples}",
            paths.len()
        )
    } else {
        format!(
            "Skipped {} symlink(s) (not synced). Examples: {examples} (+{} more)",
            paths.len(),
            paths.len() - MAX_SYMLINK_EXAMPLES
        )
    }
}

async fn run_push(current_dir: &Path, json: bool) -> anyhow::Result<()> {
    let (config, db, api) = crate::open_workspace(current_dir).await?;
    if !json {
        println!("Pushing...");
    }
    let result = commands::do_push_only(
        &api,
        &db,
        current_dir,
        &config.workspace_id,
        config.encryption_password.as_deref(),
    )
    .await?;
    if json {
        output_json(&result)?;
    } else {
        println!(
            "Push complete. Uploaded {} files, processed {} deletions.",
            result.uploads, result.deletes
        );
        if result.remote_updates_available {
            println!("Note: Remote updates available. Run 'feanorfs sync --down' to apply.");
        }
        print_large_file_notice(result.large_file_count, &result.large_file_examples);
    }
    Ok(())
}

async fn run_pull(current_dir: &Path, json: bool, lazy: bool) -> anyhow::Result<()> {
    let (config, db, api) = crate::open_workspace(current_dir).await?;
    if !json {
        println!("Pulling...");
    }
    let result = commands::do_pull_only(
        &api,
        &db,
        current_dir,
        &config.workspace_id,
        config.encryption_password.as_deref(),
        lazy,
    )
    .await?;
    if json {
        output_json(&result)?;
    } else {
        println!(
            "Pull complete. Downloaded {}, {} lazy placeholders, {} deletions.",
            result.downloads, result.placeholders, result.deletes
        );
    }
    Ok(())
}

async fn run_sync(
    current_dir: &Path,
    json: bool,
    up: bool,
    down: bool,
    lazy: bool,
    no_watch: bool,
) -> anyhow::Result<()> {
    if lazy && !json {
        eprintln!(
            "Warning: lazy sync creates 0-byte placeholders. Use full sync unless you need deferred downloads."
        );
    }
    let (config, db, api) = crate::open_workspace(current_dir).await?;
    if up && down {
        anyhow::bail!("Use at most one of --up or --down");
    }
    if !json {
        println!("Syncing...");
    }
    if up {
        let result = commands::do_push_only(
            &api,
            &db,
            current_dir,
            &config.workspace_id,
            config.encryption_password.as_deref(),
        )
        .await?;
        if json {
            output_json(&result)?;
        } else {
            println!(
                "Upload complete. {} file(s) uploaded, {} deletion(s).",
                result.uploads, result.deletes
            );
            print_large_file_notice(result.large_file_count, &result.large_file_examples);
        }
    } else if down {
        let result = commands::do_pull_only(
            &api,
            &db,
            current_dir,
            &config.workspace_id,
            config.encryption_password.as_deref(),
            lazy,
        )
        .await?;
        if json {
            output_json(&result)?;
        } else {
            println!(
                "Download complete. {} file(s), {} placeholder(s), {} deletion(s).",
                result.downloads, result.placeholders, result.deletes
            );
        }
    } else {
        match commands::do_sync(
            &api,
            &db,
            current_dir,
            &config.workspace_id,
            config.encryption_password.as_deref(),
            lazy,
        )
        .await
        {
            Ok(result) if json => output_json(&result)?,
            Ok(result) => {
                println!(
                    "Sync complete. Uploaded {}, Downloaded {} (lazy: {}), Local Deletes {}, Remote Deletes {}.",
                    result.uploads,
                    result.downloads,
                    result.placeholders,
                    result.deletes_local,
                    result.deletes_remote
                );
                print_large_file_notice(result.large_file_count, &result.large_file_examples);
            }
            // An agent may own the lock at startup. The watcher registers
            // before its initial pass and already waits and retries there.
            Err(error) if !no_watch && feanorfs_agent_core::lock::is_lock_contention(&error) => {
                tracing::debug!("Sync lock busy at startup, deferring to watcher");
            }
            Err(error) => return Err(error),
        }
        if !no_watch {
            watch::run_watch(
                watch::WatchTarget {
                    api: &api,
                    db: &db,
                    dir: current_dir,
                    workspace_id: &config.workspace_id,
                    password: config.encryption_password.as_deref(),
                },
                lazy,
            )
            .await?;
        }
    }
    Ok(())
}

fn print_large_file_notice(count: usize, examples: &[String]) {
    if count == 0 {
        return;
    }
    println!("  Large-file transport: {count} file(s) used authenticated encrypted chunks.");
    for path in examples {
        println!("    {path}");
    }
    if count > examples.len() {
        println!("    … and {} more", count - examples.len());
    }
    println!(
        "  Keep legitimate large files normally; run `feanorfs ignore <pattern>` for disposable artifacts."
    );
}

async fn run_watch(current_dir: &Path) -> anyhow::Result<()> {
    let (config, db, api) = crate::open_workspace(current_dir).await?;
    watch::run_watch(
        watch::WatchTarget {
            api: &api,
            db: &db,
            dir: current_dir,
            workspace_id: &config.workspace_id,
            password: config.encryption_password.as_deref(),
        },
        false,
    )
    .await
}

async fn run_prune(current_dir: &Path, json: bool, dry_run: bool) -> anyhow::Result<()> {
    let (config, db, api) = crate::open_workspace(current_dir).await?;
    let result =
        commands::prune_ignored(&api, &db, current_dir, &config.workspace_id, dry_run).await?;
    if json {
        output_json(&result)?;
    } else if dry_run {
        println!("Would prune {} path(s):", result.candidates.len());
        for p in &result.candidates {
            println!("  {p}");
        }
    } else {
        println!("Pruned {} path(s).", result.pruned.len());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn short_symlink_summary_lists_every_path() {
        let paths = vec!["a".into(), "b".into()];
        assert_eq!(
            skipped_symlink_summary(&paths),
            "Skipped 2 symlink(s) (not synced): a, b"
        );
    }

    #[test]
    fn large_symlink_summary_is_bounded() {
        let paths = (0..10)
            .map(|index| format!("link-{index}"))
            .collect::<Vec<_>>();
        let summary = skipped_symlink_summary(&paths);
        assert_eq!(
            summary,
            "Skipped 10 symlink(s) (not synced). Examples: link-0, link-1, link-2, link-3, link-4 (+5 more)"
        );
        assert!(!summary.contains("link-5"));
    }
}
