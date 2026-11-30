//! Local storage accounting and reclaim commands.
//!
//! `disk` is read-only: it reports the bytes held by the working tree, agent
//! worktrees, object cache, and both local hub blob stores. `gc` performs the
//! one safe reclaim step (hardlinking identical ciphertext blobs) and
//! hibernates agents idle for at least the requested number of minutes.

use anyhow::Result;
use feanorfs_agent_core::disk::{
    deduplicate_local_blobs, measure_disk_usage, DeduplicateResult, WorkspaceDiskUsage,
};
use feanorfs_agent_core::{prune_idle_agents, HibernateResult};
use serde::Serialize;
use std::path::Path;
use std::time::Duration;

use super::util::output_json;

#[derive(Debug, Serialize)]
pub struct DiskResult {
    pub usage: WorkspaceDiskUsage,
}

#[derive(Debug, Serialize)]
pub struct GcResult {
    pub idle_minutes: u64,
    pub deduplication: DeduplicateResult,
    pub hibernated: Vec<HibernateResult>,
}

pub async fn run_disk(current_dir: &Path, json: bool) -> Result<()> {
    let usage = measure_disk_usage(current_dir)?;
    if json {
        return output_json(&DiskResult { usage });
    }
    println!(
        "Working tree:     {}",
        human_bytes(usage.working_tree_bytes)
    );
    println!(
        "Agent worktrees:  {}",
        human_bytes(usage.agent_worktrees_bytes)
    );
    println!(
        "Object cache:     {}",
        human_bytes(usage.object_cache_bytes)
    );
    println!(
        "Local hub blobs:  {}",
        human_bytes(usage.local_hub_blobs_bytes)
    );
    println!("Total:            {}", human_bytes(usage.total_bytes));
    Ok(())
}

pub async fn run_gc(current_dir: &Path, idle_minutes: u64, json: bool) -> Result<()> {
    let deduplication = deduplicate_local_blobs(current_dir)?;
    let max_idle = Duration::from_secs(idle_minutes.saturating_mul(60));
    let hibernated = prune_idle_agents(current_dir, max_idle).await?;
    let result = GcResult {
        idle_minutes,
        deduplication,
        hibernated,
    };
    if json {
        return output_json(&result);
    }
    println!(
        "Linked {} duplicate blob(s), reclaiming {}.",
        result.deduplication.files_linked,
        human_bytes(result.deduplication.bytes_saved)
    );
    if result.hibernated.is_empty() {
        println!(
            "No agents were idle for at least {} minute(s).",
            result.idle_minutes
        );
    } else {
        println!("Hibernated {} idle agent(s):", result.hibernated.len());
        for entry in &result.hibernated {
            println!(
                "  {}: {} directory(ies), {}",
                entry.agent,
                entry.dirs_removed,
                human_bytes(entry.bytes_freed)
            );
        }
    }
    Ok(())
}

fn human_bytes(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit + 1 < UNITS.len() {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{bytes} B")
    } else {
        format!("{value:.1} {}", UNITS[unit])
    }
}
