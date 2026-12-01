//! Deterministic fleet flow graph projection.

use anyhow::Result;
use feanorfs_agent_core::fleet::{build_flow_view, list_peers, load_fleet_manifest};
use std::path::Path;

use super::fleet_state;

/// Renders the deterministic fleet flow graph.
pub(crate) async fn flow_view_data() -> Result<feanorfs_common::FlowView> {
    let state = fleet_state()?;
    let manifest = load_fleet_manifest(&state)?;
    let registry = list_peers(&state)?;
    build_flow_view(&manifest, &registry)
}

pub async fn run_flow(_current_dir: &Path, json: bool) -> Result<()> {
    let view = flow_view_data().await?;
    if json {
        return super::output_json(&view);
    }
    if view.nodes.is_empty() {
        println!("No fleet nodes. Run `feanorfs fleet init <fleet-id>` or `feanorfs fleet join <manifest>`.");
        return Ok(());
    }
    println!("Nodes: {}", view.nodes.join(", "));
    for edge in &view.edges {
        println!(
            "{} -> {} ({:?}){}",
            edge.from,
            edge.to,
            edge.direction,
            if edge.capabilities.is_empty() {
                String::new()
            } else {
                format!(" [{}]", edge.capabilities.join(", "))
            }
        );
    }
    Ok(())
}
