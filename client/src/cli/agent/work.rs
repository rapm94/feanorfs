//! `agent work` subcommand adapter.

use anyhow::Result;
use std::path::Path;

pub(super) async fn run(
    current_dir: &Path,
    action: crate::cli::work::WorkAction,
    json: bool,
) -> Result<()> {
    crate::cli::work::run(current_dir, action, json).await
}
