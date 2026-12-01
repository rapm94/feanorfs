//! `agent resolution` subcommand adapter.

use anyhow::Result;
use std::path::Path;

pub(super) async fn run(
    current_dir: &Path,
    action: crate::cli::resolution::ResolutionAction,
    json: bool,
) -> Result<()> {
    crate::cli::resolution::run(current_dir, action, json).await
}
