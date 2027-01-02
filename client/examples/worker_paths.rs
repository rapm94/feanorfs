//! Independent Rust oracle for the worker trial. Never execute submitted code.
use std::io::{self, Read};

fn main() -> anyhow::Result<()> {
    let mut cases = String::new();
    io::stdin().take(65537).read_to_string(&mut cases)?;
    anyhow::ensure!(!cases.is_empty() && cases.len() <= 65536, "bad input size");
    for line in cases.lines() {
        let (expected, path) = line
            .split_once('\t')
            .ok_or_else(|| anyhow::anyhow!("bad case"))?;
        anyhow::ensure!(matches!(expected, "1" | "0"), "bad expectation");
        anyhow::ensure!(
            feanorfs_common::is_safe_rel_path(path) == (expected == "1"),
            "path expectation failed"
        );
    }
    Ok(())
}
