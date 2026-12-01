//! Spawn `feanorfs` subprocesses — the tray never duplicates sync logic.

mod capture;
mod commands;
mod join;
#[cfg(test)]
mod tests;

pub(crate) use capture::*;
pub(crate) use commands::*;
pub(crate) use join::*;
