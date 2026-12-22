use std::collections::{BTreeMap, HashSet};
use std::fmt::Write as _;

use clap::builder::{StyledStr, Styles};
use clap::{Arg, Command};

const HELP_LINE_WIDTH: usize = 100;
const INDENT: &str = "  ";
const COLUMN_GAP: usize = 2;
const MIN_WRAP_WIDTH: usize = 32;

struct HelpGroup {
    title: &'static str,
    commands: &'static [&'static str],
}

const ROOT_GROUPS: &[HelpGroup] = &[
    HelpGroup {
        title: "Core Sync & Workspace",
        commands: &[
            "start",
            "overview",
            "status",
            "sync",
            "conflicts",
            "stop",
            "pair",
            "doctor",
        ],
    },
    HelpGroup {
        title: "Agents & Multi-Agent",
        commands: &["agent", "integrate"],
    },
    HelpGroup {
        title: "Virtual WIP & Fleet",
        commands: &["peer", "fleet", "flow"],
    },
    HelpGroup {
        title: "History, Storage & Utilities",
        commands: &[
            "log", "undo", "summary", "disk", "gc", "hydrate", "cat", "folders", "ignore",
            "config", "update",
        ],
    },
    HelpGroup {
        title: "Server, Service & Recovery (Advanced)",
        commands: &["serve", "service", "recovery", "migrate"],
    },
];

/// `agent --help` describes only these; every other visible subcommand is named
/// on a compact line derived from the clap definition.
const AGENT_GROUPS: &[HelpGroup] = &[HelpGroup {
    title: "Everyday Commands",
    commands: &["spawn", "run", "claim", "done", "status", "next"],
}];

/// Decorates the root `feanorfs` command and its `agent` subcommand with
/// progressive-disclosure `--help` output while leaving leaf subcommands with
/// Clap's native per-command help.
pub fn decorate_cli(mut cmd: Command) -> Command {
    let mut built_root = cmd.clone();
    let root_help = render_grouped_help(&mut built_root, ROOT_GROUPS, false);
    let root_bin = built_root
        .get_bin_name()
        .unwrap_or_else(|| built_root.get_name())
        .to_owned();
    let agent_help = built_root.find_subcommand_mut("agent").map(|agent_cmd| {
        let mut built_agent = agent_cmd.clone();
        if built_agent.get_bin_name().is_none() {
            let agent_name = built_agent.get_name().to_owned();
            built_agent = built_agent.bin_name(format!("{root_bin} {agent_name}"));
        }
        render_grouped_help(&mut built_agent, AGENT_GROUPS, true)
    });

    cmd = cmd.override_help(root_help);
    if let Some(agent_help) = agent_help {
        cmd = cmd.mut_subcommand("agent", |agent_cmd| agent_cmd.override_help(agent_help));
    }
    cmd
}

fn render_grouped_help(cmd: &mut Command, groups: &[HelpGroup], compact_rest: bool) -> StyledStr {
    let styles = cmd.get_styles().clone();
    let header = styles.get_header();
    let mut out = StyledStr::new();

    if let Some(about) = cmd.get_about().or_else(|| cmd.get_long_about()) {
        let text = about.to_string().replace("{n}", "\n");
        let trimmed = text.trim_end();
        if !trimmed.is_empty() {
            let _ = writeln!(out, "{trimmed}\n");
        }
    }

    let usage = cmd.render_usage();
    let usage_ansi = usage.ansi().to_string();
    let usage_trimmed = usage_ansi.trim_end();
    if !usage_trimmed.is_empty() {
        let _ = writeln!(out, "{usage_trimmed}");
    }

    let visible: Vec<&Command> = cmd
        .get_subcommands()
        .filter(|sub| !sub.is_hide_set() && sub.get_name() != "help")
        .collect();
    // Compactly named commands have no description column to widen.
    let max_name_width = visible
        .iter()
        .filter(|sub| !compact_rest || groups.iter().any(|g| g.commands.contains(&sub.get_name())))
        .map(|sub| sub.get_name().chars().count())
        .max()
        .unwrap_or(0)
        .max(2);

    let mut by_name: BTreeMap<&str, &Command> = BTreeMap::new();
    for &sub in &visible {
        by_name.insert(sub.get_name(), sub);
    }

    let mut placed: HashSet<&str> = HashSet::new();
    for group in groups {
        let members: Vec<&Command> = group
            .commands
            .iter()
            .filter_map(|&name| {
                let sub = by_name.get(name).copied()?;
                placed.insert(name).then_some(sub)
            })
            .collect();
        if !members.is_empty() {
            write_command_group(&mut out, group.title, &members, max_name_width, &styles);
        }
    }

    let remaining: Vec<&Command> = visible
        .iter()
        .copied()
        .filter(|sub| !placed.contains(sub.get_name()))
        .collect();
    if !remaining.is_empty() {
        if compact_rest {
            let bin = cmd.get_bin_name().unwrap_or_else(|| cmd.get_name());
            let literal = styles.get_literal();
            let names: Vec<&str> = remaining.iter().map(|sub| sub.get_name()).collect();
            let _ = writeln!(
                out,
                "\n{header}Other Commands{header:#} (`{bin} <command> --help`):"
            );
            for line in wrap_text(&names.join(", "), HELP_LINE_WIDTH - INDENT.len()) {
                let _ = writeln!(out, "{INDENT}{literal}{line}{literal:#}");
            }
        } else {
            write_command_group(
                &mut out,
                "Other Commands",
                &remaining,
                max_name_width,
                &styles,
            );
        }
    }

    let options = collect_visible_options(cmd);
    if !options.is_empty() {
        let _ = writeln!(out, "\n{header}Options:{header:#}");
        write_options(&mut out, &options, &styles);
    }

    out
}

fn write_command_group(
    out: &mut StyledStr,
    title: &str,
    members: &[&Command],
    max_name_width: usize,
    styles: &Styles,
) {
    let header = styles.get_header();
    let literal = styles.get_literal();
    let _ = writeln!(out, "\n{header}{title}:{header:#}");

    let desc_col = INDENT.len() + max_name_width + COLUMN_GAP;
    let wrap_width = HELP_LINE_WIDTH.saturating_sub(desc_col).max(MIN_WRAP_WIDTH);

    for sub in members {
        let name = sub.get_name();
        let desc = format_subcommand_description(sub);
        if desc.is_empty() {
            let _ = writeln!(out, "{INDENT}{literal}{name}{literal:#}");
            continue;
        }
        let lines = wrap_text(&desc, wrap_width);
        if let Some((first, rest)) = lines.split_first() {
            let pad = max_name_width.saturating_sub(name.chars().count()) + COLUMN_GAP;
            let _ = writeln!(out, "{INDENT}{literal}{name}{literal:#}{:pad$}{first}", "");
            for line in rest {
                if line.is_empty() {
                    let _ = writeln!(out);
                } else {
                    let _ = writeln!(out, "{:desc_col$}{line}", "");
                }
            }
        }
    }
}

fn format_subcommand_description(sub: &Command) -> String {
    let mut text = sub
        .get_about()
        .or_else(|| sub.get_long_about())
        .map(|about| about.to_string().replace("{n}", "\n"))
        .unwrap_or_default()
        .trim()
        .to_string();

    let aliases: Vec<&str> = sub.get_visible_aliases().collect();
    if !aliases.is_empty() {
        let label = if aliases.len() == 1 {
            "alias"
        } else {
            "aliases"
        };
        if !text.is_empty() {
            text.push(' ');
        }
        let _ = write!(text, "[{label}: {}]", aliases.join(", "));
    }
    text
}

fn collect_visible_options(cmd: &Command) -> Vec<&Arg> {
    let mut opts: Vec<&Arg> = cmd
        .get_arguments()
        .filter(|arg| !arg.is_positional() && !arg.is_hide_set() && !arg.is_hide_short_help_set())
        .collect();
    opts.sort_by_key(|a| option_sort_key(a));
    opts
}

fn option_sort_key(arg: &Arg) -> (usize, u8, String) {
    let builtin_rank = match arg.get_id().as_str() {
        "help" => 1,
        "version" => 2,
        _ => 0,
    };
    let name = arg
        .get_long()
        .map(str::to_owned)
        .or_else(|| arg.get_short().map(|c| c.to_string()))
        .unwrap_or_else(|| arg.get_id().as_str().to_owned());
    (arg.get_display_order(), builtin_rank, name)
}

fn write_options(out: &mut StyledStr, options: &[&Arg], styles: &Styles) {
    let has_any_short = options.iter().any(|arg| arg.get_short().is_some());
    let rendered_specs: Vec<(StyledStr, usize, &Arg)> = options
        .iter()
        .map(|&arg| {
            let (spec, width) = format_option_spec(arg, has_any_short, styles);
            (spec, width, arg)
        })
        .collect();

    let max_spec_width = rendered_specs
        .iter()
        .map(|(_, width, _)| *width)
        .max()
        .unwrap_or(0);
    let desc_col = INDENT.len() + max_spec_width + COLUMN_GAP;
    let wrap_width = HELP_LINE_WIDTH.saturating_sub(desc_col).max(MIN_WRAP_WIDTH);

    for (spec, width, arg) in rendered_specs {
        let help_text = arg
            .get_help()
            .or_else(|| arg.get_long_help())
            .map(|help| help.to_string().replace("{n}", "\n"))
            .unwrap_or_default();
        let help_trimmed = help_text.trim();
        if help_trimmed.is_empty() {
            let _ = writeln!(out, "{INDENT}{}", spec.ansi());
            continue;
        }
        let lines = wrap_text(help_trimmed, wrap_width);
        if let Some((first, rest)) = lines.split_first() {
            let pad = max_spec_width.saturating_sub(width) + COLUMN_GAP;
            let _ = writeln!(out, "{INDENT}{}{:pad$}{first}", spec.ansi(), "");
            for line in rest {
                if line.is_empty() {
                    let _ = writeln!(out);
                } else {
                    let _ = writeln!(out, "{:desc_col$}{line}", "");
                }
            }
        }
    }
}

fn format_option_spec(arg: &Arg, has_any_short: bool, styles: &Styles) -> (StyledStr, usize) {
    let literal = styles.get_literal();
    let placeholder = styles.get_placeholder();
    let mut spec = StyledStr::new();
    let mut width = 0;

    if let Some(short) = arg.get_short() {
        let _ = write!(spec, "{literal}-{short}{literal:#}");
        width += 2;
    } else if has_any_short && arg.get_long().is_some() {
        spec.push_str("    ");
        width += 4;
    }

    if let Some(long) = arg.get_long() {
        if arg.get_short().is_some() {
            spec.push_str(", ");
            width += 2;
        }
        let _ = write!(spec, "{literal}--{long}{literal:#}");
        width += 2 + long.chars().count();
    }

    if arg.get_action().takes_values() {
        let value_name = arg
            .get_value_names()
            .and_then(|names| names.first())
            .map(|name| name.as_str().to_owned())
            .unwrap_or_else(|| arg.get_id().as_str().to_ascii_uppercase());
        let _ = write!(spec, " {placeholder}<{value_name}>{placeholder:#}");
        width += 3 + value_name.chars().count();
    }

    (spec, width)
}

fn wrap_text(text: &str, max_width: usize) -> Vec<String> {
    let mut lines = Vec::new();
    for paragraph in text.split('\n') {
        let trimmed = paragraph.trim();
        if trimmed.is_empty() {
            if !lines.is_empty() {
                lines.push(String::new());
            }
            continue;
        }
        let mut current = String::new();
        let mut current_len = 0;
        for word in trimmed.split_whitespace() {
            let word_len = word.chars().count();
            if current.is_empty() {
                current.push_str(word);
                current_len = word_len;
            } else if current_len + 1 + word_len <= max_width {
                current.push(' ');
                current.push_str(word);
                current_len += 1 + word_len;
            } else {
                lines.push(std::mem::take(&mut current));
                current.push_str(word);
                current_len = word_len;
            }
        }
        if !current.is_empty() {
            lines.push(current);
        }
    }
    while lines.last().is_some_and(String::is_empty) {
        lines.pop();
    }
    lines
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::error::ErrorKind;
    use clap::CommandFactory as _;

    fn help_output(args: &[&str]) -> String {
        let err = decorate_cli(crate::Cli::command())
            .try_get_matches_from(args)
            .expect_err("help flag/subcommand must return DisplayHelp error");
        assert_eq!(err.kind(), ErrorKind::DisplayHelp, "for args {args:?}");
        err.to_string()
    }

    fn command_entry_occurrences(help: &str, name: &str) -> usize {
        help.lines()
            .filter(|line| {
                let Some(rest) = line.strip_prefix(INDENT) else {
                    return false;
                };
                rest == name
                    || rest
                        .strip_prefix(name)
                        .is_some_and(|after| after.starts_with(' '))
            })
            .count()
    }

    /// Lines of the block under the first heading starting with `heading`.
    fn block<'a>(help: &'a str, heading: &'a str) -> impl Iterator<Item = &'a str> {
        help.lines()
            .skip_while(move |line| !line.starts_with(heading))
            .skip(1)
            .take_while(|line| !line.is_empty())
    }

    fn compact_names(help: &str) -> Vec<&str> {
        block(help, "Other Commands (")
            .flat_map(|line| line.split(','))
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .collect()
    }

    #[test]
    fn decorated_cli_parses_commands_cleanly() {
        for args in [
            &["feanorfs", "overview"][..],
            &["feanorfs", "start"][..],
            &["feanorfs", "agent"][..],
            &["feanorfs", "agent", "status"][..],
            &["feanorfs", "agent", "run", "a", "--", "true"][..],
        ] {
            decorate_cli(crate::Cli::command())
                .try_get_matches_from(args)
                .unwrap_or_else(|err| panic!("failed to parse {args:?}: {err}"));
        }
    }

    #[test]
    fn root_help_groups_all_visible_subcommands_and_excludes_hidden() {
        let long_help = help_output(&["feanorfs", "--help"]);
        let short_help = help_output(&["feanorfs", "-h"]);
        let subcmd_help = help_output(&["feanorfs", "help"]);
        assert_eq!(long_help, short_help);
        assert_eq!(long_help, subcmd_help);

        assert!(long_help.contains("FeanorFS: end-to-end encrypted working-directory sync"));
        assert!(long_help.contains("Usage: feanorfs [OPTIONS] <COMMAND>"));
        for group in ROOT_GROUPS {
            assert!(
                long_help.contains(&format!("{}:", group.title)),
                "missing root group header `{}`",
                group.title
            );
        }
        assert!(
            !long_help.contains("Other Commands:"),
            "unexpected Other Commands section when all root subcommands are grouped:\n{long_help}"
        );
        assert!(long_help.contains("Options:"));
        assert!(long_help.contains("--json"));
        assert!(long_help.contains("-h, --help"));
        assert!(long_help.contains("-V, --version"));
        assert!(long_help.contains("replace this binary"));

        let base = crate::Cli::command();
        for sub in base
            .get_subcommands()
            .filter(|sub| !sub.is_hide_set() && sub.get_name() != "help")
        {
            assert_eq!(
                command_entry_occurrences(&long_help, sub.get_name()),
                1,
                "visible root subcommand `{}` must appear once in root help:\n{long_help}",
                sub.get_name()
            );
        }

        for hidden in [
            "mcp",
            "events",
            "tray",
            "retire",
            "transfer-hub",
            "push",
            "pull",
            "watch",
            "prune-ignored",
        ] {
            assert_eq!(
                command_entry_occurrences(&long_help, hidden),
                0,
                "hidden root subcommand `{hidden}` must never appear in root help"
            );
        }
        for hidden in ["events", "tray", "retire", "transfer-hub"] {
            assert!(
                !long_help.contains(hidden),
                "hidden root command name `{hidden}` must not appear anywhere in root help"
            );
        }
        assert!(!long_help.contains("mcp"));
    }

    #[test]
    fn agent_help_describes_everyday_commands_and_names_the_rest() {
        let long_help = help_output(&["feanorfs", "agent", "--help"]);
        let short_help = help_output(&["feanorfs", "agent", "-h"]);
        let subcmd_help = help_output(&["feanorfs", "agent", "help"]);
        let parent_subcmd_help = help_output(&["feanorfs", "help", "agent"]);
        assert_eq!(long_help, short_help);
        assert_eq!(long_help, subcmd_help);
        assert_eq!(long_help, parent_subcmd_help);

        assert!(long_help.contains("Isolated agent workspaces (copy-on-write snapshots)"));
        assert!(long_help.contains("Usage: feanorfs agent [OPTIONS] [COMMAND]"));
        assert!(long_help.contains("(`feanorfs agent <command> --help`):"));
        assert!(long_help.contains("Options:"));
        assert!(long_help.contains("--json"));
        assert!(long_help.contains("-h, --help"));
        assert!(!long_help.contains("--version"));

        // One line per everyday command: a wrapped description would add a row.
        let everyday: Vec<&str> = block(&long_help, "Everyday Commands:")
            .filter_map(|line| line.split_whitespace().next())
            .collect();
        assert_eq!(
            everyday,
            ["spawn", "run", "claim", "done", "status", "next"],
            "{long_help}"
        );
        let others = compact_names(&long_help);

        let base = crate::Cli::command();
        let agent_cmd = base
            .find_subcommand("agent")
            .expect("agent subcommand must be registered");
        for sub in agent_cmd
            .get_subcommands()
            .filter(|sub| !sub.is_hide_set() && sub.get_name() != "help")
        {
            let name = sub.get_name();
            assert_eq!(
                everyday
                    .iter()
                    .chain(&others)
                    .filter(|&&n| n == name)
                    .count(),
                1,
                "visible agent subcommand `{name}` must be listed once:\n{long_help}"
            );
            help_output(&["feanorfs", "agent", name, "--help"]);
        }

        // Detail dropped from the listing stays in each command's own help.
        for (name, detail) in [
            ("claim", "3 when still pending"),
            ("capabilities", "cap:<capability>"),
            ("resolution", "single CAS"),
        ] {
            let leaf = help_output(&["feanorfs", "agent", name, "--help"]);
            assert!(leaf.contains(detail), "`{name} --help`:\n{leaf}");
        }

        // Bare `feanorfs agent` defaults to status rather than displaying help.
        let bare = decorate_cli(crate::Cli::command())
            .try_get_matches_from(["feanorfs", "agent"])
            .expect("bare `feanorfs agent` should parse cleanly");
        assert!(bare.subcommand_matches("agent").is_some());
    }

    #[test]
    fn leaf_subcommands_preserve_their_own_help() {
        for args in [
            &["feanorfs", "start", "--help"][..],
            &["feanorfs", "start", "-h"][..],
            &["feanorfs", "help", "start"][..],
        ] {
            let start_help = help_output(args);
            assert!(
                start_help.contains("Usage: feanorfs start [OPTIONS] [TARGET] [FOLDER]"),
                "unexpected start usage for {args:?}:\n{start_help}"
            );
            assert!(start_help.contains("--workspace"));
            assert!(start_help.contains("--encryption-key"));
            assert!(start_help.contains("--server-token"));
            assert!(start_help.contains("--foreground"));
            assert!(start_help.contains("--invite-file"));
            assert!(!start_help.contains("Core Sync & Workspace:"));
            assert!(!start_help.contains("Server, Service & Recovery (Advanced):"));
        }

        for args in [
            &["feanorfs", "agent", "run", "--help"][..],
            &["feanorfs", "agent", "run", "-h"][..],
            &["feanorfs", "agent", "help", "run"][..],
            &["feanorfs", "help", "agent", "run"][..],
        ] {
            let run_help = help_output(args);
            assert!(
                run_help.contains("Usage: feanorfs agent run [OPTIONS] <NAME> [COMMAND]..."),
                "unexpected agent run usage for {args:?}:\n{run_help}"
            );
            assert!(run_help.contains("--capability"));
            assert!(run_help.contains("--ephemeral"));
            assert!(run_help.contains("--jail"));
            assert!(run_help.contains("--readonly"));
            assert!(!run_help.contains("Everyday Commands:"));
            assert!(!run_help.contains("Other Commands ("));
        }
    }

    #[test]
    fn ungrouped_visible_subcommands_fallback_without_showing_hidden_ones() {
        let cmd = crate::Cli::command()
            .subcommand(Command::new("custom-root").about("Custom visible root command"))
            .subcommand(
                Command::new("hidden-root")
                    .about("Hidden root command")
                    .hide(true),
            )
            .mut_subcommand("agent", |agent_cmd| {
                agent_cmd
                    .subcommand(Command::new("custom-agent").about("Custom visible agent command"))
                    .subcommand(
                        Command::new("hidden-agent")
                            .about("Hidden agent command")
                            .hide(true),
                    )
            });

        let root_err = decorate_cli(cmd.clone())
            .try_get_matches_from(["feanorfs", "--help"])
            .unwrap_err();
        let root_help = root_err.to_string();
        assert!(root_help.contains("Other Commands:"));
        assert_eq!(command_entry_occurrences(&root_help, "custom-root"), 1);
        assert_eq!(command_entry_occurrences(&root_help, "hidden-root"), 0);

        let agent_err = decorate_cli(cmd)
            .try_get_matches_from(["feanorfs", "agent", "--help"])
            .unwrap_err();
        let agent_help = agent_err.to_string();
        assert!(compact_names(&agent_help).contains(&"custom-agent"));
        assert!(!agent_help.contains("hidden-agent"));
    }

    #[test]
    fn version_flag_continues_to_work() {
        let err = decorate_cli(crate::Cli::command())
            .try_get_matches_from(["feanorfs", "--version"])
            .expect_err("--version must return DisplayVersion");
        assert_eq!(err.kind(), ErrorKind::DisplayVersion);
    }
}
