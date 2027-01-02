use std::str::FromStr;

use anyhow::{ensure, Result};

use super::CodingProfile;

impl FromStr for CodingProfile {
    type Err = anyhow::Error;

    fn from_str(value: &str) -> Result<Self> {
        // A provider model ID can itself contain a colon.
        let mut parts = value.splitn(3, ':');
        let profile = Self {
            harness: parts.next().unwrap_or_default().into(),
            coding_agent: parts.next().unwrap_or_default().into(),
            model: parts.next().unwrap_or_default().into(),
        };
        ensure!(profile.valid(), "expected HARNESS:AGENT:MODEL");
        Ok(profile)
    }
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use super::CodingProfile;

    const VALID_PROFILE: &str = "opencode:build:openrouter/anthropic/claude-sonnet-4:free";

    #[test]
    fn parses_provider_model_tag_with_colons() {
        let profile =
            CodingProfile::from_str(VALID_PROFILE).expect("valid coding profile should parse");

        assert_eq!(profile.harness, "opencode");
        assert_eq!(profile.coding_agent, "build");
        assert_eq!(profile.model, "openrouter/anthropic/claude-sonnet-4:free");
    }

    #[test]
    fn rejects_malformed_profiles() {
        for input in [
            "",
            "opencode",
            "opencode:build",
            ":build:openrouter/anthropic/claude-sonnet-4:free",
            "opencode::openrouter/anthropic/claude-sonnet-4:free",
            "opencode:build:",
            " opencode:build:openrouter/anthropic/claude-sonnet-4:free",
            "opencode: build:openrouter/anthropic/claude-sonnet-4:free",
            "opencode:build:openrouter/anthropic/claude-sonnet-4:free ",
            "opencode:build:openrouter/anthropic/claude sonnet-4:free",
        ] {
            assert!(CodingProfile::from_str(input).is_err());
        }
    }

    #[test]
    fn errors_do_not_echo_input() {
        let input = "sensitive:value";
        let error = CodingProfile::from_str(input).unwrap_err();

        assert!(!error.to_string().contains(input));
        assert!(!format!("{error:?}").contains(input));
    }
}

#[cfg(test)]
mod length_tests {
    use super::CodingProfile;

    #[test]
    fn accepts_max_field_lengths() {
        let harness = "h".repeat(64);
        let agent = "a".repeat(64);
        let model = "m".repeat(192);
        let raw = format!("{}:{}:{}", harness, agent, model);
        assert!(raw.parse::<CodingProfile>().is_ok());
    }

    #[test]
    fn rejects_fields_one_char_over_limit() {
        let harness = "h".repeat(64);
        let agent = "a".repeat(64);
        let model = "m".repeat(192);
        let raw = format!("{}:{}:{}", "h".repeat(65), agent, model);
        assert!(raw.parse::<CodingProfile>().is_err());
        let raw = format!("{}:{}:{}", harness, "a".repeat(65), model);
        assert!(raw.parse::<CodingProfile>().is_err());
        let raw = format!("{}:{}:{}", harness, agent, "m".repeat(193));
        assert!(raw.parse::<CodingProfile>().is_err());
    }

    #[test]
    fn accepts_realistic_model() {
        let harness = "codex";
        let agent = "claude";
        let model = "openrouter/anthropic/claude-3.5-sonnet:beta#v1";
        let raw = format!("{}:{}:{}", harness, agent, model);
        assert!(raw.parse::<CodingProfile>().is_ok());
    }
}
