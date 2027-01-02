//! Canonical, encrypted queue events carried by the existing signal transport.
use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

mod profile;

const PREFIX: &str = "ffqueue1:";
pub type TaskCatalog = BTreeMap<String, String>;
pub type TaskProfiles = BTreeMap<String, Vec<CodingProfile>>;

/// An operator-approved combination. These are identifiers, never commands.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CodingProfile {
    pub harness: String,
    pub coding_agent: String,
    pub model: String,
}

fn identifier(value: &str, model: bool) -> bool {
    value.len() <= if model { 192 } else { 64 }
        && value.starts_with(|c: char| c.is_ascii_alphanumeric())
        && value.bytes().all(|b| {
            b.is_ascii_alphanumeric() || b"._-".contains(&b) || (model && b"/:+#@".contains(&b))
        })
}

impl CodingProfile {
    fn valid(&self) -> bool {
        identifier(&self.harness, false)
            && identifier(&self.coding_agent, false)
            && identifier(&self.model, true)
    }
}

/// # Errors
/// A profile must name a registered task. Preserve operator preference order.
pub fn validate_profiles(tasks: &TaskCatalog, profiles: &TaskProfiles) -> Result<()> {
    if tasks.is_empty() && profiles.is_empty() {
        return Ok(());
    }
    validate_catalog(tasks)?;
    ensure!(
        profiles
            .iter()
            .all(|(name, choices)| tasks.contains_key(name)
                && (1..=16).contains(&choices.len())
                && choices
                    .iter()
                    .enumerate()
                    .all(|(i, p)| p.valid() && !choices[..i].contains(p))),
        "expected distinct harness:agent:model profiles for registered tasks"
    );
    ensure!(
        serde_json::to_vec(&(tasks, profiles))?.len() <= 5400,
        "task profiles exceed discovery limit"
    );
    Ok(())
}

fn text(s: &str, max: usize) -> bool {
    !s.is_empty() && s.len() <= max && s.trim() == s && !s.chars().any(char::is_control)
}

fn task_name(s: &str) -> bool {
    s.starts_with(|c: char| c.is_ascii_lowercase()) && crate::is_valid_capability(s)
}

/// # Errors
/// Catalogs are operator-provided labels and short descriptions, never argv.
pub fn validate_catalog(tasks: &TaskCatalog) -> Result<()> {
    ensure!(
        tasks.len() <= 16 && tasks.iter().all(|(k, v)| task_name(k) && text(v, 160)),
        "expected up to 16 lowercase task names and single-line descriptions (160 bytes each)"
    );
    ensure!(
        serde_json::to_vec(tasks)?.len() <= 3500,
        "task catalog is too large"
    );
    Ok(())
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TaskSpec {
    pub task: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub require: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub harness: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coding_agent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub paths: Vec<String>,
}

impl TaskSpec {
    #[must_use]
    pub fn accepts(&self, choice: Option<&CodingProfile>) -> bool {
        let Some(profile) = choice else {
            return self.harness.is_none() && self.coding_agent.is_none() && self.model.is_none();
        };
        self.harness.as_ref().is_none_or(|v| v == &profile.harness)
            && self
                .coding_agent
                .as_ref()
                .is_none_or(|v| v == &profile.coding_agent)
            && self.model.as_ref().is_none_or(|v| v == &profile.model)
    }

    /// The first complete match wins. Fields cannot be combined across profiles.
    #[must_use]
    pub fn select<'a>(&self, profiles: &'a TaskProfiles) -> Option<&'a CodingProfile> {
        profiles
            .get(&self.task)?
            .iter()
            .find(|p| self.accepts(Some(p)))
    }

    /// # Errors
    /// Refuse invalid identifiers, duplicate paths and unbounded instructions.
    pub fn validate(&self) -> Result<()> {
        ensure!(task_name(&self.task), "expected a lowercase task name");
        ensure!(
            self.harness.as_deref().is_none_or(|s| identifier(s, false))
                && self
                    .coding_agent
                    .as_deref()
                    .is_none_or(|s| identifier(s, false))
                && self.model.as_deref().is_none_or(|s| identifier(s, true)),
            "invalid harness, coding agent or model identifier"
        );
        ensure!(
            self.target
                .as_deref()
                .is_none_or(crate::is_valid_agent_name),
            "invalid target worker"
        );
        if let Some(cap) = &self.require {
            ensure!(
                crate::is_valid_capability(cap),
                "expected a lowercase capability"
            );
        }
        ensure!(
            self.description.as_deref().is_none_or(|s| text(s, 2048)),
            "expected one line of instructions up to 2048 bytes"
        );
        ensure!(
            self.paths.len() <= 32
                && self.paths.iter().all(|p| crate::is_safe_rel_path(p))
                && self.paths.windows(2).all(|p| p[0] < p[1]),
            "expected up to 32 unique canonical relative file paths"
        );
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case", deny_unknown_fields)]
pub enum QueueEvent {
    Submit {
        spec: TaskSpec,
    },
    Pick {
        ticket: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        profile: Option<CodingProfile>,
    },
    Cancel,
}

impl QueueEvent {
    /// # Errors
    /// Reject malformed records and messages outside the signal body bound.
    pub fn encode(&self) -> Result<String> {
        match self {
            Self::Submit { spec } => spec.validate()?,
            Self::Pick { ticket, profile } => ensure!(
                crate::is_valid_hash(ticket) && profile.as_ref().is_none_or(CodingProfile::valid),
                "invalid pickup ticket or profile"
            ),
            Self::Cancel => {}
        }
        let body = format!("{PREFIX}{}", serde_json::to_string(self)?);
        ensure!(
            body.len() <= crate::AGENT_MESSAGE_MAX_BODY_BYTES,
            "task exceeds signal size limit"
        );
        Ok(body)
    }

    #[must_use]
    pub fn parse(body: &str) -> Option<Self> {
        if body.len() > crate::AGENT_MESSAGE_MAX_BODY_BYTES {
            return None;
        }
        let event: Self = serde_json::from_str(body.strip_prefix(PREFIX)?).ok()?;
        (event.encode().ok()? == body).then_some(event)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_canonical_bounded_task_envelopes_round_trip() {
        let mut spec = TaskSpec {
            task: "code".into(),
            target: Some("mac".into()),
            require: Some("rust".into()),
            harness: None,
            coding_agent: None,
            model: None,
            description: Some("write a function".into()),
            paths: vec!["src/a.rs".into(), "src/b.rs".into()],
        };
        let event = QueueEvent::Submit { spec: spec.clone() };
        let wire = event.encode().unwrap();
        assert_eq!(QueueEvent::parse(&wire), Some(event));
        assert!(QueueEvent::parse(&(wire.clone() + " ")).is_none());
        assert!(QueueEvent::parse(&wire.replace("code", "Code")).is_none());
        assert!(QueueEvent::parse(&wire.replace("src/b", "src/a")).is_none());
        assert!(QueueEvent::parse(&wire.replace("src/a", "../a")).is_none());
        spec.paths.reverse();
        assert!(spec.validate().is_err());
        spec.paths.clear();
        spec.description = Some("x".repeat(2049));
        assert!(spec.validate().is_err());
        assert!(QueueEvent::Pick {
            ticket: "short".into(),
            profile: None
        }
        .encode()
        .is_err());
        assert!(validate_catalog(&[("shell command".to_owned(), "x".to_owned())].into()).is_err());
    }
}
