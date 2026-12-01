use super::verify::{normalize_answer_evidence, normalize_result_evidence};
use super::*;

/// Typed rejection of one resolution engine operation. Wrapped in
/// `anyhow::Error` (downcastable); never a bare string.
#[derive(Debug)]
pub enum ResolutionOpError {
    UnknownJob(String),
    JobNotActive {
        job_id: String,
        state: ResolutionAssignmentState,
    },
    ResultAlreadySubmitted(String),
    CandidateAlreadyExists(String),
    CandidateTooLarge {
        job_id: String,
        size: u64,
    },
    DuplicateFingerprintJob(String),
    ActiveJobLimitExceeded,
    NoOutstandingQuestion(String),
    StaleQuestionGeneration {
        job_id: String,
        expected: u32,
        received: u32,
    },
    AnswerBindingMismatch {
        job_id: String,
        detail: String,
    },
    NotSubmittedWithoutCandidate(String),
}

impl std::fmt::Display for ResolutionOpError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::UnknownJob(job_id) => write!(formatter, "unknown resolution job {job_id}"),
            Self::JobNotActive { job_id, state } => write!(
                formatter,
                "resolution job {job_id} is not active (state {state:?}); operation refused"
            ),
            Self::ResultAlreadySubmitted(job_id) => {
                write!(
                    formatter,
                    "resolution job {job_id} already has a submitted result"
                )
            }
            Self::CandidateAlreadyExists(path) => write!(
                formatter,
                "candidate file {path} already exists; the destination is create-new"
            ),
            Self::CandidateTooLarge { job_id, size } => write!(
                formatter,
                "candidate for {job_id} is {size} bytes, exceeding the {} byte bound",
                feanorfs_common::RESOLUTION_MAX_CANDIDATE_BYTES
            ),
            Self::DuplicateFingerprintJob(fingerprint) => write!(
                formatter,
                "another non-terminal resolution job already exists for conflict fingerprint \
                 {fingerprint}; duplicate preparation refused"
            ),
            Self::ActiveJobLimitExceeded => write!(
                formatter,
                "resolution store holds {RESOLUTION_MAX_JOBS} non-terminal jobs; preparation refused"
            ),
            Self::NoOutstandingQuestion(job_id) => {
                write!(
                    formatter,
                    "resolution job {job_id} has no outstanding human question"
                )
            }
            Self::StaleQuestionGeneration {
                job_id,
                expected,
                received,
            } => write!(
                formatter,
                "answer for {job_id} references stale question generation {received} \
                 (current {expected}); the escalation was superseded"
            ),
            Self::AnswerBindingMismatch { job_id, detail } => {
                write!(
                    formatter,
                    "answer for {job_id} does not bind the stored assignment: {detail}"
                )
            }
            Self::NotSubmittedWithoutCandidate(job_id) => write!(
                formatter,
                "resolution job {job_id} is not in a submitted-without-candidate state; \
                 put_candidate refused"
            ),
        }
    }
}

impl std::error::Error for ResolutionOpError {}

/// Assignment lifecycle of one resolution job (durable and explicit).
///
/// `Active` is the only working state (it may carry a submitted result);
/// `PublicationUncertain` marks an apply whose CAS may have won; every other
/// state is terminal and never transitions again.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResolutionAssignmentState {
    Active,
    /// A guarded apply is in flight: the durable journal exists and the CAS
    /// may or may not have won. Recovered on the next store load; never
    /// evicted by trim.
    PublicationUncertain,
    Revoked,
    Superseded,
    Completed,
    /// Recovery failed closed: the CAS did not win (or the journal is
    /// missing/corrupt), so nothing was published and the conflict survives.
    Stale,
    /// A human answered `Defer` (or `defer_resolution` was called); the
    /// conflict is preserved for later manual action.
    Deferred,
    /// A human chose `KeepUnresolved`; the conflict stays unresolved.
    KeepUnresolved,
}

impl ResolutionAssignmentState {
    /// Whether the assignment is terminal: it never transitions again and
    /// trim may evict it.
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Revoked
                | Self::Superseded
                | Self::Completed
                | Self::Stale
                | Self::Deferred
                | Self::KeepUnresolved
        )
    }
}

/// Enforced assignment-state transition map. Every state mutation in the
/// engine routes through here so a buggy or corrupt caller can never reach a
/// state that contradicts the durable evidence:
///
/// ```text
/// Active               → Active (result recorded / answer routed)
///                      → PublicationUncertain (guarded apply in flight)
///                      → Revoked | Superseded (assignment cancelled)
///                      → Deferred | KeepUnresolved (human answer / defer)
/// PublicationUncertain → Completed (journal + bookkeeping prove the CAS won)
///                      → Stale (recovery fail-closed: the CAS did not win)
///                      → Active (in-process CAS failure revert, journal
///                                already deleted)
/// Revoked | Superseded | Completed | Deferred | KeepUnresolved | Stale
///                      → terminal: no outgoing transitions
/// ```
///
/// `Completed` is only ever reached through `PublicationUncertain`: the
/// guarded apply marks the record uncertain before its single CAS and only
/// completes after the durable journal + bookkeeping confirm the CAS won
/// ("submitted-with-applied" therefore always passes through the uncertain
/// gate).
pub(super) fn assert_state_transition(
    from: ResolutionAssignmentState,
    to: ResolutionAssignmentState,
) -> Result<()> {
    use ResolutionAssignmentState::*;
    let allowed = matches!(
        (from, to),
        (Active, Active)
            | (Active, PublicationUncertain)
            | (Active, Revoked)
            | (Active, Superseded)
            | (Active, Deferred)
            | (Active, KeepUnresolved)
            | (PublicationUncertain, Completed)
            | (PublicationUncertain, Stale)
            | (PublicationUncertain, Active)
    );
    ensure!(
        allowed,
        "invalid resolution assignment state transition {from:?} → {to:?}"
    );
    Ok(())
}

/// One persisted resolution job record.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PersistedResolutionJob {
    pub schema_version: u32,
    pub job: ResolutionJob,
    pub assignment_state: ResolutionAssignmentState,
    pub created_at_ms: i64,
    /// Verification evidence time recorded at submit (freshness bound).
    pub verified_at_ms: Option<i64>,
    /// At most one submitted result (replay is rejected).
    pub result: Option<ResolutionResult>,
    /// Monotonic per-fingerprint question generation of the escalation this
    /// job carries (0 when no question was ever recorded). Every human
    /// answer must reference the exact generation.
    #[serde(default)]
    pub question_generation: u32,
    /// Exact locally accepted answer, retained for publication retries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub human_answer: Option<HumanResolutionAnswer>,
    /// Signal publication receipt; this is not a peer read acknowledgement.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answer_message_id: Option<String>,
}

impl PersistedResolutionJob {
    pub(super) fn evictable(&self) -> bool {
        self.assignment_state.is_terminal()
            && (self.human_answer.is_none() || self.answer_message_id.is_some())
    }
}

/// Durable resolution state file (schema-versioned, advisory lock, atomic
/// replacement, bounded).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ResolutionStateFile {
    pub schema_version: u32,
    pub jobs: Vec<PersistedResolutionJob>,
}

impl ResolutionStateFile {
    fn fresh() -> Self {
        Self {
            schema_version: RESOLUTION_STORE_SCHEMA_VERSION,
            jobs: Vec::new(),
        }
    }

    /// Evicts only TERMINAL records (oldest first) so the store stays
    /// bounded without ever dropping an in-flight, uncertain, or working
    /// assignment or unsent human answer. Admission refuses when retained
    /// records already fill the bound.
    fn trim(&mut self) {
        if self.jobs.len() <= RESOLUTION_MAX_JOBS {
            return;
        }
        let mut terminal: Vec<PersistedResolutionJob> = self
            .jobs
            .iter()
            .filter(|record| record.evictable())
            .cloned()
            .collect();
        terminal.sort_by_key(|record| record.created_at_ms);
        terminal.reverse();
        let non_terminal = self.jobs.len() - terminal.len();
        let keep = RESOLUTION_MAX_JOBS.saturating_sub(non_terminal);
        terminal.truncate(keep);
        let mut kept: Vec<PersistedResolutionJob> = self
            .jobs
            .iter()
            .filter(|record| !record.evictable())
            .cloned()
            .collect();
        kept.extend(terminal);
        self.jobs = kept;
    }
}

/// Crash-safe resolution job store.
pub struct ResolutionStore {
    inner: DurableJson<ResolutionStateFile>,
}

impl ResolutionStore {
    /// Opens (creating when absent) the orchestrator resolution store for a
    /// workspace. Corrupt or unsupported-schema state fails closed.
    pub fn open(base: &Path) -> Result<Self> {
        let dir = crate::workspace_layout::ensure_workspace_state(base)?.join("orchestrator");
        let inner = DurableJson::open(&dir, RESOLUTION_STORE_FILE, ResolutionStateFile::fresh())?;
        inner.with_read(|state| {
            ensure!(
                state.schema_version == RESOLUTION_STORE_SCHEMA_VERSION,
                "unsupported resolution store schema {} (expected {RESOLUTION_STORE_SCHEMA_VERSION}); \
                 do not infer resolution state from artifacts alone",
                state.schema_version
            );
            Ok(())
        })?;
        Ok(Self { inner })
    }

    pub fn load(&self) -> Result<ResolutionStateFile> {
        self.inner.with_read(|state| {
            ensure!(
                state.schema_version == RESOLUTION_STORE_SCHEMA_VERSION,
                "unsupported resolution store schema {}",
                state.schema_version
            );
            let mut state = state.clone();
            for record in &mut state.jobs {
                // Evidence persisted by older producers stored the raw 32-hex
                // job id among `input_hashes`; current evidence stores
                // `blake3(job_id)`. Normalize first so either spelling loads.
                if let Some(result) = &mut record.result {
                    normalize_result_evidence(result);
                }
                if let Some(answer) = &mut record.human_answer {
                    normalize_answer_evidence(answer);
                }
            }
            // Fails closed on any corrupt or mixed-version record: a job or
            // stored result that no longer validates is never trusted.
            for record in &state.jobs {
                validate_resolution_job(&record.job).with_context(|| {
                    format!("corrupt resolution job record {}", record.job.job_id)
                })?;
                if let Some(result) = &record.result {
                    validate_resolution_result(result).with_context(|| {
                        format!("corrupt resolution result record {}", record.job.job_id)
                    })?;
                }
                if let Some(answer) = &record.human_answer {
                    validate_human_resolution_answer(answer)?;
                    ensure!(
                        answer.job_id == record.job.job_id
                            && answer.assignment_id == record.job.assignment_id
                            && answer.attempt == record.job.attempt
                            && answer.conflict_fingerprint == record.job.conflict_fingerprint
                            && answer.question_generation == record.question_generation,
                        "stored human answer does not match its resolution job"
                    );
                }
                if let Some(message_id) = &record.answer_message_id {
                    ensure!(
                        record.human_answer.is_some() && feanorfs_common::is_valid_hash(message_id),
                        "invalid human answer publication receipt"
                    );
                }
            }
            Ok(state)
        })
    }

    pub fn update(
        &self,
        f: impl FnOnce(&mut ResolutionStateFile) -> Result<()>,
    ) -> Result<ResolutionStateFile> {
        self.inner.with_write(|state| {
            ensure!(
                state.schema_version == RESOLUTION_STORE_SCHEMA_VERSION,
                "unsupported resolution store schema {}",
                state.schema_version
            );
            f(state)?;
            state.schema_version = RESOLUTION_STORE_SCHEMA_VERSION;
            state.trim();
            ensure!(
                state.jobs.len() <= RESOLUTION_MAX_JOBS,
                "resolution store is full; publish pending answers or finish active jobs first"
            );
            Ok(())
        })?;
        self.load()
    }

    pub(super) fn load_job(&self, job_id: &str) -> Result<PersistedResolutionJob> {
        self.load()?
            .jobs
            .into_iter()
            .find(|record| record.job.job_id == job_id)
            .with_context(|| format!("unknown resolution job {job_id}"))
    }

    pub(super) fn find_mut<'a>(
        state: &'a mut ResolutionStateFile,
        job_id: &str,
    ) -> Result<&'a mut PersistedResolutionJob> {
        state
            .jobs
            .iter_mut()
            .find(|record| record.job.job_id == job_id)
            .with_context(|| format!("unknown resolution job {job_id}"))
    }

    #[cfg(test)]
    pub fn path(&self) -> &Path {
        self.inner.state_path.as_path()
    }
}

/// Canonical portable relative path (under the protected state root) of the
/// immutable candidate file for one job/attempt.
#[must_use]
pub fn candidate_path_for(job_id: &str, attempt: u32) -> String {
    format!("orchestrator/resolution/jobs/{job_id}/candidate-{attempt}.bin")
}

/// Directory holding one job's immutable files (job.json + candidate).
pub fn resolution_jobs_dir(base: &Path) -> Result<PathBuf> {
    Ok(crate::workspace_layout::ensure_workspace_state(base)?.join("orchestrator/resolution/jobs"))
}

pub(super) fn job_dir(base: &Path, job_id: &str) -> Result<PathBuf> {
    Ok(resolution_jobs_dir(base)?.join(job_id))
}

pub(super) fn now_ms() -> i64 {
    feanorfs_common::now_unix_ms()
}
