use super::*;
/// Canonical evidence spelling for the job-id input: `blake3(job_id)`.
fn job_id_input_hash(job_id: &str) -> String {
    feanorfs_common::hash_bytes(job_id.as_bytes())
}

/// Rewrites the legacy spelling of one input hash. Evidence persisted before
/// the canonical digest stored the raw 32-hex `job_id`; only that exact value
/// is rewritten, so an unrelated 32-hex string still fails validation.
fn normalize_legacy_input_hash(job_id: &str, input: &mut String) {
    if input.len() == 32 && input == job_id {
        *input = job_id_input_hash(job_id);
    }
}

fn normalize_verification_input_hashes(job_id: &str, verification: &mut VerificationSummary) {
    for input in &mut verification.input_hashes {
        normalize_legacy_input_hash(job_id, input);
    }
}

pub(super) fn normalize_result_evidence(result: &mut ResolutionResult) {
    normalize_verification_input_hashes(&result.job_id, &mut result.verification);
}

pub(super) fn normalize_answer_evidence(answer: &mut HumanResolutionAnswer) {
    if let Some(verification) = &mut answer.verification {
        normalize_verification_input_hashes(&answer.job_id, verification);
    }
}

/// Engine execution of the fixed inline verification policy for a
/// `candidate_ready` result: reads the immutable candidate file (typed open
/// plus rehash) and records real evidence, returning the verified bytes and
/// the evidence summary. A typed stale error rejects any failed check.
pub(super) async fn verify_candidate_for_submit(
    ctx: &SyncCtx<'_>,
    job: &PersistedResolutionJob,
    candidate: &CandidateDescriptor,
) -> Result<(Vec<u8>, VerificationSummary)> {
    let bytes = crate::snapshot::read_candidate_file(ctx, &candidate.path, candidate).await?;
    let summary = inline_verify_candidate(&job.job, &bytes, candidate)?;
    Ok((bytes, summary))
}

/// The honest verifiable check set the engine records for a candidate:
/// descriptor bytes match, the output path is allowed, the size is bounded,
/// and the descriptor is consistent with the engine-owned destination.
pub(super) fn inline_verify_candidate(
    job: &ResolutionJob,
    bytes: &[u8],
    candidate: &CandidateDescriptor,
) -> Result<VerificationSummary> {
    let observed_hash = feanorfs_common::hash_bytes(bytes);
    let path_allowed = job
        .allowed_output_paths
        .iter()
        .any(|allowed| allowed == &job.conflict.path);
    let checks = if candidate.deleted {
        // A deletion candidate carries no bytes: the marker file must be
        // empty or absent, and the descriptor (already validated) must be
        // consistent with the engine-owned destination.
        vec![
            VerificationCheck {
                name: "candidate_bytes_match_descriptor".to_string(),
                passed: bytes.is_empty() && candidate.hash.is_empty() && candidate.size == 0,
                detail: Some(format!(
                    "deleted candidate observed {} bytes; descriptor carries no hash/size",
                    bytes.len()
                )),
            },
            VerificationCheck {
                name: "candidate_within_allowed_output_paths".to_string(),
                passed: path_allowed,
                detail: Some(format!(
                    "output path '{}' within allowed outputs [{}]",
                    job.conflict.path,
                    job.allowed_output_paths.join(", ")
                )),
            },
            VerificationCheck {
                name: "candidate_size_bounded".to_string(),
                passed: bytes.is_empty(),
                detail: Some("deleted candidate must carry no bytes".to_string()),
            },
            VerificationCheck {
                name: "candidate_descriptor_consistent".to_string(),
                passed: candidate.path == job.candidate_destination.path,
                detail: Some(format!(
                    "descriptor path {} equals the engine destination {}",
                    candidate.path, job.candidate_destination.path
                )),
            },
        ]
    } else {
        let bytes_match = bytes.len() == candidate.size as usize && observed_hash == candidate.hash;
        let size_bounded = bytes.len() as u64 <= feanorfs_common::RESOLUTION_MAX_CANDIDATE_BYTES;
        let descriptor_consistent = candidate.path == job.candidate_destination.path
            && (candidate.mode == 0 || candidate.mode == EXECUTABLE_MODE)
            && !candidate.deleted;
        vec![
            VerificationCheck {
                name: "candidate_bytes_match_descriptor".to_string(),
                passed: bytes_match,
                detail: Some(format!(
                    "observed {} bytes hashing {observed_hash}, descriptor {} bytes hashing {}",
                    bytes.len(),
                    candidate.size,
                    candidate.hash
                )),
            },
            VerificationCheck {
                name: "candidate_within_allowed_output_paths".to_string(),
                passed: path_allowed,
                detail: Some(format!(
                    "output path '{}' within allowed outputs [{}]",
                    job.conflict.path,
                    job.allowed_output_paths.join(", ")
                )),
            },
            VerificationCheck {
                name: "candidate_size_bounded".to_string(),
                passed: size_bounded,
                detail: Some(format!(
                    "{} bytes within the {} byte bound",
                    bytes.len(),
                    feanorfs_common::RESOLUTION_MAX_CANDIDATE_BYTES
                )),
            },
            VerificationCheck {
                name: "candidate_descriptor_consistent".to_string(),
                passed: descriptor_consistent,
                detail: Some(format!(
                    "descriptor path {} equals the engine destination {}",
                    candidate.path, job.candidate_destination.path
                )),
            },
        ]
    };
    let passed = checks.iter().all(|check| check.passed);
    let summary = VerificationSummary {
        status: if passed {
            VerificationStatus::Passed
        } else {
            VerificationStatus::Failed
        },
        summary: "engine inline verification policy executed at submit".to_string(),
        policy_id: Some(RESOLUTION_VERIFICATION_POLICY_ID.to_string()),
        policy_version: 1,
        tool_ref: None,
        input_hashes: vec![
            job_id_input_hash(&job.job_id),
            job.conflict_fingerprint.clone(),
        ],
        output_hash: Some(observed_hash),
        checks,
    };
    if !passed {
        let kind = if candidate.deleted {
            ResolutionStaleKind::CandidateSizeMismatch
        } else if !summary.checks[0].passed {
            ResolutionStaleKind::CandidateHashMismatch
        } else if !summary.checks[2].passed {
            ResolutionStaleKind::CandidateSizeMismatch
        } else {
            ResolutionStaleKind::CandidatePathMismatch
        };
        return Err(anyhow::Error::new(StalePublication {
            kind,
            detail: format!("candidate failed the engine inline verification policy: {summary:?}"),
        }));
    }
    Ok(summary)
}

/// Engine evidence for outcomes that carry no candidate bytes (the policy
/// asserts that no candidate was required by the outcome).
pub(super) fn inline_verify_no_candidate(
    job: &ResolutionJob,
    result: &ResolutionResult,
) -> VerificationSummary {
    VerificationSummary {
        status: result.verification.status,
        summary: "engine inline verification policy executed at submit (no candidate bytes)"
            .to_string(),
        policy_id: Some(RESOLUTION_VERIFICATION_POLICY_ID.to_string()),
        policy_version: 1,
        tool_ref: None,
        input_hashes: vec![
            job_id_input_hash(&job.job_id),
            job.conflict_fingerprint.clone(),
        ],
        output_hash: None,
        checks: vec![VerificationCheck {
            name: "no_candidate_required".to_string(),
            passed: true,
            detail: Some(format!(
                "outcome {:?} carries no candidate bytes",
                result.outcome
            )),
        }],
    }
}
