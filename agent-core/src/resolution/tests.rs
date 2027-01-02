use super::apply::*;
use super::store::*;
use super::*;
use crate::api::ApiClient;
use crate::durable::{set_atomic_faults, AtomicFaults};
use crate::snapshot::{
    clear_publish_crash, inject_publish_crash, SnapshotInput, TestPublishCrashPoint,
};
use crate::work::{WorkProposalRecord, WorkStore, WorkTaskRecord};
use crate::{LocalHub, SnapshotEngine, SwapHeadResult, SyncCtx};
use feanorfs_common::resolution_contract::{
    HumanResolutionAnswer, HumanResolutionOption, HumanResolutionReason,
};
use feanorfs_common::{
    hash_bytes, work_contract::WorkScope, ConcurrentEdit, ConflictIdentity, ConflictKind,
    FileState, LegacyPolicy, VerificationStatus, VerificationSummary, WorkTaskState,
};
use std::collections::HashMap;
use std::io::Write as _;
use std::sync::Arc;

struct Harness {
    _hub_data: tempfile::TempDir,
    base: tempfile::TempDir,
    api: ApiClient,
    db: crate::local::ClientDb,
}

fn hex64(byte: u8) -> String {
    std::iter::repeat_n(char::from(byte), 64).collect()
}

async fn setup() -> Harness {
    let hub_data = tempfile::tempdir().unwrap();
    let base = tempfile::tempdir().unwrap();
    let hub = LocalHub::open(hub_data.path().to_path_buf(), None)
        .await
        .unwrap();
    let api = ApiClient::local(Arc::clone(&hub), None);
    let state = crate::workspace_layout::ensure_workspace_state(base.path()).unwrap();
    let db = crate::local::ClientDb::new(&state).await.unwrap();
    Harness {
        _hub_data: hub_data,
        base,
        api,
        db,
    }
}

impl Harness {
    fn ctx(&self) -> SyncCtx<'_> {
        SyncCtx::with_format_version(
            &self.api,
            &self.db,
            self.base.path(),
            "workspace",
            Some("shared-key"),
            LegacyPolicy::Reject,
            3,
        )
    }
}

fn file_state(path: &str, content: &[u8], mode: u32) -> FileState {
    FileState {
        path: path.to_string(),
        hash: hash_bytes(content),
        size: content.len() as u64,
        mtime: 1,
        deleted: false,
        mode,
    }
}

fn edit_edit(path: &str) -> ConcurrentEdit {
    ConcurrentEdit::new(
        path.to_string(),
        Some(file_state(path, b"base-content", 0)),
        Some(file_state(path, b"ours-content", 0)),
        Some(file_state(path, b"theirs-content", 0)),
    )
}

async fn publish_conflict_head(ctx: &SyncCtx<'_>, edit: &ConcurrentEdit) -> String {
    let engine = SnapshotEngine::new(ctx);
    let id = engine
        .write(SnapshotInput {
            files: &HashMap::new(),
            conflicts: std::slice::from_ref(edit),
            parents: vec![],
            author: "test",
            message: None,
        })
        .await
        .unwrap();
    let expected = ctx.api.get_head("workspace").await.unwrap();
    match ctx
        .api
        .swap_head("workspace", expected.as_deref(), &id)
        .await
        .unwrap()
    {
        SwapHeadResult::Swapped => id,
        _ => panic!("head must swap"),
    }
}

async fn upload_legs(ctx: &SyncCtx<'_>) {
    for content in [
        b"base-content".as_slice(),
        b"ours-content",
        b"theirs-content",
    ] {
        ctx.api
            .upload_object("workspace", &hash_bytes(content), content.to_vec())
            .await
            .unwrap();
    }
}

async fn register_conflict(ctx: &SyncCtx<'_>, head: &str, edit: &ConcurrentEdit) -> PathBuf {
    let engine = SnapshotEngine::new(ctx);
    let snapshot = engine.load_snapshot(head).await.unwrap();
    let identity = crate::conflict_artifacts::conflict_identity_from_edit(
        ctx.workspace_id(),
        head,
        head,
        &snapshot.root,
        edit,
        ConflictKind::EditEdit,
        &IdentityBinding::default(),
    );
    let fingerprint = compute_conflict_identity_fingerprint(&identity);
    let dir = ctx.state_dir().unwrap().join("conflicts/test-1");
    std::fs::create_dir_all(&dir).unwrap();
    ctx.db
        .upsert_conflict_fingerprinted(
            &edit.path,
            &ConflictKind::EditEdit,
            &dir.to_string_lossy(),
            1,
            &identity,
            &fingerprint,
        )
        .await
        .unwrap();
    dir
}

fn seed_proposal(
    agent: &str,
    path: &str,
    intent_id: &str,
    causal_base: Option<String>,
) -> WorkProposalRecord {
    WorkProposalRecord {
        agent: agent.to_string(),
        sequence: 1,
        intent_message_id: intent_id.to_string(),
        coordinator: Some("human".to_string()),
        causal_base,
        original_scope: WorkScope {
            paths: vec![path.to_string()],
            concerns: vec![],
            dependencies: vec![],
        },
        scope: WorkScope {
            paths: vec![path.to_string()],
            concerns: vec![],
            dependencies: vec![],
        },
        state: WorkTaskState::Accepted,
        capabilities: vec!["edit".to_string()],
        decision: None,
        superseded_decisions: vec![],
        amendments: vec![],
        accepted_overlap: vec![],
        verification: None,
        inspected_snapshot: None,
        outcome: None,
        reason: None,
        source_message_id: intent_id.to_string(),
        author_restore: None,
        updated_at_ms: 1,
    }
}

async fn seed_accepted(ctx: &SyncCtx<'_>, task_id: &str, proposals: Vec<WorkProposalRecord>) {
    let store = WorkStore::open(ctx.base).unwrap();
    store
        .update(|state| {
            state.incomplete = false;
            state.tasks = vec![WorkTaskRecord {
                task_id: task_id.to_string(),
                proposals,
                updated_at_ms: 1,
            }];
            Ok(())
        })
        .unwrap();
}

fn result_for(job: &ResolutionJob, bytes: &[u8]) -> ResolutionResult {
    ResolutionResult {
        schema_version: RESOLUTION_SCHEMA_VERSION,
        outcome: ResolutionOutcome::CandidateReady,
        job_id: job.job_id.clone(),
        assignment_id: job.assignment_id.clone(),
        attempt: job.attempt,
        owner: job.owner.clone(),
        conflict_fingerprint: job.conflict_fingerprint.clone(),
        candidate: Some(CandidateDescriptor {
            path: job.candidate_destination.path.clone(),
            hash: hash_bytes(bytes),
            size: bytes.len() as u64,
            mode: 0,
            deleted: false,
        }),
        verification: VerificationSummary {
            status: VerificationStatus::Passed,
            summary: "resolver tests passed".to_string(),
            ..VerificationSummary::default()
        },
        diagnostics: vec![],
        question: None,
        human_reason: None,
        question_generation: 0,
        safe_options: vec![],
    }
}

fn write_candidate(job: &ResolutionJob, state_root: &Path, bytes: &[u8]) {
    let abs = state_root.join(&job.candidate_destination.path);
    std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
    let mut file = std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&abs)
        .unwrap();
    file.write_all(bytes).unwrap();
    file.sync_all().unwrap();
}

fn stale_kind(outcome: &ResolutionApplyOutcome) -> ResolutionStaleKind {
    match outcome {
        ResolutionApplyOutcome::Stale { kind, .. } => *kind,
        other => panic!("expected stale outcome, got {other:?}"),
    }
}

async fn head_of(ctx: &SyncCtx<'_>) -> String {
    ctx.api.get_head("workspace").await.unwrap().unwrap()
}

async fn conflict_survives(ctx: &SyncCtx<'_>, head: &str, path: &str) {
    let engine = SnapshotEngine::new(ctx);
    let state = engine.load_state(head).await.unwrap();
    assert!(
        state.conflicts.iter().any(|conflict| conflict.path == path),
        "conflict at {path} must survive unchanged"
    );
}

const PATH: &str = "src/main.rs";
const CANDIDATE: &[u8] = b"reconciled content";

async fn prepared_job(ctx: &SyncCtx<'_>, path: &str) -> (String, ResolutionJob) {
    upload_legs(ctx).await;
    let edit = edit_edit(path);
    let head = publish_conflict_head(ctx, &edit).await;
    register_conflict(ctx, &head, &edit).await;
    seed_accepted(
        ctx,
        "parser-impl",
        vec![seed_proposal("agent-a", path, &hex64(b'a'), None)],
    )
    .await;
    let job = prepare_resolution_job(
        ctx,
        path,
        PreventionReason::Exhausted {
            detail: "no bounded prevention path remains".to_string(),
        },
    )
    .await
    .unwrap();
    (head, job)
}

#[tokio::test]
async fn prepare_submit_apply_publishes_exact_candidate() {
    let h = setup().await;
    let ctx = h.ctx();
    let (head, job) = prepared_job(&ctx, PATH).await;
    assert_eq!(job.owner, "agent-a");
    assert_eq!(job.conflict.path, PATH);
    assert!(job.conflict.is_automatic());
    assert!(job.conflict_fingerprint.len() == 64);
    assert!(!ctx.base.join(PATH).exists());

    let state_root = ctx.state_dir().unwrap();
    write_candidate(&job, &state_root, CANDIDATE);
    let result = result_for(&job, CANDIDATE);
    submit_resolution_result(&ctx, &job.job_id, result)
        .await
        .unwrap();

    // Submission never mutates worktree, conflict registry, artifacts, or head.
    assert!(!ctx.base.join(PATH).exists());
    assert!(ctx.db.get_conflict_record(PATH).await.unwrap().is_some());
    assert_eq!(head_of(&ctx).await, head);
    assert!(state_root.join(&job.candidate_destination.path).is_file());

    let outcome = apply_resolution_job(&ctx, &job.job_id).await.unwrap();
    let ResolutionApplyOutcome::Published { head: new_head } = outcome else {
        panic!("expected published, got {outcome:?}");
    };
    assert_ne!(new_head, head);

    let engine = SnapshotEngine::new(&ctx);
    let state = engine.load_state(&new_head).await.unwrap();
    assert!(state.conflicts.iter().all(|conflict| conflict.path != PATH));
    assert!(state.files.contains_key(PATH));
    assert_eq!(state.files[PATH].size, CANDIDATE.len() as u64);
    assert!(!state.files[PATH].deleted);

    // Confirmed success recorded typed history and cleaned the job.
    assert!(ctx.db.get_conflict_record(PATH).await.unwrap().is_none());
    let history = ctx.db.list_conflict_resolutions().await.unwrap();
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].method, "candidate");
    assert_eq!(history[0].resolver, "agent-a");
    assert_eq!(
        history[0].source_file_hash.as_deref(),
        Some(hash_bytes(CANDIDATE).as_str())
    );
    let store = ResolutionStore::open(ctx.base).unwrap();
    let record = store.load_job(&job.job_id).unwrap();
    assert_eq!(
        record.assignment_state,
        ResolutionAssignmentState::Completed
    );
    // The immutable job directory was cleaned up after confirmed success.
    assert!(!state_root
        .join("orchestrator/resolution/jobs")
        .join(&job.job_id)
        .exists());
    // Worktree stays untouched by automatic resolution.
    assert!(!ctx.base.join(PATH).exists());
}

#[tokio::test]
async fn prepare_refuses_no_conflict_and_legacy_records() {
    let h = setup().await;
    let ctx = h.ctx();
    seed_accepted(
        &ctx,
        "parser-impl",
        vec![seed_proposal("agent-a", PATH, &hex64(b'a'), None)],
    )
    .await;
    // A head exists but carries no conflict for the path.
    let empty = SnapshotEngine::new(&ctx)
        .write(SnapshotInput {
            files: &HashMap::new(),
            conflicts: &[],
            parents: vec![],
            author: "test",
            message: None,
        })
        .await
        .unwrap();
    ctx.api.swap_head("workspace", None, &empty).await.unwrap();
    let error = prepare_resolution_job(
        &ctx,
        PATH,
        PreventionReason::Exhausted {
            detail: "no bounded prevention path remains".to_string(),
        },
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("no current conflict"));

    // A legacy unfingerprinted record can never enter automatic prepare.
    upload_legs(&ctx).await;
    let edit = edit_edit(PATH);
    let head = publish_conflict_head(&ctx, &edit).await;
    let dir = ctx.state_dir().unwrap().join("conflicts/legacy");
    std::fs::create_dir_all(&dir).unwrap();
    ctx.db
        .upsert_conflict(
            PATH,
            &ConflictKind::EditEdit,
            &dir.to_string_lossy(),
            1,
            crate::state::ConflictRecordStatus::Pending,
        )
        .await
        .unwrap();
    let error = prepare_resolution_job(
        &ctx,
        PATH,
        PreventionReason::Exhausted {
            detail: "no bounded prevention path remains".to_string(),
        },
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("legacy unfingerprinted record"));
    let _ = head;
}

#[tokio::test]
async fn prepare_refuses_without_typed_prevention_reason() {
    let h = setup().await;
    let ctx = h.ctx();
    let (_head, _job) = prepared_job(&ctx, PATH).await;
    let error = prepare_resolution_job(
        &ctx,
        PATH,
        PreventionReason::Exhausted {
            detail: "   ".to_string(),
        },
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("typed prevention"));
}

#[tokio::test]
async fn submit_rejects_replay_wrong_binding_and_mutated_candidate() {
    let h = setup().await;
    let ctx = h.ctx();
    let (_head, job) = prepared_job(&ctx, PATH).await;
    let state_root = ctx.state_dir().unwrap();
    write_candidate(&job, &state_root, CANDIDATE);
    let result = result_for(&job, CANDIDATE);

    // Wrong owner.
    let mut wrong_owner = result.clone();
    wrong_owner.owner = "intruder".to_string();
    assert!(submit_resolution_result(&ctx, &job.job_id, wrong_owner)
        .await
        .is_err());
    // Wrong attempt.
    let mut wrong_attempt = result.clone();
    wrong_attempt.attempt = 7;
    assert!(submit_resolution_result(&ctx, &job.job_id, wrong_attempt)
        .await
        .is_err());
    // Wrong fingerprint.
    let mut wrong_fp = result.clone();
    wrong_fp.conflict_fingerprint = hex64(b'9');
    assert!(submit_resolution_result(&ctx, &job.job_id, wrong_fp)
        .await
        .is_err());
    // Wrong assignment.
    let mut wrong_assignment = result.clone();
    wrong_assignment.assignment_id = hex64(b'8')[..32].to_string();
    assert!(
        submit_resolution_result(&ctx, &job.job_id, wrong_assignment)
            .await
            .is_err()
    );
    // Mutated candidate descriptor (hash does not match the file).
    let mut mutated = result.clone();
    mutated.candidate.as_mut().unwrap().hash = hash_bytes(b"other bytes");
    let error = submit_resolution_result(&ctx, &job.job_id, mutated)
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("hash") || error.to_string().contains("Candidate"),
        "{error}"
    );
    // Candidate path mismatch.
    let mut wrong_path = result.clone();
    wrong_path.candidate.as_mut().unwrap().path = "orchestrator/other.bin".to_string();
    assert!(submit_resolution_result(&ctx, &job.job_id, wrong_path)
        .await
        .is_err());
    // Oversized result (diagnostics bound).
    let mut oversized = result.clone();
    oversized.diagnostics = vec!["d".repeat(1024); 17];
    assert!(submit_resolution_result(&ctx, &job.job_id, oversized)
        .await
        .is_err());
    // Replay after the valid submission.
    submit_resolution_result(&ctx, &job.job_id, result.clone())
        .await
        .unwrap();
    let error = submit_resolution_result(&ctx, &job.job_id, result)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("replay"));

    // Nothing was published by any of these submissions.
    assert_eq!(
        head_of(&ctx).await,
        ctx.api.get_head("workspace").await.unwrap().unwrap()
    );
    conflict_survives(&ctx, &head_of(&ctx).await, PATH).await;
}

#[tokio::test]
async fn apply_before_submit_is_refused() {
    let h = setup().await;
    let ctx = h.ctx();
    let (head, job) = prepared_job(&ctx, PATH).await;
    let error = apply_resolution_job(&ctx, &job.job_id).await.unwrap_err();
    assert!(error.to_string().contains("no submitted result"));
    assert_eq!(head_of(&ctx).await, head);
    conflict_survives(&ctx, &head, PATH).await;
}

/// Race matrix: mutating the head (signal-only, same root) between
/// prepare and apply yields typed stale and the conflict survives.
#[tokio::test]
async fn race_head_mutation_is_stale_and_conflict_survives() {
    let h = setup().await;
    let ctx = h.ctx();
    let (_head, job) = prepared_job(&ctx, PATH).await;
    let state_root = ctx.state_dir().unwrap();
    write_candidate(&job, &state_root, CANDIDATE);
    submit_resolution_result(&ctx, &job.job_id, result_for(&job, CANDIDATE))
        .await
        .unwrap();

    // Signal-only head: same root, same conflict legs, new snapshot id.
    let edit = edit_edit(PATH);
    let signal = publish_conflict_head(&ctx, &edit).await;
    ctx.api
        .swap_head("workspace", Some(&job.current_snapshot), &signal)
        .await
        .unwrap();

    let outcome = apply_resolution_job(&ctx, &job.job_id).await.unwrap();
    assert_eq!(stale_kind(&outcome), ResolutionStaleKind::HeadChanged);
    // The current conflict survives unchanged; nothing else moved.
    conflict_survives(&ctx, &signal, PATH).await;
    assert!(ctx.db.get_conflict_record(PATH).await.unwrap().is_some());
    assert!(state_root.join(&job.candidate_destination.path).is_file());
    assert!(!ctx.base.join(PATH).exists());
}

/// Race matrix: a head whose conflict legs changed yields typed stale and
/// the changed conflict survives untouched.
#[tokio::test]
async fn race_changed_conflict_head_is_stale_and_survives() {
    let h = setup().await;
    let ctx = h.ctx();
    let (_head, job) = prepared_job(&ctx, PATH).await;
    let state_root = ctx.state_dir().unwrap();
    write_candidate(&job, &state_root, CANDIDATE);
    submit_resolution_result(&ctx, &job.job_id, result_for(&job, CANDIDATE))
        .await
        .unwrap();

    // A concurrent sync changed the ours leg.
    let mut edit = edit_edit(PATH);
    edit.ours = Some(file_state(PATH, b"newer-ours", 0));
    ctx.api
        .upload_object(
            "workspace",
            &hash_bytes(b"newer-ours"),
            b"newer-ours".to_vec(),
        )
        .await
        .unwrap();
    let changed = publish_conflict_head(&ctx, &edit).await;
    ctx.api
        .swap_head("workspace", Some(&job.current_snapshot), &changed)
        .await
        .unwrap();

    let outcome = apply_resolution_job(&ctx, &job.job_id).await.unwrap();
    assert_eq!(stale_kind(&outcome), ResolutionStaleKind::HeadChanged);
    conflict_survives(&ctx, &changed, PATH).await;
    let engine = SnapshotEngine::new(&ctx);
    let state = engine.load_state(&changed).await.unwrap();
    let conflict = state
        .conflicts
        .iter()
        .find(|conflict| conflict.path == PATH)
        .unwrap();
    assert_eq!(
        conflict.ours.as_ref().unwrap().hash,
        hash_bytes(b"newer-ours")
    );
    assert!(ctx.db.get_conflict_record(PATH).await.unwrap().is_some());
}

/// Race matrix: the candidate bytes change after submit.
#[tokio::test]
async fn race_candidate_bytes_mutation_is_stale() {
    let h = setup().await;
    let ctx = h.ctx();
    let (_head, job) = prepared_job(&ctx, PATH).await;
    let state_root = ctx.state_dir().unwrap();
    write_candidate(&job, &state_root, CANDIDATE);
    submit_resolution_result(&ctx, &job.job_id, result_for(&job, CANDIDATE))
        .await
        .unwrap();

    // Mutate the immutable candidate file after submit.
    let abs = state_root.join(&job.candidate_destination.path);
    std::fs::write(&abs, b"mutated candidate bytes").unwrap();

    let outcome = apply_resolution_job(&ctx, &job.job_id).await.unwrap();
    assert_eq!(
        stale_kind(&outcome),
        ResolutionStaleKind::CandidateHashMismatch
    );
    conflict_survives(&ctx, &head_of(&ctx).await, PATH).await;
    assert!(ctx.db.get_conflict_record(PATH).await.unwrap().is_some());
}

/// Race matrix: the candidate is truncated after submit.
#[tokio::test]
async fn race_candidate_size_mutation_is_stale() {
    let h = setup().await;
    let ctx = h.ctx();
    let (_head, job) = prepared_job(&ctx, PATH).await;
    let state_root = ctx.state_dir().unwrap();
    write_candidate(&job, &state_root, CANDIDATE);
    submit_resolution_result(&ctx, &job.job_id, result_for(&job, CANDIDATE))
        .await
        .unwrap();

    // Grow the immutable candidate beyond the engine bound (sparse file
    // keeps this instant).
    let abs = state_root.join(&job.candidate_destination.path);
    let file = std::fs::OpenOptions::new().write(true).open(&abs).unwrap();
    file.set_len(feanorfs_common::RESOLUTION_MAX_CANDIDATE_BYTES + 1)
        .unwrap();
    drop(file);

    let outcome = apply_resolution_job(&ctx, &job.job_id).await.unwrap();
    assert_eq!(
        stale_kind(&outcome),
        ResolutionStaleKind::CandidateSizeMismatch
    );
    conflict_survives(&ctx, &head_of(&ctx).await, PATH).await;
}

/// Race matrix: the candidate file disappears after submit.
#[tokio::test]
async fn race_candidate_missing_is_stale() {
    let h = setup().await;
    let ctx = h.ctx();
    let (_head, job) = prepared_job(&ctx, PATH).await;
    let state_root = ctx.state_dir().unwrap();
    write_candidate(&job, &state_root, CANDIDATE);
    submit_resolution_result(&ctx, &job.job_id, result_for(&job, CANDIDATE))
        .await
        .unwrap();

    let abs = state_root.join(&job.candidate_destination.path);
    std::fs::remove_file(&abs).unwrap();

    let outcome = apply_resolution_job(&ctx, &job.job_id).await.unwrap();
    assert_eq!(stale_kind(&outcome), ResolutionStaleKind::CandidateMissing);
    conflict_survives(&ctx, &head_of(&ctx).await, PATH).await;
}

/// Race matrix: the candidate path resolves through a symlink.
#[cfg(unix)]
#[tokio::test]
async fn race_candidate_symlink_substitution_is_stale() {
    use std::os::unix::fs::symlink;

    let h = setup().await;
    let ctx = h.ctx();
    let (_head, job) = prepared_job(&ctx, PATH).await;
    let state_root = ctx.state_dir().unwrap();
    write_candidate(&job, &state_root, CANDIDATE);
    submit_resolution_result(&ctx, &job.job_id, result_for(&job, CANDIDATE))
        .await
        .unwrap();

    let abs = state_root.join(&job.candidate_destination.path);
    std::fs::remove_file(&abs).unwrap();
    let outside = tempfile::tempdir().unwrap();
    std::fs::write(outside.path().join("secret"), b"outside bytes").unwrap();
    symlink(outside.path().join("secret"), &abs).unwrap();

    let outcome = apply_resolution_job(&ctx, &job.job_id).await.unwrap();
    if stale_kind(&outcome) != ResolutionStaleKind::CandidateSymlink {
        panic!("expected symlink staleness, got {outcome:?}");
    }
    conflict_survives(&ctx, &head_of(&ctx).await, PATH).await;
}

/// Race matrix: the candidate executable mode changes after submit.
#[cfg(unix)]
#[tokio::test]
async fn race_candidate_mode_mutation_is_stale() {
    use std::os::unix::fs::PermissionsExt as _;

    let h = setup().await;
    let ctx = h.ctx();
    let (_head, job) = prepared_job(&ctx, PATH).await;
    let state_root = ctx.state_dir().unwrap();
    write_candidate(&job, &state_root, CANDIDATE);
    submit_resolution_result(&ctx, &job.job_id, result_for(&job, CANDIDATE))
        .await
        .unwrap();

    let abs = state_root.join(&job.candidate_destination.path);
    std::fs::set_permissions(&abs, std::fs::Permissions::from_mode(0o755)).unwrap();

    let outcome = apply_resolution_job(&ctx, &job.job_id).await.unwrap();
    assert_eq!(
        stale_kind(&outcome),
        ResolutionStaleKind::CandidateModeMismatch
    );
    conflict_survives(&ctx, &head_of(&ctx).await, PATH).await;
}

/// Race matrix: the assignment is revoked between prepare and apply.
#[tokio::test]
async fn race_revoked_assignment_is_stale() {
    let h = setup().await;
    let ctx = h.ctx();
    let (_head, job) = prepared_job(&ctx, PATH).await;
    let state_root = ctx.state_dir().unwrap();
    write_candidate(&job, &state_root, CANDIDATE);
    submit_resolution_result(&ctx, &job.job_id, result_for(&job, CANDIDATE))
        .await
        .unwrap();
    revoke_resolution_assignment(&ctx, &job.job_id, false)
        .await
        .unwrap();

    let outcome = apply_resolution_job(&ctx, &job.job_id).await.unwrap();
    assert_eq!(stale_kind(&outcome), ResolutionStaleKind::AssignmentRevoked);
    conflict_survives(&ctx, &head_of(&ctx).await, PATH).await;
    assert!(ctx.db.get_conflict_record(PATH).await.unwrap().is_some());
}

/// Race matrix: a superseded assignment is stale too.
#[tokio::test]
async fn race_superseded_assignment_is_stale() {
    let h = setup().await;
    let ctx = h.ctx();
    let (_head, job) = prepared_job(&ctx, PATH).await;
    let state_root = ctx.state_dir().unwrap();
    write_candidate(&job, &state_root, CANDIDATE);
    submit_resolution_result(&ctx, &job.job_id, result_for(&job, CANDIDATE))
        .await
        .unwrap();
    revoke_resolution_assignment(&ctx, &job.job_id, true)
        .await
        .unwrap();

    let outcome = apply_resolution_job(&ctx, &job.job_id).await.unwrap();
    assert_eq!(stale_kind(&outcome), ResolutionStaleKind::AssignmentRevoked);
    conflict_survives(&ctx, &head_of(&ctx).await, PATH).await;
}

/// Race matrix: verification evidence expires before apply.
#[tokio::test]
async fn race_verification_expiry_is_stale() {
    let h = setup().await;
    let ctx = h.ctx();
    let (_head, job) = prepared_job(&ctx, PATH).await;
    let state_root = ctx.state_dir().unwrap();
    write_candidate(&job, &state_root, CANDIDATE);
    submit_resolution_result(&ctx, &job.job_id, result_for(&job, CANDIDATE))
        .await
        .unwrap();

    // Push the recorded verification time far into the past (simulating a
    // very slow resolver) beyond the fixed 10-minute freshness bound.
    let store = ResolutionStore::open(ctx.base).unwrap();
    store
        .update(|state| {
            let record = ResolutionStore::find_mut(state, &job.job_id)?;
            record.verified_at_ms = Some(now_ms() - (job.verification.timeout_ms as i64) - 1);
            Ok(())
        })
        .unwrap();

    let outcome = apply_resolution_job(&ctx, &job.job_id).await.unwrap();
    assert_eq!(
        stale_kind(&outcome),
        ResolutionStaleKind::VerificationExpired
    );
    conflict_survives(&ctx, &head_of(&ctx).await, PATH).await;
}

/// Lost CAS with an unchanged head: the plan is discarded and ALL
/// validation restarts, then publication succeeds on the fresh pass.
#[tokio::test]
async fn lost_cas_restarts_validation_and_succeeds() {
    let h = setup().await;
    let ctx = h.ctx();
    let (head, job) = prepared_job(&ctx, PATH).await;
    let state_root = ctx.state_dir().unwrap();
    write_candidate(&job, &state_root, CANDIDATE);
    submit_resolution_result(&ctx, &job.job_id, result_for(&job, CANDIDATE))
        .await
        .unwrap();

    crate::snapshot::inject_lost_cas(1, None);
    let outcome = apply_resolution_job(&ctx, &job.job_id).await.unwrap();
    let ResolutionApplyOutcome::Published { head: new_head } = outcome else {
        panic!("expected published after lost-CAS restart, got {outcome:?}");
    };
    assert_ne!(new_head, head);
    let state = SnapshotEngine::new(&ctx)
        .load_state(&new_head)
        .await
        .unwrap();
    assert!(state.conflicts.iter().all(|conflict| conflict.path != PATH));
}

/// Race matrix: lost CAS followed by a signal-only head with the same
/// root → typed stale; the current conflict survives unchanged.
#[tokio::test]
async fn lost_cas_then_signal_only_head_is_stale() {
    let h = setup().await;
    let ctx = h.ctx();
    let (_head, job) = prepared_job(&ctx, PATH).await;
    let state_root = ctx.state_dir().unwrap();
    write_candidate(&job, &state_root, CANDIDATE);
    submit_resolution_result(&ctx, &job.job_id, result_for(&job, CANDIDATE))
        .await
        .unwrap();

    // The signal-only head appears during the CAS window.
    let edit = edit_edit(PATH);
    let signal = publish_conflict_head(&ctx, &edit).await;
    crate::snapshot::inject_lost_cas(1, Some(signal.clone()));

    let outcome = apply_resolution_job(&ctx, &job.job_id).await.unwrap();
    assert_eq!(stale_kind(&outcome), ResolutionStaleKind::HeadChanged);
    conflict_survives(&ctx, &signal, PATH).await;
    assert!(ctx.db.get_conflict_record(PATH).await.unwrap().is_some());
    assert!(!ctx.base.join(PATH).exists());
}

/// Race matrix: lost CAS followed by a changed conflict → typed stale;
/// the changed conflict survives untouched.
#[tokio::test]
async fn lost_cas_then_changed_conflict_is_stale() {
    let h = setup().await;
    let ctx = h.ctx();
    let (_head, job) = prepared_job(&ctx, PATH).await;
    let state_root = ctx.state_dir().unwrap();
    write_candidate(&job, &state_root, CANDIDATE);
    submit_resolution_result(&ctx, &job.job_id, result_for(&job, CANDIDATE))
        .await
        .unwrap();

    let mut edit = edit_edit(PATH);
    edit.theirs = Some(file_state(PATH, b"changed-theirs", 0));
    ctx.api
        .upload_object(
            "workspace",
            &hash_bytes(b"changed-theirs"),
            b"changed-theirs".to_vec(),
        )
        .await
        .unwrap();
    let changed = publish_conflict_head(&ctx, &edit).await;
    crate::snapshot::inject_lost_cas(1, Some(changed.clone()));

    let outcome = apply_resolution_job(&ctx, &job.job_id).await.unwrap();
    assert_eq!(stale_kind(&outcome), ResolutionStaleKind::HeadChanged);
    conflict_survives(&ctx, &changed, PATH).await;
    assert!(ctx.db.get_conflict_record(PATH).await.unwrap().is_some());
}

/// Crash windows: before submit nothing changed; after submit only the
/// private store changed; after a crash mid-apply the conflict survives.
#[tokio::test]
async fn crash_windows_leave_consistent_state() {
    let h = setup().await;
    let ctx = h.ctx();
    let (head, job) = prepared_job(&ctx, PATH).await;
    let state_root = ctx.state_dir().unwrap();

    // Crash before submit: job persisted, nothing else moved.
    assert!(state_root
        .join(&job.candidate_destination.path)
        .parent()
        .unwrap()
        .is_dir());
    let store = ResolutionStore::open(ctx.base).unwrap();
    assert!(store.load_job(&job.job_id).unwrap().result.is_none());
    assert_eq!(head_of(&ctx).await, head);
    conflict_survives(&ctx, &head, PATH).await;
    assert!(ctx.db.get_conflict_record(PATH).await.unwrap().is_some());

    // Crash after submit: result recorded, head/conflict/worktree intact.
    write_candidate(&job, &state_root, CANDIDATE);
    submit_resolution_result(&ctx, &job.job_id, result_for(&job, CANDIDATE))
        .await
        .unwrap();
    assert_eq!(head_of(&ctx).await, head);
    conflict_survives(&ctx, &head, PATH).await;
    assert!(!ctx.base.join(PATH).exists());

    // Crash before CAS: nothing published.
    assert!(store.load_job(&job.job_id).unwrap().result.is_some());
    assert_eq!(head_of(&ctx).await, head);

    // Crash during cleanup: publication confirmed; the job directory may
    // remain but the conflict is resolved and the head moved.
    let outcome = apply_resolution_job(&ctx, &job.job_id).await.unwrap();
    assert!(matches!(outcome, ResolutionApplyOutcome::Published { .. }));
    assert_ne!(head_of(&ctx).await, head);
    assert!(ctx.db.get_conflict_record(PATH).await.unwrap().is_none());
}

/// Cleanup failure after confirmed success never undoes the publication:
/// a crash after Completed leaves the job directory (with journal) which
/// recovery sweeps, and a permission-blocked removal only logs a warning
/// while the Completed state and the publication stand.
#[cfg(unix)]
#[tokio::test]
async fn cleanup_failure_after_success_keeps_publication() {
    use std::os::unix::fs::PermissionsExt as _;

    let h = setup().await;
    let ctx = h.ctx();
    let (head, job) = prepared_job(&ctx, PATH).await;
    let state_root = ctx.state_dir().unwrap();
    write_candidate(&job, &state_root, CANDIDATE);
    submit_resolution_result(&ctx, &job.job_id, result_for(&job, CANDIDATE))
        .await
        .unwrap();

    // Crash after Completed, before artifact/journal cleanup.
    inject_publish_crash(TestPublishCrashPoint::AfterCompleted);
    let error = apply_resolution_job(&ctx, &job.job_id).await.unwrap_err();
    clear_publish_crash();
    assert!(error.to_string().contains("simulated crash"));
    assert_ne!(head_of(&ctx).await, head);

    // Make the job directory unremovable so the recovery sweep's cleanup
    // fails; recovery must still converge (publication stands). The
    // record is already Completed after the crash, so recovery only
    // sweeps the directory.
    let job_dir = state_root
        .join("orchestrator/resolution/jobs")
        .join(&job.job_id);
    std::fs::set_permissions(&job_dir, std::fs::Permissions::from_mode(0o500)).unwrap();
    recover_uncertain_publications(&ctx).await.unwrap();

    let state = SnapshotEngine::new(&ctx)
        .load_state(&head_of(&ctx).await)
        .await
        .unwrap();
    assert!(state.conflicts.iter().all(|conflict| conflict.path != PATH));
    assert!(ctx.db.get_conflict_record(PATH).await.unwrap().is_none());
    let store = ResolutionStore::open(ctx.base).unwrap();
    assert_eq!(
        store.load_job(&job.job_id).unwrap().assignment_state,
        ResolutionAssignmentState::Completed
    );
    // The unremovable directory survives; the next recovery with write
    // permission sweeps it.
    std::fs::set_permissions(&job_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    recover_uncertain_publications(&ctx).await.unwrap();
    assert!(!job_dir.exists());
}

/// Direct guarded-publication unit checks for the deeper typed stale
/// kinds (same head, mutated inputs).
#[tokio::test]
async fn publish_rejects_leg_changes_and_identity_mismatch() {
    let h = setup().await;
    let ctx = h.ctx();
    let (head, job) = prepared_job(&ctx, PATH).await;
    let engine = SnapshotEngine::new(&ctx);
    let snapshot = engine.load_snapshot(&head).await.unwrap();
    let state = engine.objects.get_tree_state(&snapshot.root).await.unwrap();
    let conflict = state
        .conflicts
        .iter()
        .find(|conflict| conflict.path == PATH)
        .unwrap();

    let base_plan = |identity: ConflictIdentity| ResolutionPublication {
        identity: identity.clone(),
        fingerprint: compute_conflict_identity_fingerprint(&identity),
        candidate: None,
        candidate_file: None,
        manual_state: None,
        additional: vec![],
        expected_head: head.clone(),
        author: "test".to_string(),
    };

    // Mutated ours leg.
    let mut identity = crate::conflict_artifacts::conflict_identity_from_edit(
        ctx.workspace_id(),
        &head,
        &head,
        &snapshot.root,
        conflict,
        ConflictKind::EditEdit,
        &IdentityBinding::default(),
    );
    identity.ours.hash = hex64(b'9');
    let error = engine
        .publish_resolution(base_plan(identity))
        .await
        .unwrap_err();
    assert_eq!(
        error.downcast_ref::<StalePublication>().unwrap().kind,
        ResolutionStaleKind::LegsChanged
    );

    // Missing conflict (path differs from the head).
    let mut identity = crate::conflict_artifacts::conflict_identity_from_edit(
        ctx.workspace_id(),
        &head,
        &head,
        &snapshot.root,
        conflict,
        ConflictKind::EditEdit,
        &IdentityBinding::default(),
    );
    identity.path = "src/other.rs".to_string();
    let error = engine
        .publish_resolution(base_plan(identity))
        .await
        .unwrap_err();
    assert_eq!(
        error.downcast_ref::<StalePublication>().unwrap().kind,
        ResolutionStaleKind::ConflictMissing
    );

    // Identity mismatch: the inspected snapshot field no longer matches
    // the head (legs are equal, so only the full identity/fingerprint
    // recomputation can catch it).
    let mut identity = crate::conflict_artifacts::conflict_identity_from_edit(
        ctx.workspace_id(),
        &head,
        &head,
        &snapshot.root,
        conflict,
        ConflictKind::EditEdit,
        &IdentityBinding::default(),
    );
    identity.about_snapshot = hex64(b'f');
    let error = engine
        .publish_resolution(base_plan(identity))
        .await
        .unwrap_err();
    assert_eq!(
        error.downcast_ref::<StalePublication>().unwrap().kind,
        ResolutionStaleKind::IdentityMismatch
    );

    // Stale expected head → lost CAS (single attempt, never a retry).
    let identity = crate::conflict_artifacts::conflict_identity_from_edit(
        ctx.workspace_id(),
        &head,
        &head,
        &snapshot.root,
        conflict,
        ConflictKind::EditEdit,
        &IdentityBinding::default(),
    );
    let mut plan = base_plan(identity);
    plan.expected_head = hex64(b'f');
    let error = engine.publish_resolution(plan).await.unwrap_err();
    assert!(error.downcast_ref::<crate::snapshot::LostCas>().is_some());

    // The conflict is untouched by every refused publication.
    conflict_survives(&ctx, &head, PATH).await;
    let _ = job;
}

/// No-change-required results remove the conflict without touching files.
#[tokio::test]
async fn no_change_required_removes_only_the_conflict() {
    let h = setup().await;
    let ctx = h.ctx();
    let (head, job) = prepared_job(&ctx, PATH).await;
    let mut result = result_for(&job, CANDIDATE);
    result.outcome = ResolutionOutcome::NoChangeRequired;
    result.candidate = None;
    submit_resolution_result(&ctx, &job.job_id, result)
        .await
        .unwrap();

    let outcome = apply_resolution_job(&ctx, &job.job_id).await.unwrap();
    let ResolutionApplyOutcome::Published { head: new_head } = outcome else {
        panic!("expected published, got {outcome:?}");
    };
    assert_ne!(new_head, head);
    let state = SnapshotEngine::new(&ctx)
        .load_state(&new_head)
        .await
        .unwrap();
    assert!(state.conflicts.iter().all(|conflict| conflict.path != PATH));
    // Exactly the matching conflict identity was removed; the file entry
    // survives as an ordinary regular file (no content change).
    assert!(
        state.files.contains_key(PATH),
        "no_change_required must keep the visible file"
    );
}

/// Helper: one `requires_human` result for a job (the engine assigns the
/// question generation at submit).
fn requires_human_result_for(job: &ResolutionJob) -> ResolutionResult {
    ResolutionResult {
        schema_version: RESOLUTION_SCHEMA_VERSION,
        outcome: ResolutionOutcome::RequiresHuman,
        job_id: job.job_id.clone(),
        assignment_id: job.assignment_id.clone(),
        attempt: job.attempt,
        owner: job.owner.clone(),
        conflict_fingerprint: job.conflict_fingerprint.clone(),
        candidate: None,
        verification: VerificationSummary {
            status: VerificationStatus::Unknown,
            summary: "resolver asks the human".to_string(),
            ..VerificationSummary::default()
        },
        diagnostics: vec![],
        question: Some("which side is canonical?".to_string()),
        human_reason: Some(HumanResolutionReason::SemanticAmbiguity),
        question_generation: 0,
        safe_options: vec![
            HumanResolutionOption::KeepUnresolved,
            HumanResolutionOption::Defer,
            HumanResolutionOption::SubmitCandidate,
        ],
    }
}

/// Helper: one typed answer for a job's question.
fn answer_for(
    job: &ResolutionJob,
    generation: u32,
    option: HumanResolutionOption,
) -> HumanResolutionAnswer {
    HumanResolutionAnswer {
        schema_version: RESOLUTION_SCHEMA_VERSION,
        job_id: job.job_id.clone(),
        assignment_id: job.assignment_id.clone(),
        attempt: job.attempt,
        conflict_fingerprint: job.conflict_fingerprint.clone(),
        question_generation: generation,
        chosen_option: option,
        candidate: None,
        verification: None,
    }
}

fn op_error(error: &anyhow::Error) -> &ResolutionOpError {
    error
        .downcast_ref::<ResolutionOpError>()
        .unwrap_or_else(|| panic!("expected a typed ResolutionOpError, got {error}"))
}

/// put_resolution_candidate is bounded, create-new, rehashed, and typed:
/// a second put for the same destination is refused, an oversized stream
/// is refused, an inactive job is refused, and the returned descriptor
/// drives a guarded publication that publishes exactly those bytes.
#[tokio::test]
async fn put_candidate_bounds_create_new_rehash_and_submit() {
    let h = setup().await;
    let ctx = h.ctx();
    let (_head, job) = prepared_job(&ctx, PATH).await;
    let state_root = ctx.state_dir().unwrap();

    let descriptor = put_resolution_candidate(&ctx, &job.job_id, CANDIDATE)
        .await
        .unwrap();
    assert_eq!(descriptor.path, job.candidate_destination.path);
    assert_eq!(descriptor.hash, hash_bytes(CANDIDATE));
    assert_eq!(descriptor.size, CANDIDATE.len() as u64);
    assert!(!descriptor.deleted);
    // The file was written create-new, no-follow, and fsynced.
    let abs = state_root.join(&descriptor.path);
    assert_eq!(std::fs::read(&abs).unwrap(), CANDIDATE);

    // Create-new: a second put is refused typed.
    let error = put_resolution_candidate(&ctx, &job.job_id, CANDIDATE)
        .await
        .unwrap_err();
    assert!(matches!(
        op_error(&error),
        ResolutionOpError::CandidateAlreadyExists(_)
    ));

    // Oversized streams are refused typed.
    let oversized = vec![0u8; feanorfs_common::RESOLUTION_MAX_CANDIDATE_BYTES as usize + 1];
    let error = put_resolution_candidate(&ctx, &job.job_id, &oversized)
        .await
        .unwrap_err();
    assert!(matches!(
        op_error(&error),
        ResolutionOpError::CandidateTooLarge { .. }
    ));

    // Submit with the engine-returned descriptor, then publish exactly
    // those bytes.
    let mut result = result_for(&job, CANDIDATE);
    result.candidate = Some(descriptor.clone());
    submit_resolution_result(&ctx, &job.job_id, result)
        .await
        .unwrap();

    // A job whose result already carries a candidate is no longer a
    // submitted-without-candidate state: put is refused typed.
    let error = put_resolution_candidate(&ctx, &job.job_id, CANDIDATE)
        .await
        .unwrap_err();
    assert!(matches!(
        op_error(&error),
        ResolutionOpError::NotSubmittedWithoutCandidate(_)
    ));

    let outcome = apply_resolution_job(&ctx, &job.job_id).await.unwrap();
    let ResolutionApplyOutcome::Published { head: new_head } = outcome else {
        panic!("expected published, got {outcome:?}");
    };
    let state = SnapshotEngine::new(&ctx)
        .load_state(&new_head)
        .await
        .unwrap();
    assert!(state.conflicts.iter().all(|conflict| conflict.path != PATH));
    assert_eq!(state.files[PATH].size, CANDIDATE.len() as u64);
    assert!(!state.files[PATH].deleted);

    // An inactive job refuses put typed.
    let (_, other) = prepared_job(&ctx, "src/other.rs").await;
    revoke_resolution_assignment(&ctx, &other.job_id, false)
        .await
        .unwrap();
    let error = put_resolution_candidate(&ctx, &other.job_id, CANDIDATE)
        .await
        .unwrap_err();
    assert!(matches!(
        op_error(&error),
        ResolutionOpError::JobNotActive { .. }
    ));
}

/// The engine executes the fixed inline verification policy at submit
/// and records real evidence; a candidate that fails is rejected typed.
#[tokio::test]
async fn submit_engine_verification_records_evidence_and_rejects() {
    let h = setup().await;
    let ctx = h.ctx();
    let (_head, job) = prepared_job(&ctx, PATH).await;
    write_candidate(&job, &ctx.state_dir().unwrap(), CANDIDATE);

    let result = result_for(&job, CANDIDATE);
    let stored = submit_resolution_result(&ctx, &job.job_id, result)
        .await
        .unwrap();
    let evidence = &stored.verification;
    assert_eq!(evidence.status, VerificationStatus::Passed);
    assert_eq!(
        evidence.policy_id.as_deref(),
        Some(feanorfs_common::RESOLUTION_VERIFICATION_POLICY_ID)
    );
    assert_eq!(evidence.policy_version, 1);
    assert_eq!(
        evidence.input_hashes,
        vec![
            feanorfs_common::hash_bytes(job.job_id.as_bytes()),
            job.conflict_fingerprint.clone()
        ]
    );
    assert_eq!(
        evidence.output_hash.as_deref(),
        Some(hash_bytes(CANDIDATE).as_str())
    );
    let names: Vec<&str> = evidence
        .checks
        .iter()
        .map(|check| check.name.as_str())
        .collect();
    assert_eq!(
        names,
        [
            "candidate_bytes_match_descriptor",
            "candidate_within_allowed_output_paths",
            "candidate_size_bounded",
            "candidate_descriptor_consistent",
        ]
    );
    assert!(evidence.checks.iter().all(|check| check.passed));

    // A result whose descriptor claims different bytes is rejected typed
    // (the engine re-verifies from the immutable file).
    let (_head, job2) = prepared_job(&ctx, "src/other.rs").await;
    write_candidate(&job2, &ctx.state_dir().unwrap(), CANDIDATE);
    let mut forged = result_for(&job2, CANDIDATE);
    forged.candidate.as_mut().unwrap().hash = hash_bytes(b"other bytes");
    let error = submit_resolution_result(&ctx, &job2.job_id, forged)
        .await
        .unwrap_err();
    assert_eq!(
        error
            .downcast_ref::<StalePublication>()
            .map(|stale| stale.kind),
        Some(ResolutionStaleKind::CandidateHashMismatch)
    );
}

/// Persisted evidence must accept both spellings of the job-id input:
/// current records store `blake3(job_id)`, while older records stored the
/// raw 32-hex `job_id`. Both must validate and load.
#[tokio::test]
async fn persisted_result_evidence_accepts_legacy_raw_job_id() {
    let h = setup().await;
    let ctx = h.ctx();
    let (_head, job) = prepared_job(&ctx, PATH).await;
    write_candidate(&job, &ctx.state_dir().unwrap(), CANDIDATE);
    submit_resolution_result(&ctx, &job.job_id, result_for(&job, CANDIDATE))
        .await
        .unwrap();

    let canonical = hash_bytes(job.job_id.as_bytes());
    let store = ResolutionStore::open(ctx.base).unwrap();
    let modern = store.load().unwrap();
    let record = modern
        .jobs
        .iter()
        .find(|record| record.job.job_id == job.job_id)
        .unwrap();
    assert_eq!(
        record.result.as_ref().unwrap().verification.input_hashes[0],
        canonical
    );

    // Rewrite only the persisted evidence into the older spelling.
    store
        .update(|state| {
            let record = state
                .jobs
                .iter_mut()
                .find(|record| record.job.job_id == job.job_id)
                .unwrap();
            record.result.as_mut().unwrap().verification.input_hashes[0] = job.job_id.clone();
            Ok(())
        })
        .unwrap();

    let legacy = store.load().unwrap();
    let record = legacy
        .jobs
        .iter()
        .find(|record| record.job.job_id == job.job_id)
        .unwrap();
    assert_eq!(
        record.result.as_ref().unwrap().verification.input_hashes[0],
        canonical,
        "legacy raw job-id evidence is normalized on load"
    );
}

/// Legacy persisted human-answer evidence accepts the raw job-id spelling
/// too; the stored result keeps the canonical digest.
#[tokio::test]
async fn persisted_human_answer_evidence_accepts_legacy_raw_job_id() {
    let h = setup().await;
    let ctx = h.ctx();
    let (_head, job) = prepared_job(&ctx, PATH).await;
    submit_resolution_result(&ctx, &job.job_id, requires_human_result_for(&job))
        .await
        .unwrap();

    let canonical = hash_bytes(job.job_id.as_bytes());
    let store = ResolutionStore::open(ctx.base).unwrap();
    let generation = store.load_job(&job.job_id).unwrap().question_generation;
    let descriptor = put_resolution_candidate(&ctx, &job.job_id, CANDIDATE)
        .await
        .unwrap();
    let mut answer = answer_for(&job, generation, HumanResolutionOption::SubmitCandidate);
    answer.candidate = Some(descriptor);
    answer.verification = Some(VerificationSummary {
        status: VerificationStatus::Passed,
        summary: "legacy resolver evidence".to_string(),
        input_hashes: vec![job.job_id.clone(), job.conflict_fingerprint.clone()],
        ..VerificationSummary::default()
    });
    answer_resolution(&ctx, answer).await.unwrap();

    // Persist the older raw-job-id spelling and prove it still loads.
    store
        .update(|state| {
            let record = state
                .jobs
                .iter_mut()
                .find(|record| record.job.job_id == job.job_id)
                .unwrap();
            record
                .human_answer
                .as_mut()
                .unwrap()
                .verification
                .as_mut()
                .unwrap()
                .input_hashes[0] = job.job_id.clone();
            Ok(())
        })
        .unwrap();

    let loaded = store.load().unwrap();
    let record = loaded
        .jobs
        .iter()
        .find(|record| record.job.job_id == job.job_id)
        .unwrap();
    assert_eq!(
        record
            .human_answer
            .as_ref()
            .unwrap()
            .verification
            .as_ref()
            .unwrap()
            .input_hashes[0],
        canonical,
        "legacy raw job-id answer evidence is normalized on load"
    );
}

/// The deleted-marker path returns CandidateMissing only for genuine
/// absence: a permission-denied marker is typed CandidatePermissionDenied.
#[cfg(unix)]
#[tokio::test]
async fn deleted_candidate_marker_typed_absence_only() {
    use std::os::unix::fs::PermissionsExt as _;

    let h = setup().await;
    let ctx = h.ctx();
    let (_head, job) = prepared_job(&ctx, PATH).await;
    let state_root = ctx.state_dir().unwrap();

    // A deletion candidate with no marker file at all is genuinely
    // absent and submits fine.
    let mut deleted = result_for(&job, b"");
    deleted.outcome = ResolutionOutcome::CandidateReady;
    deleted.candidate = Some(CandidateDescriptor {
        path: job.candidate_destination.path.clone(),
        hash: String::new(),
        size: 0,
        mode: 0,
        deleted: true,
    });
    submit_resolution_result(&ctx, &job.job_id, deleted.clone())
        .await
        .unwrap();

    // A permission-denied marker must NOT be treated as absence: with
    // the job directory unwritable, opening the (absent) destination
    // marker fails EACCES, which maps typed to CandidatePermissionDenied.
    let (_, job2) = prepared_job(&ctx, "src/other.rs").await;
    let mut deleted2 = result_for(&job2, b"");
    deleted2.outcome = ResolutionOutcome::CandidateReady;
    deleted2.candidate = Some(CandidateDescriptor {
        path: job2.candidate_destination.path.clone(),
        hash: String::new(),
        size: 0,
        mode: 0,
        deleted: true,
    });
    let job_dir = state_root
        .join("orchestrator/resolution/jobs")
        .join(&job2.job_id);
    std::fs::set_permissions(&job_dir, std::fs::Permissions::from_mode(0o000)).unwrap();
    let error = submit_resolution_result(&ctx, &job2.job_id, deleted2)
        .await
        .unwrap_err();
    std::fs::set_permissions(&job_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    assert_eq!(
        error
            .downcast_ref::<StalePublication>()
            .map(|stale| stale.kind),
        Some(ResolutionStaleKind::CandidatePermissionDenied)
    );
}

/// Permission-denied, invalid-type, and I/O candidate failures map to
/// the NEW typed stale kinds (no error-text matching).
#[cfg(unix)]
#[tokio::test]
async fn candidate_open_failures_are_typed_stale_kinds() {
    use std::os::unix::fs::PermissionsExt as _;

    let h = setup().await;
    let ctx = h.ctx();
    let state_root = ctx.state_dir().unwrap();

    // Permission denied on the job directory.
    let (_head, job) = prepared_job(&ctx, PATH).await;
    write_candidate(&job, &state_root, CANDIDATE);
    submit_resolution_result(&ctx, &job.job_id, result_for(&job, CANDIDATE))
        .await
        .unwrap();
    let job_dir = state_root
        .join("orchestrator/resolution/jobs")
        .join(&job.job_id);
    std::fs::set_permissions(&job_dir, std::fs::Permissions::from_mode(0o000)).unwrap();
    let outcome = apply_resolution_job(&ctx, &job.job_id).await.unwrap();
    std::fs::set_permissions(&job_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    assert_eq!(
        stale_kind(&outcome),
        ResolutionStaleKind::CandidatePermissionDenied
    );
    conflict_survives(&ctx, &head_of(&ctx).await, PATH).await;

    // Not a regular file: the candidate path is a directory.
    let (_head, job) = prepared_job(&ctx, "src/other.rs").await;
    write_candidate(&job, &state_root, CANDIDATE);
    submit_resolution_result(&ctx, &job.job_id, result_for(&job, CANDIDATE))
        .await
        .unwrap();
    let abs = state_root.join(&job.candidate_destination.path);
    std::fs::remove_file(&abs).unwrap();
    std::fs::create_dir(&abs).unwrap();
    let outcome = apply_resolution_job(&ctx, &job.job_id).await.unwrap();
    assert_eq!(
        stale_kind(&outcome),
        ResolutionStaleKind::CandidateInvalidType
    );
    conflict_survives(&ctx, &head_of(&ctx).await, "src/other.rs").await;

    // Other I/O: the shared candidate reader must classify ANY non-
    // missing/permission/symlink/type open failure as CandidateIoError.
    // A path component beyond the portable bound is refused by the
    // no-follow open machinery without text matching (overlong
    // components can never come from a validated descriptor, so this
    // exercises the mapping directly at the shared reader).
    let (_head, job) = prepared_job(&ctx, "src/socket.rs").await;
    write_candidate(&job, &state_root, CANDIDATE);
    let descriptor = result_for(&job, CANDIDATE).candidate.unwrap();
    let overlong = format!(
        "orchestrator/resolution/jobs/{}/candidate-0.bin",
        "a".repeat(512)
    );
    let error = crate::snapshot::read_candidate_file(&ctx, &overlong, &descriptor)
        .await
        .unwrap_err();
    assert_eq!(
        error
            .downcast_ref::<StalePublication>()
            .map(|stale| stale.kind),
        Some(ResolutionStaleKind::CandidateIoError),
        "{error}"
    );

    // The same job still resolves normally through the real path.
    submit_resolution_result(&ctx, &job.job_id, result_for(&job, CANDIDATE))
        .await
        .unwrap();
    let outcome = apply_resolution_job(&ctx, &job.job_id).await.unwrap();
    assert!(matches!(outcome, ResolutionApplyOutcome::Published { .. }));
}

/// A hard-linked alias of the immutable candidate is rejected: the
/// candidate must stay singly-linked so no second name can mutate it.
#[cfg(unix)]
#[tokio::test]
async fn hard_link_aliasing_is_rejected() {
    let h = setup().await;
    let ctx = h.ctx();
    let (_head, job) = prepared_job(&ctx, PATH).await;
    let state_root = ctx.state_dir().unwrap();
    write_candidate(&job, &state_root, CANDIDATE);
    submit_resolution_result(&ctx, &job.job_id, result_for(&job, CANDIDATE))
        .await
        .unwrap();

    let abs = state_root.join(&job.candidate_destination.path);
    let alias = abs.with_extension("alias");
    std::fs::hard_link(&abs, &alias).unwrap();

    let outcome = apply_resolution_job(&ctx, &job.job_id).await.unwrap();
    assert_eq!(stale_kind(&outcome), ResolutionStaleKind::CandidateIoError);
    conflict_survives(&ctx, &head_of(&ctx).await, PATH).await;
}

/// The store record is only visible after the immutable job.json is
/// durable: a fault before the store write leaves NO record (and no
/// projection can show a job without its durable file).
#[tokio::test]
async fn store_visible_only_after_job_json_durable() {
    let h = setup().await;
    let ctx = h.ctx();
    upload_legs(&ctx).await;
    let edit = edit_edit(PATH);
    let head = publish_conflict_head(&ctx, &edit).await;
    register_conflict(&ctx, &head, &edit).await;
    seed_accepted(
        &ctx,
        "parser-impl",
        vec![seed_proposal("agent-a", PATH, &hex64(b'a'), None)],
    )
    .await;

    // Pre-initialize the store file so the fault below hits ONLY the
    // record write (not the store's first-open default initialization).
    let store = ResolutionStore::open(ctx.base).unwrap();
    store.load().unwrap();

    set_atomic_faults(AtomicFaults {
        fail_before_commit: true,
        fail_after_commit: false,
    });
    let error = prepare_resolution_job(
        &ctx,
        PATH,
        PreventionReason::Exhausted {
            detail: "no bounded prevention path remains".to_string(),
        },
    )
    .await
    .unwrap_err();
    set_atomic_faults(AtomicFaults::default());
    assert!(error.to_string().contains("injected pre-commit fault"));

    // The durable job.json was written BEFORE the store write failed.
    let jobs_dir = ctx
        .state_dir()
        .unwrap()
        .join("orchestrator/resolution/jobs");
    let orphans: Vec<_> = std::fs::read_dir(&jobs_dir)
        .unwrap()
        .filter_map(std::result::Result::ok)
        .collect();
    assert_eq!(orphans.len(), 1);
    assert!(orphans[0].path().join(RESOLUTION_JOB_FILE).is_file());

    // The projection never shows a job without its durable immutable
    // file: no store record exists.
    let store = ResolutionStore::open(ctx.base).unwrap();
    assert!(store.load().unwrap().jobs.is_empty());
}

/// Duplicate preparation for the same conflict fingerprint is refused
/// (typed), while a TERMINAL job for the fingerprint allows a fresh
/// preparation.
#[tokio::test]
async fn duplicate_prepare_same_fingerprint_refused_and_terminal_allows_retry() {
    let h = setup().await;
    let ctx = h.ctx();
    let (head, job) = prepared_job(&ctx, PATH).await;

    // Second preparation for the same fingerprint is refused typed (the
    // designation gate refuses non-terminal assignments for the path).
    let error = prepare_resolution_job(
        &ctx,
        PATH,
        PreventionReason::Exhausted {
            detail: "no bounded prevention path remains".to_string(),
        },
    )
    .await
    .unwrap_err();
    assert!(
        error
            .downcast_ref::<crate::integrator::DesignationRefusal>()
            .is_some()
            || error
                .downcast_ref::<ResolutionOpError>()
                .is_some_and(|op| matches!(op, ResolutionOpError::DuplicateFingerprintJob(_))),
        "expected a typed duplicate-preparation refusal, got {error}"
    );
    let store = ResolutionStore::open(ctx.base).unwrap();
    assert_eq!(store.load().unwrap().jobs.len(), 1);

    // A terminal job for the fingerprint allows a fresh preparation.
    let state_root = ctx.state_dir().unwrap();
    write_candidate(&job, &state_root, CANDIDATE);
    submit_resolution_result(&ctx, &job.job_id, result_for(&job, CANDIDATE))
        .await
        .unwrap();
    let outcome = apply_resolution_job(&ctx, &job.job_id).await.unwrap();
    assert!(matches!(outcome, ResolutionApplyOutcome::Published { .. }));
    assert_eq!(
        store.load_job(&job.job_id).unwrap().assignment_state,
        ResolutionAssignmentState::Completed
    );

    // Re-create the conflict and prepare again: the completed job is
    // terminal, so a new active job for the fingerprint is allowed.
    upload_legs(&ctx).await;
    let edit = edit_edit(PATH);
    let new_head = publish_conflict_head(&ctx, &edit).await;
    register_conflict(&ctx, &new_head, &edit).await;
    let job2 = prepare_resolution_job(
        &ctx,
        PATH,
        PreventionReason::Exhausted {
            detail: "no bounded prevention path remains".to_string(),
        },
    )
    .await
    .unwrap();
    // The fingerprint's automatic block binds a fresh assignment id, so
    // the two jobs' fingerprints differ by design; the path and conflict
    // legs are identical.
    assert_eq!(job2.conflict.path, job.conflict.path);
    assert_ne!(job2.job_id, job.job_id);
    assert_ne!(job2.conflict_fingerprint, job.conflict_fingerprint);
    let store = ResolutionStore::open(ctx.base).unwrap();
    assert_eq!(store.load().unwrap().jobs.len(), 2);
    assert_eq!(
        store.load_job(&job.job_id).unwrap().assignment_state,
        ResolutionAssignmentState::Completed
    );
    assert_eq!(
        store.load_job(&job2.job_id).unwrap().assignment_state,
        ResolutionAssignmentState::Active
    );
    let _ = head;
}

/// trim evicts ONLY terminal records: Active and PublicationUncertain
/// records always survive, and the store stays bounded.
#[tokio::test]
async fn trim_preserves_non_terminal_records() {
    let h = setup().await;
    let ctx = h.ctx();
    let (_head, job) = prepared_job(&ctx, PATH).await;
    let store = ResolutionStore::open(ctx.base).unwrap();
    let base = store.load_job(&job.job_id).unwrap();

    let mut terminal = Vec::new();
    for index in 0..66u8 {
        let mut record = base.clone();
        record.job.job_id = format!("{index:032x}");
        record.assignment_state = ResolutionAssignmentState::Completed;
        record.created_at_ms = 2 + i64::from(index);
        terminal.push(record);
    }
    let mut uncertain = base.clone();
    uncertain.job.job_id = hex64(b'f')[..32].to_string();
    uncertain.assignment_state = ResolutionAssignmentState::PublicationUncertain;
    uncertain.created_at_ms = 1000;

    let mut pending = base.clone();
    pending.job.job_id = "e".repeat(32);
    pending.assignment_state = ResolutionAssignmentState::Deferred;
    pending.question_generation = 1;
    pending.human_answer = Some(answer_for(&pending.job, 1, HumanResolutionOption::Defer));
    pending.created_at_ms = 0;

    store
        .update(|state| {
            state.jobs.push(uncertain);
            state.jobs.push(pending);
            state.jobs.append(&mut terminal);
            Ok(())
        })
        .unwrap();

    let trimmed = store.load().unwrap();
    assert_eq!(trimmed.jobs.len(), RESOLUTION_MAX_JOBS);
    assert!(trimmed
        .jobs
        .iter()
        .any(|record| record.created_at_ms == 0 && record.human_answer.is_some()));
    // Both non-terminal records survive.
    assert!(trimmed.jobs.iter().any(|record| {
        record.assignment_state == ResolutionAssignmentState::PublicationUncertain
    }));
    assert!(trimmed
        .jobs
        .iter()
        .any(|record| record.assignment_state == ResolutionAssignmentState::Active));
    // The OLDEST terminal records were evicted; the newest survive.
    assert!(!trimmed.jobs.iter().any(|record| record.created_at_ms == 2));
    assert!(trimmed.jobs.iter().any(|record| record.created_at_ms == 67));
}

/// Concurrent submit + revoke + apply have exactly one winner.
/// `tokio::join!` polls in declaration order, so both interleavings are
/// deterministic: apply-first publishes (and revoke fails on the sync
/// lock), revoke-first leaves the assignment revoked and apply returns
/// the typed stale outcome.
#[tokio::test]
async fn concurrent_submit_revoke_apply_single_winner() {
    let h = setup().await;
    let ctx = h.ctx();
    let (head, job) = prepared_job(&ctx, PATH).await;
    let state_root = ctx.state_dir().unwrap();
    write_candidate(&job, &state_root, CANDIDATE);
    submit_resolution_result(&ctx, &job.job_id, result_for(&job, CANDIDATE))
        .await
        .unwrap();

    // Apply wins: it publishes exactly once; the concurrent revoke fails
    // (sync-lock contention or a terminal state transition).
    let (apply, revoke) = tokio::join!(
        apply_resolution_job(&ctx, &job.job_id),
        revoke_resolution_assignment(&ctx, &job.job_id, false)
    );
    assert!(
        matches!(apply, Ok(ResolutionApplyOutcome::Published { .. })),
        "apply must win when polled first, got {apply:?}"
    );
    assert!(
        revoke.is_err(),
        "revoke must lose when apply is polled first"
    );
    assert_eq!(
        ResolutionStore::open(ctx.base)
            .unwrap()
            .load_job(&job.job_id)
            .unwrap()
            .assignment_state,
        ResolutionAssignmentState::Completed
    );
    assert!(ctx.db.get_conflict_record(PATH).await.unwrap().is_none());
    let history = ctx.db.list_conflict_resolutions().await.unwrap();
    assert_eq!(history.len(), 1);
    assert_ne!(head_of(&ctx).await, head);

    // Revoke wins (deterministic outcome: revoke before apply → apply
    // stale): the conflict survives and apply reports the typed stale
    // assignment-revoked outcome.
    let (_, job) = prepared_job(&ctx, PATH).await;
    write_candidate(&job, &state_root, CANDIDATE);
    submit_resolution_result(&ctx, &job.job_id, result_for(&job, CANDIDATE))
        .await
        .unwrap();
    let (revoke, apply) = tokio::join!(
        revoke_resolution_assignment(&ctx, &job.job_id, true),
        apply_resolution_job(&ctx, &job.job_id)
    );
    assert!(
        revoke.is_ok(),
        "revoke must win when polled first: {revoke:?}"
    );
    assert!(matches!(
        apply,
        Ok(ResolutionApplyOutcome::Stale {
            kind: ResolutionStaleKind::AssignmentRevoked,
            ..
        })
    ));
    assert_eq!(
        ResolutionStore::open(ctx.base)
            .unwrap()
            .load_job(&job.job_id)
            .unwrap()
            .assignment_state,
        ResolutionAssignmentState::Superseded
    );
    assert!(ctx.db.get_conflict_record(PATH).await.unwrap().is_some());
}

#[tokio::test]
async fn lost_swap_response_retains_journal_until_confirmed() {
    let h = setup().await;
    let ctx = h.ctx();
    let (head, job) = prepared_job(&ctx, PATH).await;
    let state = ctx.state_dir().unwrap();
    write_candidate(&job, &state, CANDIDATE);
    submit_resolution_result(&ctx, &job.job_id, result_for(&job, CANDIDATE))
        .await
        .unwrap();
    let history = ctx.db.list_conflict_resolutions().await.unwrap().len();
    inject_publish_crash(TestPublishCrashPoint::LostResponse);
    let error = apply_resolution_job(&ctx, &job.job_id).await.unwrap_err();
    clear_publish_crash();
    assert!(error.to_string().contains("simulated lost response"));
    let committed = head_of(&ctx).await;
    assert_ne!(committed, head);
    let store = ResolutionStore::open(ctx.base).unwrap();
    assert_eq!(
        store.load_job(&job.job_id).unwrap().assignment_state,
        ResolutionAssignmentState::PublicationUncertain
    );
    let journal = job_dir(ctx.base, &job.job_id)
        .unwrap()
        .join(PUBLICATION_PENDING_JOURNAL_FILE);
    assert!(journal.is_file());
    assert!(ctx.db.get_conflict_record(PATH).await.unwrap().is_some());
    assert_eq!(recover_uncertain_publications(&ctx).await.unwrap(), 1);
    assert_eq!(recover_uncertain_publications(&ctx).await.unwrap(), 0);
    assert_eq!(head_of(&ctx).await, committed);
    assert_eq!(
        store.load_job(&job.job_id).unwrap().assignment_state,
        ResolutionAssignmentState::Completed
    );
    assert!(!journal.exists());
    assert!(ctx.db.get_conflict_record(PATH).await.unwrap().is_none());
    assert_eq!(
        ctx.db.list_conflict_resolutions().await.unwrap().len(),
        history + 1
    );
}

/// A simulated post-CAS crash at EVERY bookkeeping boundary converges to
/// Completed on the next load, with the conflict resolved exactly once.
#[tokio::test]
async fn post_cas_crash_boundaries_converge_to_completed_once() {
    let h = setup().await;
    let ctx = h.ctx();
    let state_root = ctx.state_dir().unwrap();
    for point in [
        TestPublishCrashPoint::AfterCas,
        TestPublishCrashPoint::AfterHistory,
        TestPublishCrashPoint::AfterRegistry,
        TestPublishCrashPoint::AfterCompleted,
    ] {
        let (head, job) = prepared_job(&ctx, PATH).await;
        // Distinct candidate bytes per iteration so the idempotent
        // history once-check can never confuse one resolution with an
        // earlier iteration's (each job resolves exactly once).
        let candidate = format!("reconciled-{point:?}").into_bytes();
        write_candidate(&job, &state_root, &candidate);
        submit_resolution_result(&ctx, &job.job_id, result_for(&job, &candidate))
            .await
            .unwrap();
        let history_before = ctx.db.list_conflict_resolutions().await.unwrap().len();

        inject_publish_crash(point);
        let error = apply_resolution_job(&ctx, &job.job_id).await.unwrap_err();
        clear_publish_crash();
        assert!(
            error.to_string().contains("simulated crash"),
            "{point:?}: expected simulated crash, got {error}"
        );
        // The CAS had already won: the head moved and nothing was
        // double-applied.
        assert_ne!(head_of(&ctx).await, head);

        let recovered = recover_uncertain_publications(&ctx).await.unwrap();
        if point != TestPublishCrashPoint::AfterCompleted {
            // After Completed the record is already terminal; recovery
            // only sweeps the job directory and journal.
            assert!(recovered >= 1, "{point:?}");
        }

        let store = ResolutionStore::open(ctx.base).unwrap();
        assert_eq!(
            store.load_job(&job.job_id).unwrap().assignment_state,
            ResolutionAssignmentState::Completed,
            "{point:?}"
        );
        // Conflict resolved exactly once (registry gone, one history
        // record, head holds the resolution).
        assert!(ctx.db.get_conflict_record(PATH).await.unwrap().is_none());
        let history = ctx.db.list_conflict_resolutions().await.unwrap();
        assert_eq!(history.len(), history_before + 1, "{point:?}");
        let state = SnapshotEngine::new(&ctx)
            .load_state(&head_of(&ctx).await)
            .await
            .unwrap();
        assert!(state.conflicts.iter().all(|conflict| conflict.path != PATH));
        // The job directory + journal were cleaned after Completed.
        assert!(!state_root
            .join("orchestrator/resolution/jobs")
            .join(&job.job_id)
            .exists());
    }
}

/// A simulated crash BEFORE the CAS fails closed on recovery: nothing was
/// published, the record becomes terminal Stale, the conflict survives,
/// and the journal is dropped.
#[tokio::test]
async fn crash_before_cas_fails_closed_on_recovery() {
    let h = setup().await;
    let ctx = h.ctx();
    let (head, job) = prepared_job(&ctx, PATH).await;
    let state_root = ctx.state_dir().unwrap();
    write_candidate(&job, &state_root, CANDIDATE);
    submit_resolution_result(&ctx, &job.job_id, result_for(&job, CANDIDATE))
        .await
        .unwrap();

    inject_publish_crash(TestPublishCrashPoint::BeforeCas);
    let error = apply_resolution_job(&ctx, &job.job_id).await.unwrap_err();
    clear_publish_crash();
    assert!(error.to_string().contains("simulated crash"));

    // The CAS never ran: head unchanged, journal + uncertain state in
    // place, conflict intact.
    assert_eq!(head_of(&ctx).await, head);
    let store = ResolutionStore::open(ctx.base).unwrap();
    assert_eq!(
        store.load_job(&job.job_id).unwrap().assignment_state,
        ResolutionAssignmentState::PublicationUncertain
    );
    assert!(ctx.db.get_conflict_record(PATH).await.unwrap().is_some());
    let journal = state_root
        .join("orchestrator/resolution/jobs")
        .join(&job.job_id)
        .join(PUBLICATION_PENDING_JOURNAL_FILE);
    assert!(journal.is_file());

    // Recovery fails closed: terminal Stale, journal dropped, conflict
    // preserved for manual action.
    let recovered = recover_uncertain_publications(&ctx).await.unwrap();
    assert!(recovered >= 1);
    let record = store.load_job(&job.job_id).unwrap();
    assert_eq!(record.assignment_state, ResolutionAssignmentState::Stale);
    assert!(!journal.exists());
    assert!(ctx.db.get_conflict_record(PATH).await.unwrap().is_some());
    assert_eq!(head_of(&ctx).await, head);
}

/// Human answer matrix: stale generation, wrong fingerprint, wrong
/// assignment, and duplicate answers are rejected typed; defer preserves
/// the conflict; submit_candidate routes through the same candidate
/// validation and a guarded publication.
#[tokio::test]
async fn human_answer_matrix() {
    let h = setup().await;
    let ctx = h.ctx();
    let state_root = ctx.state_dir().unwrap();

    let (_head, job) = prepared_job(&ctx, PATH).await;
    submit_resolution_result(&ctx, &job.job_id, requires_human_result_for(&job))
        .await
        .unwrap();
    let store = ResolutionStore::open(ctx.base).unwrap();
    let record = store.load_job(&job.job_id).unwrap();
    assert_eq!(record.question_generation, 1);
    assert_eq!(record.result.as_ref().unwrap().question_generation, 1);
    assert!(record
        .result
        .as_ref()
        .unwrap()
        .safe_options
        .contains(&HumanResolutionOption::SubmitCandidate));

    // Stale generation.
    let error = answer_resolution(&ctx, answer_for(&job, 0, HumanResolutionOption::Defer))
        .await
        .unwrap_err();
    assert!(matches!(
        op_error(&error),
        ResolutionOpError::StaleQuestionGeneration { .. }
    ));
    // Wrong fingerprint.
    let mut answer = answer_for(&job, 1, HumanResolutionOption::Defer);
    answer.conflict_fingerprint = hex64(b'9');
    let error = answer_resolution(&ctx, answer).await.unwrap_err();
    assert!(matches!(
        op_error(&error),
        ResolutionOpError::AnswerBindingMismatch { .. }
    ));
    // Wrong assignment.
    let mut answer = answer_for(&job, 1, HumanResolutionOption::Defer);
    answer.assignment_id = hex64(b'8')[..32].to_string();
    let error = answer_resolution(&ctx, answer).await.unwrap_err();
    assert!(matches!(
        op_error(&error),
        ResolutionOpError::AnswerBindingMismatch { .. }
    ));

    // Defer records a terminal state WITHOUT publication; the conflict
    // and head survive unchanged.
    let head = head_of(&ctx).await;
    answer_resolution(&ctx, answer_for(&job, 1, HumanResolutionOption::Defer))
        .await
        .unwrap();
    assert_eq!(
        store.load_job(&job.job_id).unwrap().assignment_state,
        ResolutionAssignmentState::Deferred
    );
    assert_eq!(head_of(&ctx).await, head);
    assert!(ctx.db.get_conflict_record(PATH).await.unwrap().is_some());

    // Duplicate answers are rejected typed (the assignment is terminal).
    let error = answer_resolution(&ctx, answer_for(&job, 1, HumanResolutionOption::Defer))
        .await
        .unwrap_err();
    assert!(matches!(
        op_error(&error),
        ResolutionOpError::JobNotActive { .. }
    ));

    // defer_resolution records the Deferred terminal state too.
    let (_head, job2) = prepared_job(&ctx, "src/other.rs").await;
    submit_resolution_result(&ctx, &job2.job_id, requires_human_result_for(&job2))
        .await
        .unwrap();
    defer_resolution(&ctx, &job2.job_id).await.unwrap();
    assert_eq!(
        store.load_job(&job2.job_id).unwrap().assignment_state,
        ResolutionAssignmentState::Deferred
    );
    assert!(ctx
        .db
        .get_conflict_record("src/other.rs")
        .await
        .unwrap()
        .is_some());

    // submit_candidate goes through the SAME candidate validation as
    // submit (put_candidate is allowed in the submitted-without-
    // candidate state) and a guarded publication publishes the bytes.
    let (_head, job3) = prepared_job(&ctx, "src/human.rs").await;
    submit_resolution_result(&ctx, &job3.job_id, requires_human_result_for(&job3))
        .await
        .unwrap();
    let descriptor = put_resolution_candidate(&ctx, &job3.job_id, CANDIDATE)
        .await
        .unwrap();
    let mut answer = answer_for(&job3, 1, HumanResolutionOption::SubmitCandidate);
    answer.candidate = Some(descriptor.clone());
    answer.verification = Some(VerificationSummary {
        status: VerificationStatus::Passed,
        summary: "human verified".to_string(),
        ..VerificationSummary::default()
    });
    answer_resolution(&ctx, answer).await.unwrap();
    let record = store.load_job(&job3.job_id).unwrap();
    assert_eq!(
        record.result.as_ref().unwrap().outcome,
        ResolutionOutcome::CandidateReady
    );
    assert_eq!(
        record
            .result
            .as_ref()
            .unwrap()
            .candidate
            .as_ref()
            .unwrap()
            .hash,
        hash_bytes(CANDIDATE)
    );
    let outcome = apply_resolution_job(&ctx, &job3.job_id).await.unwrap();
    let ResolutionApplyOutcome::Published { head: new_head } = outcome else {
        panic!("expected published, got {outcome:?}");
    };
    let state = SnapshotEngine::new(&ctx)
        .load_state(&new_head)
        .await
        .unwrap();
    assert!(state
        .conflicts
        .iter()
        .all(|conflict| conflict.path != "src/human.rs"));
    assert_eq!(state.files["src/human.rs"].size, CANDIDATE.len() as u64);
    let _ = state_root;
}

/// Load revalidation fails closed: a stored record that no longer
/// validates poisons every subsequent load.
#[tokio::test]
async fn store_load_revalidation_fails_closed() {
    let h = setup().await;
    let ctx = h.ctx();
    let (_head, job) = prepared_job(&ctx, PATH).await;
    let store = ResolutionStore::open(ctx.base).unwrap();
    let mut record = store.load_job(&job.job_id).unwrap();

    // A blocked result must not carry a candidate; push this invalid
    // record through update, whose load() revalidation refuses it.
    let mut invalid = result_for(&job, CANDIDATE);
    invalid.outcome = ResolutionOutcome::Blocked;
    record.result = Some(invalid);
    let error = store
        .update(|state| {
            state.jobs.push(record);
            Ok(())
        })
        .unwrap_err();
    assert!(error.to_string().contains("corrupt"), "{error}");

    // And the corrupt state fails closed on every subsequent load.
    let error = store.load().unwrap_err();
    assert!(error.to_string().contains("corrupt"), "{error}");
    let error = store.load_job(&job.job_id).unwrap_err();
    assert!(error.to_string().contains("corrupt"), "{error}");
}
