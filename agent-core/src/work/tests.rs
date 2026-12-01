use super::reducer::*;
use feanorfs_common::*;

fn hex64(byte: u8) -> String {
    std::iter::repeat_n(byte as char, 64).collect()
}

fn message(message_id: char, from: &str, profile: &WorkProfile) -> AgentMessage {
    AgentMessage {
        message_id: hex64(message_id as u8),
        from: from.to_string(),
        to: "human".to_string(),
        kind: AgentMessageKind::Status,
        body: encode_work_profile(profile).unwrap(),
        about_snapshot: hex64(b'b'),
        reply_to: None,
        created_at_ms: 1_785_852_000_000,
        about_workspace: None,
    }
}

fn intent(task_id: &str, agent: &str, sequence: u64, coordinator: Option<&str>) -> WorkProfile {
    WorkProfile::WorkIntent(feanorfs_common::WorkIntentProfile {
        task_id: task_id.to_string(),
        agent: agent.to_string(),
        sequence,
        causal_base: None,
        coordinator: coordinator.map(str::to_string),
        paths: vec![format!("src/{task_id}.rs"), format!("tests/{task_id}.rs")],
        concerns: vec![format!("{task_id} behavior")],
        dependencies: vec![],
        capabilities: vec!["rust".to_string()],
    })
}

fn accept(proposal_id: char) -> WorkProfile {
    WorkProfile::WorkDecision(feanorfs_common::WorkDecisionProfile {
        proposal_message_id: hex64(proposal_id as u8),
        kind: WorkDecisionKind::Accept(WorkDecisionAccept { reason: None }),
    })
}

fn reject(proposal_id: char) -> WorkProfile {
    WorkProfile::WorkDecision(feanorfs_common::WorkDecisionProfile {
        proposal_message_id: hex64(proposal_id as u8),
        kind: WorkDecisionKind::Reject(WorkDecisionReject {
            reason: "scope too broad".to_string(),
        }),
    })
}

fn narrow(proposal_id: char, path: &str) -> WorkProfile {
    WorkProfile::WorkDecision(feanorfs_common::WorkDecisionProfile {
        proposal_message_id: hex64(proposal_id as u8),
        kind: WorkDecisionKind::Narrow(WorkDecisionNarrow {
            paths: vec![path.to_string()],
            concerns: vec![],
            reason: None,
        }),
    })
}

fn settled(task_id: &str, intent_id: char, sequence: u64) -> WorkProfile {
    WorkProfile::WorkSettled(feanorfs_common::WorkSettledProfile {
        task_id: task_id.to_string(),
        intent_message_id: hex64(intent_id as u8),
        sequence,
        inspected_snapshot: hex64(b'd'),
        verification: WorkVerification {
            status: WorkVerificationStatus::Passed,
            summary: "84 tests passed".to_string(),
        },
    })
}

fn completed(task_id: &str, intent_id: char, sequence: u64) -> WorkProfile {
    WorkProfile::WorkCompleted(feanorfs_common::WorkCompletedProfile {
        task_id: task_id.to_string(),
        intent_message_id: hex64(intent_id as u8),
        sequence,
        outcome: "Done.".to_string(),
    })
}

fn apply_all(profiles: &[(&str, &str, WorkProfile)]) -> WorkStateFile {
    let mut state = WorkStateFile::fresh();
    let messages: Vec<AgentMessage> = profiles
        .iter()
        .map(|(id, from, profile)| message(id.chars().next().unwrap(), from, profile))
        .collect();
    apply_batch(&mut state, &messages, false);
    state
}

fn find_proposal<'a>(state: &'a WorkStateFile, task_id: &str) -> &'a WorkProposalRecord {
    state
        .tasks
        .iter()
        .find(|task| task.task_id == task_id)
        .unwrap_or_else(|| panic!("task {task_id} missing"))
        .proposals
        .iter()
        .max_by(|a, b| a.sequence.cmp(&b.sequence))
        .expect("proposal present")
}

#[test]
fn full_lifecycle_propose_accept_settle_complete() {
    let state = apply_all(&[
        (
            "a",
            "linux-dev",
            intent("parser-impl", "linux-dev", 1, Some("human")),
        ),
        ("c", "human", accept('a')),
        ("e", "linux-dev", settled("parser-impl", 'a', 3)),
        ("f", "linux-dev", completed("parser-impl", 'a', 4)),
    ]);
    let proposal = find_proposal(&state, "parser-impl");
    assert_eq!(proposal.state, WorkTaskState::Completed);
    assert_eq!(proposal.sequence, 4);
    assert_eq!(proposal.decision.as_ref().unwrap().message_id, hex64(b'c'));
    assert_eq!(task_state(&state.tasks[0]), WorkTaskState::Completed);
    assert!(state.evidence.is_empty());
}

#[test]
fn delivery_permutations_converge() {
    let intent_a = (
        "a",
        "linux-dev",
        intent("parser-impl", "linux-dev", 1, Some("human")),
    );
    let accept_c = ("c", "human", accept('a'));
    let settle_e = ("e", "linux-dev", settled("parser-impl", 'a', 3));
    let complete_f = ("f", "linux-dev", completed("parser-impl", 'a', 4));
    let permutations: Vec<Vec<(&str, &str, WorkProfile)>> = vec![
        vec![
            intent_a.clone(),
            accept_c.clone(),
            settle_e.clone(),
            complete_f.clone(),
        ],
        vec![
            accept_c.clone(),
            complete_f.clone(),
            intent_a.clone(),
            settle_e.clone(),
        ],
        vec![
            settle_e.clone(),
            intent_a.clone(),
            complete_f.clone(),
            accept_c.clone(),
        ],
        vec![
            complete_f.clone(),
            settle_e.clone(),
            accept_c.clone(),
            intent_a.clone(),
        ],
    ];
    for (index, permutation) in permutations.into_iter().enumerate() {
        let state = apply_all(&permutation);
        let proposal = find_proposal(&state, "parser-impl");
        assert_eq!(
            proposal.state,
            WorkTaskState::Completed,
            "permutation {index} must converge"
        );
        assert_eq!(
            proposal.decision.as_ref().map(|d| d.message_id.clone()),
            Some(hex64(b'c'))
        );
    }
}

#[test]
fn duplicate_delivery_is_idempotent() {
    let state = apply_all(&[
        (
            "a",
            "linux-dev",
            intent("parser-impl", "linux-dev", 1, Some("human")),
        ),
        (
            "a",
            "linux-dev",
            intent("parser-impl", "linux-dev", 1, Some("human")),
        ),
        ("c", "human", accept('a')),
        ("c", "human", accept('a')),
    ]);
    let proposal = find_proposal(&state, "parser-impl");
    assert_eq!(proposal.state, WorkTaskState::Accepted);
    assert_eq!(state.tasks[0].proposals.len(), 1);
    assert_eq!(state.evidence.len(), 0);
}

#[test]
fn unknown_and_malformed_profiles_only_advance_observation_bookkeeping() {
    let mut state = apply_all(&[(
        "a",
        "linux-dev",
        intent("parser-impl", "linux-dev", 1, Some("human")),
    )]);
    let typed_before = serde_json::to_value((
        &state.tasks,
        &state.evidence,
        &state.applied,
        &state.pending,
        state.incomplete,
        state.dropped_count,
    ))
    .unwrap();

    let messages = [
        AgentMessage {
            message_id: hex64(b'c'),
            from: "future-peer".to_string(),
            to: "human".to_string(),
            kind: AgentMessageKind::Status,
            body: r#"ffwork2:{"type":"work_intent"}"#.to_string(),
            about_snapshot: hex64(b'b'),
            reply_to: None,
            created_at_ms: 1_785_852_000_001,
            about_workspace: None,
        },
        AgentMessage {
            message_id: hex64(b'd'),
            from: "malformed-peer".to_string(),
            to: "human".to_string(),
            kind: AgentMessageKind::Status,
            body: r#"ffwork1:{"type":"work_intent"}"#.to_string(),
            about_snapshot: hex64(b'b'),
            reply_to: None,
            created_at_ms: 1_785_852_000_002,
            about_workspace: None,
        },
    ];

    assert_eq!(apply_batch(&mut state, &messages, false), 0);
    let typed_after = serde_json::to_value((
        &state.tasks,
        &state.evidence,
        &state.applied,
        &state.pending,
        state.incomplete,
        state.dropped_count,
    ))
    .unwrap();
    assert_eq!(typed_after, typed_before);
    assert!(state.seen.contains(&hex64(b'c')));
    assert!(state.seen.contains(&hex64(b'd')));
}

#[test]
fn unauthorized_coordinator_decision_does_not_mutate_state() {
    let state = apply_all(&[
        (
            "a",
            "linux-dev",
            intent("parser-impl", "linux-dev", 1, Some("dispatcher-1")),
        ),
        ("c", "human", accept('a')),
    ]);
    let proposal = find_proposal(&state, "parser-impl");
    assert_eq!(proposal.state, WorkTaskState::Proposed);
    assert!(proposal.decision.is_none());
    assert_eq!(state.evidence.len(), 1);
    assert_eq!(state.evidence[0].disposition, "unauthorized_coordinator");
}

#[test]
fn decision_without_proposal_is_pending_not_applied() {
    let state = apply_all(&[("c", "human", accept('a'))]);
    assert!(state.tasks.is_empty());
    assert_eq!(state.pending.len(), 1);
    assert!(state.evidence.is_empty());
}

#[test]
fn self_dependency_and_cycles_reject_explicitly() {
    let mut self_dep = intent("task-a", "agent-a", 1, None);
    let WorkProfile::WorkIntent(inner) = &mut self_dep else {
        unreachable!()
    };
    inner.dependencies = vec!["task-a".to_string()];
    let state = apply_all(&[("a", "agent-a", self_dep)]);
    assert!(state.tasks.is_empty());
    assert_eq!(state.evidence[0].disposition, "self_dependency");

    let a = intent("task-a", "agent-a", 1, None);
    let mut b = intent("task-b", "agent-b", 1, None);
    let WorkProfile::WorkIntent(inner) = &mut b else {
        unreachable!()
    };
    inner.dependencies = vec!["task-a".to_string()];
    let mut a2 = a.clone();
    let WorkProfile::WorkIntent(inner) = &mut a2 else {
        unreachable!()
    };
    inner.sequence = 2;
    inner.dependencies = vec!["task-b".to_string()];
    let state = apply_all(&[
        ("a", "agent-a", a),
        ("b", "agent-b", b),
        ("c", "agent-a", a2),
    ]);
    // a (no deps) applies; b depends on a applies; a2 depends on b would cycle.
    assert_eq!(state.tasks.len(), 2);
    let cycle_evidence = state
        .evidence
        .iter()
        .find(|e| e.disposition == "dependency_cycle");
    assert!(
        cycle_evidence.is_some(),
        "cycle must be recorded as evidence"
    );
    assert_eq!(cycle_evidence.unwrap().message_id, hex64(b'c'));
}

#[test]
fn reject_does_not_accept_and_sequence_cannot_decrease() {
    let state = apply_all(&[
        (
            "a",
            "linux-dev",
            intent("parser-impl", "linux-dev", 1, Some("human")),
        ),
        ("c", "human", reject('a')),
        ("d", "linux-dev", settled("parser-impl", 'a', 2)),
    ]);
    let proposal = find_proposal(&state, "parser-impl");
    assert_eq!(proposal.state, WorkTaskState::Rejected);
    // The settle from a rejected proposal is definitively wrong-state.
    assert!(state
        .evidence
        .iter()
        .any(|e| e.disposition == "wrong_state"));
}

#[test]
fn amendment_applies_after_acceptance_and_is_visible_in_status() {
    let state = apply_all(&[
        (
            "a",
            "linux-dev",
            intent("parser-impl", "linux-dev", 1, Some("human")),
        ),
        ("c", "human", accept('a')),
        ("e", "linux-dev", {
            WorkProfile::WorkAmendment(feanorfs_common::WorkAmendmentProfile {
                task_id: "parser-impl".to_string(),
                intent_message_id: hex64(b'a'),
                sequence: 2,
                // src/parser/ast.rs is not covered by the original
                // scope; the expansion is authorized by the applied
                // decision message id.
                paths: Some(vec!["src/parser/ast.rs".to_string()]),
                concerns: None,
                dependencies: None,
                approval_decision_id: Some(hex64(b'c')),
                reason: Some("split module".to_string()),
            })
        }),
    ]);
    let proposal = find_proposal(&state, "parser-impl");
    assert_eq!(proposal.state, WorkTaskState::Accepted);
    assert_eq!(proposal.scope.paths, vec!["src/parser/ast.rs".to_string()]);
    assert_eq!(proposal.amendments.len(), 1);
    let result = status_result(&state, 0, false);
    assert_eq!(result.tasks[0].proposals[0].amendments.len(), 1);
}

#[test]
fn narrow_decision_reduces_scope_and_out_of_scope_narrow_is_evidence() {
    let state = apply_all(&[
        (
            "a",
            "linux-dev",
            intent("parser-impl", "linux-dev", 1, Some("human")),
        ),
        ("c", "human", narrow('a', "src/parser-impl.rs")),
    ]);
    let proposal = find_proposal(&state, "parser-impl");
    assert_eq!(proposal.state, WorkTaskState::Accepted);
    assert_eq!(proposal.scope.paths, vec!["src/parser-impl.rs".to_string()]);

    let state = apply_all(&[
        (
            "a",
            "linux-dev",
            intent("parser-impl", "linux-dev", 1, Some("human")),
        ),
        ("c", "human", narrow('a', "outside/scope.rs")),
    ]);
    assert!(find_proposal(&state, "parser-impl").decision.is_none());
    assert!(state
        .evidence
        .iter()
        .any(|e| e.disposition == "narrow_outside_scope"));
}

#[test]
fn accept_overlap_requires_derivable_claims() {
    let state = apply_all(&[
        (
            "a",
            "linux-dev",
            intent("parser-impl", "linux-dev", 1, Some("human")),
        ),
        ("b", "mac-test", {
            WorkProfile::WorkIntent(feanorfs_common::WorkIntentProfile {
                task_id: "lexer-impl".to_string(),
                agent: "mac-test".to_string(),
                sequence: 1,
                causal_base: None,
                coordinator: None,
                paths: vec![
                    "src/lexer-impl.rs".to_string(),
                    "src/parser-impl.rs".to_string(),
                ],
                concerns: vec![],
                dependencies: vec![],
                capabilities: vec![],
            })
        }),
        ("c", "human", {
            WorkProfile::WorkDecision(feanorfs_common::WorkDecisionProfile {
                proposal_message_id: hex64(b'a'),
                kind: WorkDecisionKind::AcceptOverlap(feanorfs_common::WorkDecisionAcceptOverlap {
                    overlap: vec![feanorfs_common::WorkOverlapAcceptance {
                        kind: feanorfs_common::WorkOverlapKind::ExactPath,
                        path_a: Some("src/parser-impl.rs".to_string()),
                        path_b: Some("src/parser-impl.rs".to_string()),
                        concern: None,
                    }],
                    reason: None,
                }),
            })
        }),
    ]);
    let proposal = find_proposal(&state, "parser-impl");
    assert_eq!(proposal.state, WorkTaskState::Accepted);
    assert_eq!(proposal.accepted_overlap.len(), 1);

    // A claim referencing a scope that does not exist stays pending.
    let state = apply_all(&[
        (
            "a",
            "linux-dev",
            intent("parser-impl", "linux-dev", 1, Some("human")),
        ),
        ("c", "human", {
            WorkProfile::WorkDecision(feanorfs_common::WorkDecisionProfile {
                proposal_message_id: hex64(b'a'),
                kind: WorkDecisionKind::AcceptOverlap(feanorfs_common::WorkDecisionAcceptOverlap {
                    overlap: vec![feanorfs_common::WorkOverlapAcceptance {
                        kind: feanorfs_common::WorkOverlapKind::ExactPath,
                        path_a: Some("src/parser-impl.rs".to_string()),
                        path_b: Some("src/lexer-impl.rs".to_string()),
                        concern: None,
                    }],
                    reason: None,
                }),
            })
        }),
    ]);
    assert!(
        !state.pending.is_empty(),
        "unprovable overlap stays pending"
    );
    assert!(find_proposal(&state, "parser-impl").decision.is_none());
}

#[test]
fn concurrent_same_author_fork_keeps_canonical_branch_and_evidence() {
    let mut amended_a = intent("parser-impl", "linux-dev", 1, Some("human"));
    let WorkProfile::WorkIntent(inner) = &mut amended_a else {
        unreachable!()
    };
    inner.paths = vec!["src/canonical.rs".to_string()];
    let state = apply_all(&[
        (
            "a",
            "linux-dev",
            intent("parser-impl", "linux-dev", 1, Some("human")),
        ),
        ("c", "human", accept('a')),
        ("e", "linux-dev", {
            WorkProfile::WorkYield(feanorfs_common::WorkYieldProfile {
                task_id: "parser-impl".to_string(),
                intent_message_id: hex64(b'a'),
                sequence: 2,
                reason: Some("handing overlap to mac-test".to_string()),
            })
        }),
        ("f", "linux-dev", {
            WorkProfile::WorkYield(feanorfs_common::WorkYieldProfile {
                task_id: "parser-impl".to_string(),
                intent_message_id: hex64(b'a'),
                sequence: 2,
                reason: Some("handing overlap to mac-test (dup fork)".to_string()),
            })
        }),
    ]);
    let proposal = find_proposal(&state, "parser-impl");
    assert_eq!(proposal.state, WorkTaskState::Yielded);
    assert_eq!(proposal.source_message_id, hex64(b'e'));
    assert!(state
        .evidence
        .iter()
        .any(|e| e.disposition == "sequence_decreased"));
}

#[test]
fn yield_preserves_scope_and_blocks_completion_without_settle() {
    let state = apply_all(&[
        (
            "a",
            "linux-dev",
            intent("parser-impl", "linux-dev", 1, Some("human")),
        ),
        ("c", "human", accept('a')),
        ("e", "linux-dev", {
            WorkProfile::WorkYield(feanorfs_common::WorkYieldProfile {
                task_id: "parser-impl".to_string(),
                intent_message_id: hex64(b'a'),
                sequence: 2,
                reason: None,
            })
        }),
        ("f", "linux-dev", completed("parser-impl", 'a', 3)),
    ]);
    let proposal = find_proposal(&state, "parser-impl");
    assert_eq!(proposal.state, WorkTaskState::Yielded);
    assert_eq!(proposal.scope.paths.len(), 2, "yield preserves local work");
    // Completion without a prior settle is premature from yielded: it
    // stays pending (a settle may still arrive), never applied.
    assert!(state.pending.iter().any(|p| p.message_id == hex64(b'f')));
}

#[test]
fn supersede_replaces_decision_then_new_decision_applies() {
    let state = apply_all(&[
        (
            "a",
            "linux-dev",
            intent("parser-impl", "linux-dev", 1, Some("human")),
        ),
        ("c", "human", accept('a')),
        ("d", "human", {
            WorkProfile::WorkSuperseded(feanorfs_common::WorkSupersededProfile {
                task_id: "parser-impl".to_string(),
                proposal_message_id: hex64(b'a'),
                superseded_decision_message_id: hex64(b'c'),
                reason: Some("narrow after review".to_string()),
            })
        }),
        ("e", "human", narrow('a', "src/parser-impl.rs")),
    ]);
    let proposal = find_proposal(&state, "parser-impl");
    assert_eq!(proposal.state, WorkTaskState::Accepted);
    assert_eq!(proposal.decision.as_ref().unwrap().message_id, hex64(b'e'));
    assert_eq!(proposal.scope.paths, vec!["src/parser-impl.rs".to_string()]);
    assert!(proposal.superseded_decisions.contains(&hex64(b'c')));
}

#[test]
fn store_roundtrips_and_fails_closed_on_corrupt_or_newer_schema() {
    let dir = tempfile::tempdir().unwrap();
    let store = WorkStore::open(dir.path()).unwrap();
    let mut state = store.load().unwrap();
    apply_batch(
        &mut state,
        &[message(
            'a',
            "linux-dev",
            &intent("parser-impl", "linux-dev", 1, None),
        )],
        false,
    );
    store
        .update(|persisted| {
            *persisted = state.clone();
            Ok(())
        })
        .unwrap();
    let reloaded = WorkStore::open(dir.path()).unwrap().load().unwrap();
    assert_eq!(reloaded.tasks.len(), 1);

    // Corrupt state fails closed on the already-open handle.
    std::fs::write(store.path(), "not json at all").unwrap();
    assert!(store.load().is_err());

    // Newer schema fails closed at open time.
    let mut newer = WorkStateFile::fresh();
    newer.schema_version = WORK_STATE_SCHEMA_VERSION + 1;
    std::fs::write(store.path(), serde_json::to_string_pretty(&newer).unwrap()).unwrap();
    assert!(WorkStore::open(dir.path()).is_err());
}

#[test]
fn rebuild_after_cursor_reset_is_incomplete_without_acceptance_inference() {
    let mut state = WorkStateFile::fresh();
    // Decision observed in the rebuild window without its proposal.
    let messages = vec![message('c', "human", &accept('a'))];
    apply_batch(&mut state, &messages, true);
    assert!(state.incomplete || state.tasks.is_empty());
    assert!(
        state.tasks.is_empty(),
        "no acceptance inference without proposal"
    );
    assert_eq!(state.pending.len(), 1);
}

#[test]
fn bound_exhaustion_drops_new_intents_deterministically() {
    let mut state = WorkStateFile::fresh();
    for index in 0..(WORK_MAX_ACTIVE_TASKS + WORK_MAX_TERMINAL_TASKS + 2) {
        let task_id = format!("task-{index:03}");
        let messages = vec![message(
            (b'a' + (index % 26) as u8) as char,
            "agent-a",
            &intent(&task_id, "agent-a", 1, None),
        )];
        apply_batch(&mut state, &messages, false);
    }
    assert!(state.tasks.len() <= WORK_MAX_ACTIVE_TASKS + WORK_MAX_TERMINAL_TASKS);
    assert!(state.dropped_count >= 2, "overflow intents must be dropped");
    // Dropped intents are bound exhaustion on non-terminal data.
    assert!(
        state.incomplete,
        "dropped intents mark the projection incomplete"
    );
}

fn yield_profile(task_id: &str, intent_id: char, sequence: u64, reason: &str) -> WorkProfile {
    WorkProfile::WorkYield(feanorfs_common::WorkYieldProfile {
        task_id: task_id.to_string(),
        intent_message_id: hex64(intent_id as u8),
        sequence,
        reason: Some(reason.to_string()),
    })
}

#[test]
fn equal_sequence_author_forks_converge_smaller_id_wins_in_both_orders_and_batches() {
    let intent_a = (
        "a",
        "linux-dev",
        intent("parser-impl", "linux-dev", 1, Some("human")),
    );
    let accept_c = ("c", "human", accept('a'));
    let yield_e = (
        "e",
        "linux-dev",
        yield_profile("parser-impl", 'a', 2, "handing overlap to mac-test"),
    );
    let yield_f = (
        "f",
        "linux-dev",
        yield_profile("parser-impl", 'a', 2, "handing overlap to mac-test (fork)"),
    );

    // Same batch, canonical order (e before f): e applies, f evidenced.
    let state = apply_all(&[
        intent_a.clone(),
        accept_c.clone(),
        yield_e.clone(),
        yield_f.clone(),
    ]);
    let proposal = find_proposal(&state, "parser-impl");
    assert_eq!(proposal.state, WorkTaskState::Yielded);
    assert_eq!(proposal.source_message_id, hex64(b'e'));
    assert!(state
        .evidence
        .iter()
        .any(|e| e.disposition == "sequence_decreased"));
    assert!(state.evidence.iter().any(|e| e.message_id == hex64(b'f')));

    // Same batch, reversed author order (f before e): candidates are
    // sorted by canonical id so e still wins deterministically.
    let state = apply_all(&[
        intent_a.clone(),
        accept_c.clone(),
        yield_f.clone(),
        yield_e.clone(),
    ]);
    let proposal = find_proposal(&state, "parser-impl");
    assert_eq!(proposal.state, WorkTaskState::Yielded);
    assert_eq!(proposal.source_message_id, hex64(b'e'));

    // Across separate batches: the larger fork arrives first and is
    // applied, then the smaller fork arrives and displaces it via its
    // restore snapshot; both orders converge to e applied, f evidenced.
    let mut state = apply_all(&[intent_a.clone(), accept_c.clone(), yield_f.clone()]);
    let proposal = find_proposal(&state, "parser-impl");
    assert_eq!(
        proposal.source_message_id,
        hex64(b'f'),
        "larger arrives first"
    );
    apply_batch(&mut state, &[message('e', "linux-dev", &yield_e.2)], false);
    let proposal = find_proposal(&state, "parser-impl");
    assert_eq!(proposal.state, WorkTaskState::Yielded);
    assert_eq!(
        proposal.source_message_id,
        hex64(b'e'),
        "smaller displaces larger"
    );
    assert!(state
        .evidence
        .iter()
        .any(|e| e.message_id == hex64(b'f') && e.disposition == "sequence_decreased"));
}

#[test]
fn equal_sequence_complete_fork_smaller_id_wins_across_batches() {
    let intent_a = (
        "a",
        "linux-dev",
        intent("parser-impl", "linux-dev", 1, Some("human")),
    );
    let accept_c = ("c", "human", accept('a'));
    let settle_e = ("e", "linux-dev", settled("parser-impl", 'a', 2));
    let complete_g = ("g", "linux-dev", completed("parser-impl", 'a', 3));
    let complete_h = ("h", "linux-dev", {
        WorkProfile::WorkCompleted(feanorfs_common::WorkCompletedProfile {
            task_id: "parser-impl".to_string(),
            intent_message_id: hex64(b'a'),
            sequence: 3,
            outcome: "Done via fork.".to_string(),
        })
    });

    let mut state = apply_all(&[
        intent_a.clone(),
        accept_c.clone(),
        settle_e.clone(),
        complete_h.clone(),
    ]);
    assert_eq!(
        find_proposal(&state, "parser-impl").source_message_id,
        hex64(b'h')
    );
    // The smaller complete arrives later and displaces the larger one.
    apply_batch(
        &mut state,
        &[message('g', "linux-dev", &complete_g.2)],
        false,
    );
    let proposal = find_proposal(&state, "parser-impl");
    assert_eq!(proposal.state, WorkTaskState::Completed);
    assert_eq!(proposal.source_message_id, hex64(b'g'));
    assert!(state
        .evidence
        .iter()
        .any(|e| e.message_id == hex64(b'h') && e.disposition == "sequence_decreased"));
}

#[test]
fn concurrent_decisions_converge_smaller_id_wins_in_both_orders() {
    let intent_a = (
        "a",
        "linux-dev",
        intent("parser-impl", "linux-dev", 1, Some("human")),
    );
    // accept 'c' (smaller) and reject 'd' (larger).
    let accept_c = ("c", "human", accept('a'));
    let reject_d = ("d", "human", reject('a'));

    // Smaller first: c applies, d is evidenced.
    let state = apply_all(&[intent_a.clone(), accept_c.clone(), reject_d.clone()]);
    let proposal = find_proposal(&state, "parser-impl");
    assert_eq!(proposal.state, WorkTaskState::Accepted);
    assert_eq!(proposal.decision.as_ref().unwrap().message_id, hex64(b'c'));
    assert!(state
        .evidence
        .iter()
        .any(|e| e.message_id == hex64(b'd') && e.disposition == "decision_already_applied"));

    // Larger first (separate batch): d applies, then c displaces it via
    // the decision restore snapshot; both orders converge to c applied.
    let mut state = apply_all(&[intent_a.clone(), reject_d.clone()]);
    let proposal = find_proposal(&state, "parser-impl");
    assert_eq!(proposal.state, WorkTaskState::Rejected);
    assert_eq!(proposal.decision.as_ref().unwrap().message_id, hex64(b'd'));
    apply_batch(&mut state, &[message('c', "human", &accept_c.2)], false);
    let proposal = find_proposal(&state, "parser-impl");
    assert_eq!(
        proposal.state,
        WorkTaskState::Accepted,
        "smaller decision displaces"
    );
    assert_eq!(proposal.decision.as_ref().unwrap().message_id, hex64(b'c'));
    assert!(state
        .evidence
        .iter()
        .any(|e| e.message_id == hex64(b'd') && e.disposition == "decision_already_applied"));
}

#[test]
fn concurrent_decisions_do_not_unwind_built_upon_author_transitions() {
    // A decision that an author transition built on is not displaced by a
    // smaller decision: source_message_id no longer matches the applied
    // decision, so the incoming decision is evidenced.
    let state = apply_all(&[
        (
            "a",
            "linux-dev",
            intent("parser-impl", "linux-dev", 1, Some("human")),
        ),
        ("c", "human", accept('a')),
        (
            "e",
            "linux-dev",
            yield_profile("parser-impl", 'a', 2, "yield"),
        ),
        ("d", "human", reject('a')),
    ]);
    let proposal = find_proposal(&state, "parser-impl");
    assert_eq!(proposal.state, WorkTaskState::Yielded);
    assert_eq!(proposal.decision.as_ref().unwrap().message_id, hex64(b'c'));
    assert!(state
        .evidence
        .iter()
        .any(|e| e.message_id == hex64(b'd') && e.disposition == "decision_already_applied"));
}

#[test]
fn mutual_dependency_cycle_smaller_intent_wins_in_both_orders() {
    // A (task-a, depends on task-b, id 'b') and B (task-b, depends on
    // task-a, id 'c'): 'b' < 'c', so A must apply and B must be
    // evidenced as a dependency cycle in both arrival orders.
    let mut a = intent("task-a", "agent-a", 1, None);
    let WorkProfile::WorkIntent(inner) = &mut a else {
        unreachable!()
    };
    inner.dependencies = vec!["task-b".to_string()];
    let mut b = intent("task-b", "agent-b", 1, None);
    let WorkProfile::WorkIntent(inner) = &mut b else {
        unreachable!()
    };
    inner.dependencies = vec!["task-a".to_string()];

    // Order 1: A ('b') first, then B ('c') is evidenced.
    let state = apply_all(&[("b", "agent-a", a.clone()), ("c", "agent-b", b.clone())]);
    assert!(any_proposal_with_intent(&state.tasks, &hex64(b'b')));
    assert!(!any_proposal_with_intent(&state.tasks, &hex64(b'c')));
    let cycle = state
        .evidence
        .iter()
        .find(|e| e.disposition == "dependency_cycle");
    assert!(cycle.is_some(), "cycle must be evidenced");
    assert_eq!(cycle.unwrap().message_id, hex64(b'c'));

    // Order 2: B ('c') arrives first and is applied, then A ('b')
    // arrives and displaces B's record to evidence; converge to A.
    let mut state = apply_all(&[("c", "agent-b", b.clone())]);
    assert!(any_proposal_with_intent(&state.tasks, &hex64(b'c')));
    apply_batch(&mut state, &[message('b', "agent-a", &a)], false);
    assert!(
        any_proposal_with_intent(&state.tasks, &hex64(b'b')),
        "smaller intent applies"
    );
    assert!(
        !any_proposal_with_intent(&state.tasks, &hex64(b'c')),
        "larger record downgraded to evidence"
    );
    let cycle = state
        .evidence
        .iter()
        .find(|e| e.disposition == "dependency_cycle");
    assert!(cycle.is_some(), "cycle must be evidenced");
    assert_eq!(cycle.unwrap().message_id, hex64(b'c'));
}

#[test]
fn maintain_bounds_eviction_of_non_terminal_sets_incomplete() {
    let mut state = WorkStateFile::fresh();
    // WORK_MAX_PROPOSALS_PER_TASK + 1 proposals for one task: the lowest
    // (sequence, message id) proposal is non-terminal and is evicted.
    for index in 0..=WORK_MAX_PROPOSALS_PER_TASK {
        let messages = vec![message(
            (b'a' + index as u8) as char,
            "agent-a",
            &intent("task-a", "agent-a", index as u64 + 1, None),
        )];
        apply_batch(&mut state, &messages, false);
    }
    assert!(state.tasks[0].proposals.len() <= WORK_MAX_PROPOSALS_PER_TASK);
    assert!(
        state.incomplete,
        "evicting a non-terminal proposal marks the projection incomplete"
    );
}

#[test]
fn simultaneous_terminal_eviction_uses_priority_not_vector_order() {
    let mut state = apply_all(&[("a", "agent-a", intent("active", "agent-a", 1, None))]);
    let template = state.tasks[0].clone();
    let count = WORK_MAX_TERMINAL_TASKS + 4;
    // Reverse vector order relative to eviction priority.
    for index in (0..count).rev() {
        let mut task = template.clone();
        task.task_id = format!("done-{index:04}");
        task.proposals[0].state = WorkTaskState::Completed;
        task.proposals[0].sequence = index as u64 + 1;
        state.tasks.push(task);
    }
    maintain_bounds(&mut state);
    assert_eq!(state.tasks.len(), WORK_MAX_TERMINAL_TASKS + 1);
    assert_eq!(
        serde_json::to_value(&state.tasks[0]).unwrap(),
        serde_json::to_value(&template).unwrap()
    );
    for index in 0..count {
        assert_eq!(
            state
                .tasks
                .iter()
                .any(|task| task.task_id == format!("done-{index:04}")),
            index >= 4
        );
    }
    assert!(!state.incomplete);
}

#[test]
fn narrow_wildcards_never_expand_exact_or_glob_scope() {
    let state = apply_all(&[
        (
            "a",
            "agent-a",
            intent("task-a", "agent-a", 1, Some("human")),
        ),
        ("b", "human", narrow('a', "src/**")),
    ]);
    assert_eq!(
        find_proposal(&state, "task-a").state,
        WorkTaskState::Proposed
    );
    assert!(state
        .evidence
        .iter()
        .any(|entry| entry.disposition == WorkRejectReason::NarrowOutsideScope.as_str()));
    let mut scope = find_proposal(&state, "task-a").scope.clone();
    for paths in [vec!["src/**".into()], vec!["src/task-a.rs/**".into()]] {
        assert!(!narrow_within_scope(&scope, &paths, &[]));
    }
    scope.paths = vec!["src/parser/**".into()];
    assert!(!narrow_within_scope(&scope, &["src/**".into()], &[]));
    assert!(narrow_within_scope(
        &scope,
        &["src/parser/ast/**".into()],
        &[]
    ));
    assert!(narrow_within_scope(
        &scope,
        &["src/parser/ast.rs".into()],
        &[]
    ));
    assert!(!narrow_within_scope(
        &scope,
        &["src/parser2/**".into()],
        &[]
    ));
    assert!(!narrow_within_scope(&scope, &[], &["unclaimed".into()]));
}

#[test]
fn maintain_bounds_terminal_eviction_does_not_mark_incomplete() {
    let mut state = WorkStateFile::fresh();
    // All terminal tasks: routine eviction must not mark incomplete.
    for index in 0..(WORK_MAX_TERMINAL_TASKS + 1) {
        let task_id = format!("done-{index:03}");
        let mut state_now = WorkStateFile::fresh();
        let messages = vec![
            message(
                'a',
                "agent-a",
                &intent(&task_id, "agent-a", 1, Some("human")),
            ),
            message('b', "human", &accept('a')),
            message('c', "agent-a", &settled(&task_id, 'a', 2)),
            message('d', "agent-a", &completed(&task_id, 'a', 3)),
        ];
        apply_batch(&mut state_now, &messages, false);
        let completed_proposal = state_now.tasks[0].proposals.remove(0);
        assert_eq!(completed_proposal.state, WorkTaskState::Completed);
        state.tasks.push(WorkTaskRecord {
            task_id,
            proposals: vec![completed_proposal],
            updated_at_ms: 1,
        });
    }
    maintain_bounds(&mut state);
    assert!(
        !state.incomplete,
        "routine trimming of terminal records never marks incomplete"
    );
    assert!(state.tasks.len() <= WORK_MAX_TERMINAL_TASKS);
}

#[test]
fn rebuild_clears_incomplete_after_clean_scan() {
    // A deliberately rebuilt projection is complete again when the
    // bounded window covers the closure without bound exhaustion.
    let mut state = WorkStateFile::fresh();
    state.incomplete = true;
    let messages = vec![
        message(
            'a',
            "linux-dev",
            &intent("parser-impl", "linux-dev", 1, Some("human")),
        ),
        message('c', "human", &accept('a')),
    ];
    apply_batch(&mut state, &messages, true);
    assert!(!state.incomplete, "clean rebuild clears incomplete");
    assert_eq!(state.tasks.len(), 1);
    assert_eq!(state.tasks[0].proposals[0].state, WorkTaskState::Accepted);
}

#[test]
fn causal_base_satisfied_via_applied_set_not_seen() {
    // A base in `applied` satisfies the causal gate.
    let mut a = intent("task-a", "agent-a", 1, None);
    let WorkProfile::WorkIntent(inner) = &mut a else {
        unreachable!()
    };
    inner.causal_base = None;
    let mut b = intent("task-b", "agent-b", 1, None);
    let WorkProfile::WorkIntent(inner) = &mut b else {
        unreachable!()
    };
    inner.causal_base = Some(hex64(b'a'));
    let state = apply_all(&[("a", "agent-a", a), ("b", "agent-b", b.clone())]);
    assert!(any_proposal_with_intent(&state.tasks, &hex64(b'b')));
    assert!(state.applied.contains(&hex64(b'a')));
    assert!(state.applied.contains(&hex64(b'b')));

    // A base that was only seen (evidenced fork loser) is NOT satisfied:
    // the dependent intent stays pending even though the id is in seen.
    let mut c = intent("task-c", "agent-c", 1, None);
    let WorkProfile::WorkIntent(inner) = &mut c else {
        unreachable!()
    };
    // 'd' is the fork loser: in seen, never applied.
    inner.causal_base = Some(hex64(b'd'));
    // Fork: 'd' repeats 'b's (task, agent, sequence); 'd' > 'b' loses.
    let mut d = intent("task-b", "agent-b", 1, None);
    let WorkProfile::WorkIntent(inner) = &mut d else {
        unreachable!()
    };
    inner.causal_base = Some(hex64(b'a'));
    let mut state = apply_all(&[
        ("a", "agent-a", intent("task-a", "agent-a", 1, None)),
        ("b", "agent-b", b.clone()),
        ("d", "agent-b", d),
    ]);
    assert!(state
        .evidence
        .iter()
        .any(|e| e.message_id == hex64(b'd') && e.disposition == "sequence_decreased"));
    assert!(state.seen.contains(&hex64(b'd')));
    assert!(!state.applied.contains(&hex64(b'd')));
    apply_batch(&mut state, &[message('c', "agent-c", &c)], false);
    assert!(
        !any_proposal_with_intent(&state.tasks, &hex64(b'c')),
        "base only in seen never satisfies the causal gate"
    );
    assert!(state.pending.iter().any(|p| p.message_id == hex64(b'c')));
}

#[test]
fn capabilities_present_on_status_and_preserved_through_transitions() {
    let mut intent_profile = intent("parser-impl", "linux-dev", 1, Some("human"));
    let WorkProfile::WorkIntent(inner) = &mut intent_profile else {
        unreachable!()
    };
    inner.capabilities = vec!["rust".to_string(), "wasm".to_string()];
    let state = apply_all(&[
        ("a", "linux-dev", intent_profile),
        ("c", "human", accept('a')),
        ("e", "linux-dev", {
            WorkProfile::WorkAmendment(feanorfs_common::WorkAmendmentProfile {
                task_id: "parser-impl".to_string(),
                intent_message_id: hex64(b'a'),
                sequence: 2,
                paths: Some(vec!["src/parser-impl.rs".to_string()]),
                concerns: None,
                dependencies: None,
                approval_decision_id: None,
                reason: Some("narrow within original scope".to_string()),
            })
        }),
    ]);
    let proposal = find_proposal(&state, "parser-impl");
    assert_eq!(
        proposal.capabilities,
        vec!["rust".to_string(), "wasm".to_string()]
    );
    let result = status_result(&state, 0, false);
    assert_eq!(
        result.tasks[0].proposals[0].capabilities,
        vec!["rust".to_string(), "wasm".to_string()]
    );
    assert_eq!(proposal.state, WorkTaskState::Accepted);
    assert_eq!(proposal.scope.paths, vec!["src/parser-impl.rs".to_string()]);
}

#[test]
fn amendment_expansion_requires_approval_and_applies_with_valid_approval() {
    let intent_a = intent("parser-impl", "linux-dev", 1, Some("human"));
    // Original scope: src/parser-impl.rs only.
    let state = apply_all(&[("a", "linux-dev", intent_a), ("c", "human", accept('a'))]);
    let proposal = find_proposal(&state, "parser-impl");
    assert_eq!(proposal.state, WorkTaskState::Accepted);

    // Expansion beyond the original scope without approval is evidenced
    // and leaves the record unchanged.
    let state = apply_all(&[
        (
            "a",
            "linux-dev",
            intent("parser-impl", "linux-dev", 1, Some("human")),
        ),
        ("c", "human", accept('a')),
        ("e", "linux-dev", {
            WorkProfile::WorkAmendment(feanorfs_common::WorkAmendmentProfile {
                task_id: "parser-impl".to_string(),
                intent_message_id: hex64(b'a'),
                sequence: 2,
                paths: Some(vec!["outside/scope.rs".to_string()]),
                concerns: None,
                dependencies: None,
                approval_decision_id: None,
                reason: Some("expand".to_string()),
            })
        }),
    ]);
    let proposal = find_proposal(&state, "parser-impl");
    assert_eq!(
        proposal.state,
        WorkTaskState::Accepted,
        "rejected amendment leaves the record unchanged"
    );
    assert_eq!(proposal.scope.paths.len(), 2, "original scope preserved");
    assert!(state
        .evidence
        .iter()
        .any(|e| { e.disposition == "amendment_expands_scope_without_approval" }));

    // Same expansion WITH the applied decision id as approval applies.
    let state = apply_all(&[
        (
            "a",
            "linux-dev",
            intent("parser-impl", "linux-dev", 1, Some("human")),
        ),
        ("c", "human", accept('a')),
        ("e", "linux-dev", {
            WorkProfile::WorkAmendment(feanorfs_common::WorkAmendmentProfile {
                task_id: "parser-impl".to_string(),
                intent_message_id: hex64(b'a'),
                sequence: 2,
                paths: Some(vec!["outside/scope.rs".to_string()]),
                concerns: None,
                dependencies: None,
                approval_decision_id: Some(hex64(b'c')),
                reason: Some("coordinator-approved expansion".to_string()),
            })
        }),
    ]);
    let proposal = find_proposal(&state, "parser-impl");
    assert_eq!(
        proposal.scope.paths,
        vec!["outside/scope.rs".to_string()],
        "approved expansion applies"
    );
    assert_eq!(proposal.amendments.len(), 1);
    assert_eq!(
        proposal.amendments[0].approval_decision_id.as_deref(),
        Some(hex64(b'c').as_str())
    );
    // The approval ref is exposed in status causal_refs.
    let result = status_result(&state, 0, false);
    assert!(result.tasks[0].proposals[0]
        .causal_refs
        .contains(&hex64(b'c')));
}

#[test]
fn amendment_with_wrong_approval_reference_is_rejected() {
    let state = apply_all(&[
        (
            "a",
            "linux-dev",
            intent("parser-impl", "linux-dev", 1, Some("human")),
        ),
        ("c", "human", accept('a')),
        ("e", "linux-dev", {
            WorkProfile::WorkAmendment(feanorfs_common::WorkAmendmentProfile {
                task_id: "parser-impl".to_string(),
                intent_message_id: hex64(b'a'),
                sequence: 2,
                paths: Some(vec!["outside/scope.rs".to_string()]),
                concerns: None,
                dependencies: None,
                // 'd' is not the applied decision id ('c').
                approval_decision_id: Some(hex64(b'd')),
                reason: Some("stale approval".to_string()),
            })
        }),
    ]);
    let proposal = find_proposal(&state, "parser-impl");
    assert_eq!(proposal.scope.paths.len(), 2, "scope unchanged");
    assert!(state
        .evidence
        .iter()
        .any(|e| { e.disposition == "amendment_expands_scope_without_approval" }));
}

#[test]
fn amendment_within_original_scope_applies_without_approval() {
    let state = apply_all(&[
        (
            "a",
            "linux-dev",
            intent("parser-impl", "linux-dev", 1, Some("human")),
        ),
        ("c", "human", accept('a')),
        ("e", "linux-dev", {
            WorkProfile::WorkAmendment(feanorfs_common::WorkAmendmentProfile {
                task_id: "parser-impl".to_string(),
                intent_message_id: hex64(b'a'),
                sequence: 2,
                paths: Some(vec!["src/parser-impl.rs".to_string()]),
                concerns: None,
                dependencies: None,
                approval_decision_id: None,
                reason: Some("narrow within original".to_string()),
            })
        }),
    ]);
    let proposal = find_proposal(&state, "parser-impl");
    assert_eq!(
        proposal.scope.paths,
        vec!["src/parser-impl.rs".to_string()],
        "in-scope amendment applies without approval"
    );
    assert_eq!(proposal.amendments.len(), 1);
}

#[test]
fn coordinator_less_proposal_author_is_the_authority() {
    // Without a named coordinator, the proposal's author is the
    // authorized decision maker; the observer/human fallback is gone.
    let state = apply_all(&[
        (
            "a",
            "linux-dev",
            intent("parser-impl", "linux-dev", 1, None),
        ),
        ("c", "human", accept('a')),
    ]);
    let proposal = find_proposal(&state, "parser-impl");
    assert_eq!(proposal.state, WorkTaskState::Proposed);
    assert!(proposal.decision.is_none());
    assert!(state
        .evidence
        .iter()
        .any(|e| e.disposition == "unauthorized_coordinator"));

    // The author's own decision applies without a named coordinator.
    let state = apply_all(&[
        (
            "a",
            "linux-dev",
            intent("parser-impl", "linux-dev", 1, None),
        ),
        ("c", "linux-dev", accept('a')),
    ]);
    let proposal = find_proposal(&state, "parser-impl");
    assert_eq!(proposal.state, WorkTaskState::Accepted);
    assert_eq!(proposal.decision.as_ref().unwrap().message_id, hex64(b'c'));
}
