use super::dispatch::*;
use super::reply::*;
use super::*;
#[cfg(test)]
mod offer_tests {
    use super::offers_from_messages;
    use feanorfs_common::{
        encode_integrator_profile, AgentMessage, AgentMessageKind, IntegratorProfile,
    };

    fn message(id: u8, from: &str, to: &str, profile: &IntegratorProfile) -> AgentMessage {
        AgentMessage {
            message_id: std::iter::repeat_n(char::from(b'a' + id), 64).collect(),
            from: from.to_string(),
            to: to.to_string(),
            kind: AgentMessageKind::Request,
            body: encode_integrator_profile(profile).unwrap(),
            about_snapshot: "b".repeat(64),
            reply_to: None,
            created_at_ms: i64::from(id),
            about_workspace: None,
        }
    }

    fn assignment(attempt: u32, selected: &str) -> IntegratorProfile {
        IntegratorProfile::Assignment {
            assignment_id: "0".repeat(32),
            attempt,
            selected: selected.to_string(),
            about_snapshot: "b".repeat(64),
            roster_fingerprint: "c".repeat(64),
            neutral_integrator: true,
            task: "integrate batch".to_string(),
        }
    }

    #[test]
    fn open_offer_becomes_superseded_by_a_newer_attempt() {
        let first = message(1, "human", "mac", &assignment(0, "mac"));
        let offers = offers_from_messages("mac", std::slice::from_ref(&first));
        assert_eq!(offers.len(), 1);
        assert!(offers[0].is_open());
        assert_eq!(offers[0].dispatcher, "human");

        let accepted = message(
            2,
            "mac",
            "human",
            &IntegratorProfile::Accepted {
                assignment_id: "0".repeat(32),
                attempt: 0,
                about_snapshot: "b".repeat(64),
            },
        );
        let second = message(3, "human", "linux", &assignment(1, "linux"));
        let offers = offers_from_messages("mac", &[second, accepted, first]);
        assert!(offers[0].accepted);
        assert_eq!(offers[0].superseded_by, Some((1, "linux".to_string())));
        assert!(!offers[0].is_open());
        assert!(offers_from_messages("other", &[]).is_empty());
    }
}

#[cfg(test)]
#[allow(clippy::module_inception)]
mod tests {
    use super::*;
    use feanorfs_common::IntegratorDigest;

    fn attempt(attempt: u32, state: IntegratorAttemptState) -> IntegratorAttempt {
        IntegratorAttempt {
            attempt,
            selected: "agent-b".to_string(),
            state,
            offered_at_ms: 1,
            request_message_id: Some("a".repeat(64)),
            acceptance_message_id: None,
            terminal_message_id: None,
            reason: None,
        }
    }

    fn assignment(state: IntegratorAssignmentState) -> PersistedIntegratorAssignment {
        PersistedIntegratorAssignment {
            assignment_id: "0123456789abcdef0123456789abcdef".to_string(),
            selection_nonce: "f".repeat(64),
            about_snapshot: "a".repeat(64),
            roster_fingerprint: "b".repeat(64),
            ranked: vec!["agent-b".to_string(), "agent-a".to_string()],
            neutral_integrator: true,
            eligible: vec!["agent-a".to_string(), "agent-b".to_string()],
            task_summary: "Integrate parser implementation and tests".to_string(),
            required_capabilities: vec![],
            ack_timeout_ms: None,
            conflict_authors: vec![],
            excluded: vec![],
            state,
            attempts: vec![attempt(0, IntegratorAttemptState::Accepted)],
            created_at_ms: 1,
            updated_at_ms: 1,
            inbox_cursor: None,
            digest: None,
        }
    }

    fn message(
        profile: &IntegratorProfile,
        reply_to: Option<&str>,
    ) -> feanorfs_common::AgentMessage {
        feanorfs_common::AgentMessage {
            message_id: "c".repeat(64),
            from: "agent-b".to_string(),
            to: "human".to_string(),
            kind: match profile {
                IntegratorProfile::Accepted { .. } => AgentMessageKind::Status,
                IntegratorProfile::Result { .. } => AgentMessageKind::Result,
                IntegratorProfile::Blocked { .. } => AgentMessageKind::Blocked,
                IntegratorProfile::Assignment { .. } => AgentMessageKind::Request,
            },
            body: encode_integrator_profile(profile).unwrap(),
            about_snapshot: "a".repeat(64),
            about_workspace: None,
            reply_to: reply_to.map(str::to_string),
            created_at_ms: 2,
        }
    }

    fn digest(state: IntegratorOutcomeState) -> IntegratorDigest {
        IntegratorDigest {
            assignment_id: "0123456789abcdef0123456789abcdef".to_string(),
            integrator: "agent-b".to_string(),
            about_snapshot: "a".repeat(64),
            inspected_snapshot: "a".repeat(64),
            state,
            landed_paths: 12,
            resolved_conflicts: 3,
            remaining_conflicts: 0,
            verification: feanorfs_common::VerificationSummary {
                status: feanorfs_common::VerificationStatus::Passed,
                summary: "84 tests passed".to_string(),
                ..Default::default()
            },
            outcome: "Integrated parser implementation and tests.".to_string(),
            risks: vec![],
            decision_required: (state == IntegratorOutcomeState::RequiresHuman)
                .then(|| "Choose which conflict version to keep".to_string()),
        }
    }

    #[test]
    fn acceptance_transitions_offered_to_accepted() {
        let mut a = assignment(IntegratorAssignmentState::Offered);
        a.attempts[0].state = IntegratorAttemptState::Offered;
        let profile = IntegratorProfile::Accepted {
            assignment_id: a.assignment_id.clone(),
            attempt: 0,
            about_snapshot: a.about_snapshot.clone(),
        };
        assert!(apply_profile(
            &mut a,
            &profile,
            &message(&profile, Some(&"a".repeat(64))),
            "human",
            2
        )
        .unwrap());
        assert_eq!(a.state, IntegratorAssignmentState::Accepted);
        assert_eq!(a.attempts[0].state, IntegratorAttemptState::Accepted);
        assert!(a.attempts[0].acceptance_message_id.is_some());
    }

    #[test]
    fn reply_envelope_and_digest_are_bound_to_the_current_attempt() {
        let a = assignment(IntegratorAssignmentState::Accepted);
        let profile = IntegratorProfile::Result {
            assignment_id: a.assignment_id.clone(),
            attempt: 0,
            about_snapshot: a.about_snapshot.clone(),
            digest: Box::new(digest(IntegratorOutcomeState::Completed)),
        };
        let request_id = "a".repeat(64);
        let valid = message(&profile, Some(&request_id));
        assert!(profile_message_matches(&a, &profile, &valid, "human"));

        let mut wrong = valid.clone();
        wrong.from = "agent-a".into();
        assert!(!profile_message_matches(&a, &profile, &wrong, "human"));
        let mut wrong = valid.clone();
        wrong.to = "other-dispatcher".into();
        assert!(!profile_message_matches(&a, &profile, &wrong, "human"));
        let mut wrong = valid.clone();
        wrong.kind = AgentMessageKind::Blocked;
        assert!(!profile_message_matches(&a, &profile, &wrong, "human"));
        let mut wrong = valid.clone();
        wrong.about_snapshot = "b".repeat(64);
        assert!(!profile_message_matches(&a, &profile, &wrong, "human"));
        let mut wrong = valid;
        wrong.reply_to = Some("b".repeat(64));
        assert!(!profile_message_matches(&a, &profile, &wrong, "human"));

        let mut wrong_profile = profile.clone();
        let IntegratorProfile::Result { digest, .. } = &mut wrong_profile else {
            unreachable!()
        };
        digest.integrator = "agent-a".into();
        assert!(!profile_message_matches(
            &a,
            &wrong_profile,
            &message(&wrong_profile, Some(&request_id)),
            "human",
        ));
    }

    #[test]
    fn stale_and_duplicate_replies_are_harmless() {
        let mut a = assignment(IntegratorAssignmentState::Accepted);
        let result = IntegratorProfile::Result {
            assignment_id: a.assignment_id.clone(),
            attempt: 0,
            about_snapshot: a.about_snapshot.clone(),
            digest: Box::new(digest(IntegratorOutcomeState::Completed)),
        };
        // Missing reply_to: rejected.
        assert!(!apply_profile(&mut a, &result, &message(&result, None), "human", 2).unwrap());
        // Wrong assignment id: rejected.
        let mut other = result.clone();
        let IntegratorProfile::Result {
            assignment_id,
            digest,
            ..
        } = &mut other
        else {
            unreachable!()
        };
        *assignment_id = "11111111111111111111111111111111".to_string();
        digest.assignment_id = assignment_id.clone();
        assert!(!apply_profile(
            &mut a,
            &other,
            &message(&other, Some(&"a".repeat(64))),
            "human",
            2
        )
        .unwrap());
        // Wrong attempt: rejected.
        let mut stale = result.clone();
        let IntegratorProfile::Result { attempt, .. } = &mut stale else {
            unreachable!()
        };
        *attempt = 7;
        assert!(!apply_profile(
            &mut a,
            &stale,
            &message(&stale, Some(&"a".repeat(64))),
            "human",
            2
        )
        .unwrap());
        // Superseded attempt: rejected.
        let mut superseded = assignment(IntegratorAssignmentState::Offered);
        superseded.attempts[0].state = IntegratorAttemptState::Superseded;
        assert!(!apply_profile(
            &mut superseded,
            &result,
            &message(&result, Some(&"a".repeat(64))),
            "human",
            2,
        )
        .unwrap());
    }

    #[test]
    fn result_completes_and_blocked_fails_closed() {
        let mut a = assignment(IntegratorAssignmentState::Accepted);
        let result = IntegratorProfile::Result {
            assignment_id: a.assignment_id.clone(),
            attempt: 0,
            about_snapshot: a.about_snapshot.clone(),
            digest: Box::new(digest(IntegratorOutcomeState::Completed)),
        };
        assert!(apply_profile(
            &mut a,
            &result,
            &message(&result, Some(&"a".repeat(64))),
            "human",
            2
        )
        .unwrap());
        assert_eq!(a.state, IntegratorAssignmentState::Completed);
        assert!(a.digest.is_some());
        assert_eq!(
            a.attempts[0].terminal_message_id.as_deref(),
            Some("c".repeat(64).as_str())
        );

        let mut b = assignment(IntegratorAssignmentState::Accepted);
        let blocked = IntegratorProfile::Blocked {
            assignment_id: b.assignment_id.clone(),
            attempt: 0,
            about_snapshot: b.about_snapshot.clone(),
            reason: "Missing iOS toolchain".to_string(),
        };
        assert!(apply_profile(
            &mut b,
            &blocked,
            &message(&blocked, Some(&"a".repeat(64))),
            "human",
            2,
        )
        .unwrap());
        assert_eq!(b.state, IntegratorAssignmentState::Blocked);
        assert_eq!(
            b.attempts[0].reason.as_deref(),
            Some("Missing iOS toolchain")
        );

        let mut c = assignment(IntegratorAssignmentState::Accepted);
        let human = IntegratorProfile::Result {
            assignment_id: c.assignment_id.clone(),
            attempt: 0,
            about_snapshot: c.about_snapshot.clone(),
            digest: Box::new(digest(IntegratorOutcomeState::RequiresHuman)),
        };
        assert!(apply_profile(
            &mut c,
            &human,
            &message(&human, Some(&"a".repeat(64))),
            "human",
            2
        )
        .unwrap());
        assert_eq!(c.state, IntegratorAssignmentState::RequiresHuman);
    }

    #[test]
    fn late_acceptance_after_supersession_is_rejected() {
        let mut a = assignment(IntegratorAssignmentState::Offered);
        a.attempts = vec![
            attempt(0, IntegratorAttemptState::Superseded),
            attempt(1, IntegratorAttemptState::Offered),
        ];
        a.state = IntegratorAssignmentState::Offered;
        let profile = IntegratorProfile::Accepted {
            assignment_id: a.assignment_id.clone(),
            attempt: 0,
            about_snapshot: a.about_snapshot.clone(),
        };
        assert!(!apply_profile(
            &mut a,
            &profile,
            &message(&profile, Some(&"a".repeat(64))),
            "human",
            2,
        )
        .unwrap());
        assert_eq!(a.state, IntegratorAssignmentState::Offered);
    }

    #[test]
    fn published_assignment_request_is_recoverable_by_exact_context() {
        let a = assignment(IntegratorAssignmentState::Offered);
        let attempt = &a.attempts[0];
        let profile = IntegratorProfile::Assignment {
            assignment_id: a.assignment_id.clone(),
            attempt: 0,
            selected: attempt.selected.clone(),
            about_snapshot: a.about_snapshot.clone(),
            roster_fingerprint: a.roster_fingerprint.clone(),
            neutral_integrator: a.neutral_integrator,
            task: a.task_summary.clone(),
        };
        let mut request = message(&profile, None);
        request.from = "human".into();
        request.to = attempt.selected.clone();
        request.kind = AgentMessageKind::Request;
        assert!(is_assignment_request(&a, attempt, "human", &request));
        request.to = "agent-a".into();
        assert!(!is_assignment_request(&a, attempt, "human", &request));
    }

    #[test]
    fn store_roundtrips_and_bounds_history() {
        let dir = tempfile::tempdir().unwrap();
        let store = IntegratorStore::open(dir.path()).unwrap();
        let mut assignment = assignment(IntegratorAssignmentState::Completed);
        store
            .update(|state| {
                archive(state, &assignment);
                Ok(())
            })
            .unwrap();
        // Fill history past the bound and assert truncation.
        for i in 0..(INTEGRATOR_MAX_HISTORY + 10) {
            assignment.assignment_id = format!("{i:032x}");
            assignment.updated_at_ms = 1_000 + i as i64;
            store
                .update(|state| {
                    archive(state, &assignment);
                    Ok(())
                })
                .unwrap();
        }
        let loaded = store.load().unwrap();
        assert_eq!(loaded.history.len(), INTEGRATOR_MAX_HISTORY);
        assert_eq!(loaded.schema_version, INTEGRATOR_STATE_SCHEMA_VERSION);
        // Newest updated first.
        assert_eq!(
            loaded.history[0].assignment_id,
            format!("{:032x}", INTEGRATOR_MAX_HISTORY + 9)
        );
    }

    #[test]
    fn legacy_schema1_active_state_migrates_to_accepted() {
        let dir = tempfile::tempdir().unwrap();
        let store = IntegratorStore::open(dir.path()).unwrap();
        store
            .update(|state| {
                state.active = Some(assignment(IntegratorAssignmentState::Accepted));
                Ok(())
            })
            .unwrap();
        // Rewrite the durable file exactly as a pre-migration dispatcher would
        // have stored it: schema version 1 with the removed "active" wire
        // values on both the assignment and its attempt.
        let path = store.path();
        let mut value: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        value["schema_version"] = serde_json::json!(1);
        fn set_active(value: &mut serde_json::Value) {
            match value {
                serde_json::Value::Object(object) => {
                    for (key, child) in object.iter_mut() {
                        if key == "state" && child.as_str() == Some("accepted") {
                            *child = serde_json::json!("active");
                        } else {
                            set_active(child);
                        }
                    }
                }
                serde_json::Value::Array(items) => {
                    for item in items {
                        set_active(item);
                    }
                }
                _ => {}
            }
        }
        set_active(&mut value);
        std::fs::write(&path, serde_json::to_string_pretty(&value).unwrap()).unwrap();
        drop(store);

        let migrated = IntegratorStore::open(dir.path()).unwrap();
        let state = migrated.load().unwrap();
        assert_eq!(state.schema_version, INTEGRATOR_STATE_SCHEMA_VERSION);
        let active = state.active.expect("active assignment survives migration");
        assert_eq!(active.state, IntegratorAssignmentState::Accepted);
        assert_eq!(active.attempts[0].state, IntegratorAttemptState::Accepted);
        // The rewritten file is schema 2 and carries no "active" state value.
        let disk: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(migrated.path()).unwrap()).unwrap();
        assert_eq!(
            disk["schema_version"].as_u64(),
            Some(INTEGRATOR_STATE_SCHEMA_VERSION as u64)
        );
        fn any_active_state(value: &serde_json::Value) -> bool {
            match value {
                serde_json::Value::Object(object) => object.iter().any(|(key, child)| {
                    (key == "state" && child.as_str() == Some("active")) || any_active_state(child)
                }),
                serde_json::Value::Array(items) => items.iter().any(any_active_state),
                _ => false,
            }
        }
        assert!(
            !any_active_state(&disk),
            "migrated state must not contain the removed wire value"
        );
    }

    #[test]
    fn store_fails_closed_on_unsupported_schema() {
        let dir = tempfile::tempdir().unwrap();
        let store = IntegratorStore::open(dir.path()).unwrap();
        std::fs::write(
            store.path(),
            r#"{"schema_version": 99, "active": null, "history": []}"#,
        )
        .unwrap();
        let err = store.load().unwrap_err();
        assert!(err
            .to_string()
            .contains("unsupported integrator dispatcher state schema"));
    }

    #[test]
    fn store_fails_closed_on_corrupt_state() {
        let dir = tempfile::tempdir().unwrap();
        let store = IntegratorStore::open(dir.path()).unwrap();
        std::fs::write(store.path(), "not json at all").unwrap();
        assert!(store.load().is_err());
    }

    #[allow(clippy::too_many_arguments)]
    fn work_proposal(
        agent: &str,
        path: &str,
        intent_id: char,
        causal_base: Option<String>,
        scope_path: Option<&str>,
        capabilities: &[&str],
    ) -> crate::work::WorkProposalRecord {
        let scope_path = scope_path.unwrap_or(path);
        crate::work::WorkProposalRecord {
            agent: agent.to_string(),
            sequence: 1,
            intent_message_id: std::iter::repeat_n(intent_id, 64).collect(),
            coordinator: Some("human".to_string()),
            causal_base,
            original_scope: feanorfs_common::WorkScope {
                paths: vec![scope_path.to_string()],
                concerns: vec![],
                dependencies: vec![],
            },
            scope: feanorfs_common::WorkScope {
                paths: vec![scope_path.to_string()],
                concerns: vec![],
                dependencies: vec![],
            },
            state: feanorfs_common::WorkTaskState::Accepted,
            decision: None,
            superseded_decisions: vec![],
            amendments: vec![],
            accepted_overlap: vec![],
            verification: None,
            inspected_snapshot: None,
            outcome: None,
            reason: None,
            source_message_id: std::iter::repeat_n(intent_id, 64).collect(),
            updated_at_ms: 1,
            capabilities: capabilities.iter().map(|c| c.to_string()).collect(),
            author_restore: None,
        }
    }

    fn write_work_state(
        base: &Path,
        task_id: &str,
        proposals: Vec<crate::work::WorkProposalRecord>,
        incomplete: bool,
    ) {
        let store = crate::work::WorkStore::open(base).unwrap();
        store
            .update(|state| {
                state.incomplete = incomplete;
                state.tasks = vec![crate::work::WorkTaskRecord {
                    task_id: task_id.to_string(),
                    proposals,
                    updated_at_ms: 1,
                }];
                Ok(())
            })
            .unwrap();
    }

    async fn designation_ctx() -> (
        tempfile::TempDir,
        tempfile::TempDir,
        crate::ApiClient,
        crate::ClientDb,
    ) {
        let base = tempfile::tempdir().unwrap();
        let hub_data = tempfile::tempdir().unwrap();
        let hub = crate::LocalHub::open(hub_data.path().to_path_buf(), None)
            .await
            .unwrap();
        let api = crate::ApiClient::local(Arc::clone(&hub), None);
        let state = crate::workspace_layout::ensure_workspace_state(base.path()).unwrap();
        let db = crate::ClientDb::new(&state).await.unwrap();
        // Seed the hub object store so its lock files exist before any
        // manifest write.
        api.upload_object(
            "workspace",
            &feanorfs_common::hash_bytes(b"seed"),
            b"seed".to_vec(),
        )
        .await
        .unwrap();
        (base, hub_data, api, db)
    }

    async fn publish_head(ctx: &crate::SyncCtx<'_>) -> String {
        let engine = crate::SnapshotEngine::new(ctx);
        let id = engine
            .write(crate::snapshot::SnapshotInput {
                files: &std::collections::HashMap::new(),
                conflicts: &[],
                parents: vec![],
                author: "test",
                message: None,
            })
            .await
            .unwrap();
        match ctx
            .api
            .swap_head(ctx.workspace_id(), None, &id)
            .await
            .unwrap()
        {
            crate::SwapHeadResult::Swapped => id,
            _ => panic!("head must swap"),
        }
    }

    #[tokio::test]
    async fn designation_prefers_the_causally_older_eligible_author() {
        let (base, _hub_data, api, db) = designation_ctx().await;
        let ctx = crate::SyncCtx::with_format_version(
            &api,
            &db,
            base.path(),
            "workspace",
            Some("shared-key"),
            feanorfs_common::LegacyPolicy::Reject,
            3,
        );
        let a = work_proposal("agent-a", "src/main.rs", 'a', None, None, &["rust"]);
        let a_id = a.intent_message_id.clone();
        let b = work_proposal(
            "agent-b",
            "src/main.rs",
            'b',
            Some(a_id.clone()),
            None,
            &["rust"],
        );
        write_work_state(base.path(), "parser-impl", vec![a.clone(), b], false);

        let designation = designate_conflict_owner(&ctx, "src/main.rs")
            .await
            .expect("designate");
        assert_eq!(designation.owner, "agent-a");
        assert_eq!(designation.method, OwnerDesignationMethod::CausalEligible);
        assert_eq!(designation.task_id.as_deref(), Some("parser-impl"));
        assert_eq!(designation.attempt, 0);
        assert_eq!(designation.intent_message_ids.len(), 2);
        assert!(designation.evidence.draw.is_none());
        assert_eq!(
            designation.evidence.selected_intent_message_id.as_deref(),
            Some(a_id.as_str())
        );
    }

    use std::sync::Arc;

    #[tokio::test]
    async fn designation_concurrent_bases_fall_back_to_ffint1_ranking() {
        let (base, _hub_data, api, db) = designation_ctx().await;
        let ctx = crate::SyncCtx::with_format_version(
            &api,
            &db,
            base.path(),
            "workspace",
            Some("shared-key"),
            feanorfs_common::LegacyPolicy::Reject,
            3,
        );
        publish_head(&ctx).await;
        let a = work_proposal("agent-a", "src/main.rs", 'a', None, None, &["rust"]);
        let b = work_proposal("agent-b", "src/main.rs", 'b', None, None, &["rust"]);
        write_work_state(base.path(), "parser-impl", vec![a, b], false);

        let designation = designate_conflict_owner(&ctx, "src/main.rs")
            .await
            .expect("designate");
        assert_eq!(
            designation.method,
            OwnerDesignationMethod::IntegratorFallback
        );
        assert_eq!(designation.task_id.as_deref(), Some("parser-impl"));
        assert!(designation.evidence.draw.is_some());
        let draw = designation.evidence.draw.as_ref().unwrap();
        assert_eq!(draw.ranked.len(), 2);
        assert_eq!(designation.owner, draw.ranked[0]);
        assert!(draw.ranked.contains(&"agent-a".to_string()));
        assert!(draw.ranked.contains(&"agent-b".to_string()));
        assert_eq!(designation.attempt, 0);
        assert!(designation.assignment_id.len() == 32);
        // The fallback evidence must carry the complete auditable facts for
        // the wire block without recomputation: nonce, roster fingerprint,
        // ranked list, eligible roster, method, attempt.
        let evidence = &designation.evidence;
        assert_eq!(evidence.method, OwnerDesignationMethod::IntegratorFallback);
        assert_eq!(evidence.attempt, 0);
        let nonce = evidence.nonce.as_ref().expect("fallback carries its nonce");
        assert_eq!(nonce, &draw.selection_nonce);
        assert!(feanorfs_common::is_valid_hash(nonce));
        let fingerprint = evidence
            .roster_fingerprint
            .as_ref()
            .expect("fallback carries its roster fingerprint");
        assert_eq!(fingerprint, &draw.roster_fingerprint);
        assert!(feanorfs_common::is_valid_hash(fingerprint));
        assert_eq!(evidence.ranked, draw.ranked);
        assert_eq!(evidence.ranked.len(), 2);
        assert_eq!(evidence.eligible, draw.eligible);
        let mut sorted = evidence.eligible.clone();
        sorted.sort();
        assert_eq!(evidence.eligible, sorted);
        assert_eq!(
            evidence.eligible,
            vec!["agent-a".to_string(), "agent-b".to_string()]
        );
        assert!(evidence.selected_intent_message_id.is_none());
        assert!(
            evidence
                .reasoning
                .contains("no strictly-older eligible author"),
            "fallback reasoning must state that no causal order applied: {}",
            evidence.reasoning
        );
    }

    #[tokio::test]
    async fn designation_refuses_when_no_scope_covers_the_path() {
        let (base, _hub_data, api, db) = designation_ctx().await;
        let ctx = crate::SyncCtx::with_format_version(
            &api,
            &db,
            base.path(),
            "workspace",
            Some("shared-key"),
            feanorfs_common::LegacyPolicy::Reject,
            3,
        );
        publish_head(&ctx).await;
        // Accepted proposals exist, but none covers the conflict path: the
        // eligible roster is empty, so the fallback must refuse instead of
        // drawing over authors who never claimed the path.
        let a = work_proposal(
            "agent-a",
            "src/other.rs",
            'a',
            None,
            Some("src/other.rs"),
            &["rust"],
        );
        write_work_state(base.path(), "parser-impl", vec![a], false);

        let refusal = designate_conflict_owner(&ctx, "src/main.rs")
            .await
            .expect_err("no capable roster must refuse");
        assert_eq!(refusal.kind, DesignationRefusalKind::NoCapableRoster);
    }

    #[tokio::test]
    async fn designation_refuses_without_any_accepted_roster() {
        let (base, _hub_data, api, db) = designation_ctx().await;
        let ctx = crate::SyncCtx::with_format_version(
            &api,
            &db,
            base.path(),
            "workspace",
            Some("shared-key"),
            feanorfs_common::LegacyPolicy::Reject,
            3,
        );
        publish_head(&ctx).await;
        write_work_state(base.path(), "parser-impl", vec![], false);
        let refusal = designate_conflict_owner(&ctx, "src/main.rs")
            .await
            .expect_err("no roster must refuse");
        assert_eq!(refusal.kind, DesignationRefusalKind::NoRoster);
    }

    #[tokio::test]
    async fn designation_refuses_when_projection_is_incomplete() {
        let (base, _hub_data, api, db) = designation_ctx().await;
        let ctx = crate::SyncCtx::with_format_version(
            &api,
            &db,
            base.path(),
            "workspace",
            Some("shared-key"),
            feanorfs_common::LegacyPolicy::Reject,
            3,
        );
        publish_head(&ctx).await;
        let a = work_proposal("agent-a", "src/main.rs", 'a', None, None, &["rust"]);
        write_work_state(base.path(), "parser-impl", vec![a], true);
        let refusal = designate_conflict_owner(&ctx, "src/main.rs")
            .await
            .expect_err("incomplete projection must refuse");
        assert_eq!(refusal.kind, DesignationRefusalKind::ProjectionIncomplete);
    }

    #[tokio::test]
    async fn designation_single_eligible_author_is_selected_directly() {
        let (base, _hub_data, api, db) = designation_ctx().await;
        let ctx = crate::SyncCtx::with_format_version(
            &api,
            &db,
            base.path(),
            "workspace",
            Some("shared-key"),
            feanorfs_common::LegacyPolicy::Reject,
            3,
        );
        publish_head(&ctx).await;
        let a = work_proposal("agent-a", "src/main.rs", 'a', None, None, &["rust"]);
        write_work_state(base.path(), "parser-impl", vec![a], false);
        let designation = designate_conflict_owner(&ctx, "src/main.rs")
            .await
            .expect("designate");
        assert_eq!(designation.owner, "agent-a");
        assert_eq!(designation.method, OwnerDesignationMethod::CausalEligible);
    }

    #[tokio::test]
    async fn designation_transitive_chain_selects_the_oldest_author_without_draw() {
        let (base, _hub_data, api, db) = designation_ctx().await;
        let ctx = crate::SyncCtx::with_format_version(
            &api,
            &db,
            base.path(),
            "workspace",
            Some("shared-key"),
            feanorfs_common::LegacyPolicy::Reject,
            3,
        );
        publish_head(&ctx).await;
        // a <- b <- c: c's intent derives from b's intent, b's from a's. The
        // transitive closure must select a without an ffint1 draw.
        let a = work_proposal("agent-a", "src/main.rs", 'a', None, None, &["rust"]);
        let a_id = a.intent_message_id.clone();
        let b = work_proposal(
            "agent-b",
            "src/main.rs",
            'b',
            Some(a_id.clone()),
            None,
            &["rust"],
        );
        let b_id = b.intent_message_id.clone();
        let c = work_proposal("agent-c", "src/main.rs", 'c', Some(b_id), None, &["rust"]);
        write_work_state(base.path(), "parser-impl", vec![a.clone(), b, c], false);

        let designation = designate_conflict_owner(&ctx, "src/main.rs")
            .await
            .expect("designate");
        assert_eq!(designation.owner, "agent-a");
        assert_eq!(designation.method, OwnerDesignationMethod::CausalEligible);
        assert_eq!(designation.task_id.as_deref(), Some("parser-impl"));
        assert!(designation.evidence.draw.is_none());
        assert_eq!(
            designation.evidence.selected_intent_message_id.as_deref(),
            Some(a_id.as_str())
        );
        assert_eq!(
            designation.evidence.eligible,
            vec![
                "agent-a".to_string(),
                "agent-b".to_string(),
                "agent-c".to_string(),
            ]
        );
        assert!(designation.evidence.ranked.is_empty());
        assert!(designation.evidence.nonce.is_none());
        assert!(designation.evidence.roster_fingerprint.is_none());
        assert_eq!(
            designation.evidence.method,
            OwnerDesignationMethod::CausalEligible
        );
        assert_eq!(designation.evidence.attempt, 0);
        assert_eq!(designation.intent_message_ids.len(), 3);
    }

    #[tokio::test]
    async fn designation_excludes_yielded_eligible_agent() {
        let (base, _hub_data, api, db) = designation_ctx().await;
        let ctx = crate::SyncCtx::with_format_version(
            &api,
            &db,
            base.path(),
            "workspace",
            Some("shared-key"),
            feanorfs_common::LegacyPolicy::Reject,
            3,
        );
        publish_head(&ctx).await;
        // agent-a accepted and covering the path, but explicitly yielded in
        // the same task; agent-b accepted and covering the path.
        let a = work_proposal("agent-a", "src/main.rs", 'a', None, None, &["rust"]);
        let mut yielded = work_proposal("agent-a", "src/main.rs", 'y', None, None, &["rust"]);
        yielded.state = feanorfs_common::WorkTaskState::Yielded;
        let b = work_proposal("agent-b", "src/main.rs", 'b', None, None, &["rust"]);
        write_work_state(base.path(), "parser-impl", vec![a, yielded, b], false);

        let designation = designate_conflict_owner(&ctx, "src/main.rs")
            .await
            .expect("designate");
        assert_eq!(designation.owner, "agent-b");
        assert_eq!(designation.method, OwnerDesignationMethod::CausalEligible);
        assert_eq!(designation.evidence.eligible, vec!["agent-b".to_string()]);
        assert!(
            !designation
                .evidence
                .eligible
                .contains(&"agent-a".to_string()),
            "a yielded author must not be eligible"
        );
    }

    #[tokio::test]
    async fn designation_excludes_blocked_eligible_agent() {
        let (base, _hub_data, api, db) = designation_ctx().await;
        let ctx = crate::SyncCtx::with_format_version(
            &api,
            &db,
            base.path(),
            "workspace",
            Some("shared-key"),
            feanorfs_common::LegacyPolicy::Reject,
            3,
        );
        publish_head(&ctx).await;
        // agent-a accepted and covering the path, but with a terminal blocker
        // in the same task; agent-b accepted and covering the path.
        let a = work_proposal("agent-a", "src/main.rs", 'a', None, None, &["rust"]);
        let mut blocked = work_proposal("agent-a", "src/main.rs", 'k', None, None, &["rust"]);
        blocked.state = feanorfs_common::WorkTaskState::Blocked;
        let b = work_proposal("agent-b", "src/main.rs", 'b', None, None, &["rust"]);
        write_work_state(base.path(), "parser-impl", vec![a, blocked, b], false);

        let designation = designate_conflict_owner(&ctx, "src/main.rs")
            .await
            .expect("designate");
        assert_eq!(designation.owner, "agent-b");
        assert_eq!(designation.evidence.eligible, vec!["agent-b".to_string()]);
    }

    #[tokio::test]
    async fn designation_excludes_capability_less_record() {
        let (base, _hub_data, api, db) = designation_ctx().await;
        let ctx = crate::SyncCtx::with_format_version(
            &api,
            &db,
            base.path(),
            "workspace",
            Some("shared-key"),
            feanorfs_common::LegacyPolicy::Reject,
            3,
        );
        publish_head(&ctx).await;
        // agent-a covers the path but its record carries no capabilities;
        // agent-b covers the path with a valid capability set.
        let a = work_proposal("agent-a", "src/main.rs", 'a', None, None, &[]);
        let b = work_proposal("agent-b", "src/main.rs", 'b', None, None, &["rust"]);
        write_work_state(base.path(), "parser-impl", vec![a, b], false);

        let designation = designate_conflict_owner(&ctx, "src/main.rs")
            .await
            .expect("designate");
        assert_eq!(designation.owner, "agent-b");
        assert_eq!(designation.evidence.eligible, vec!["agent-b".to_string()]);
    }

    #[tokio::test]
    async fn designation_refuses_when_every_covering_record_is_capability_less() {
        let (base, _hub_data, api, db) = designation_ctx().await;
        let ctx = crate::SyncCtx::with_format_version(
            &api,
            &db,
            base.path(),
            "workspace",
            Some("shared-key"),
            feanorfs_common::LegacyPolicy::Reject,
            3,
        );
        publish_head(&ctx).await;
        let a = work_proposal("agent-a", "src/main.rs", 'a', None, None, &[]);
        let b = work_proposal("agent-b", "src/main.rs", 'b', None, None, &[]);
        write_work_state(base.path(), "parser-impl", vec![a, b], false);

        let refusal = designate_conflict_owner(&ctx, "src/main.rs")
            .await
            .expect_err("no capable roster must refuse");
        assert_eq!(refusal.kind, DesignationRefusalKind::NoCapableRoster);
    }

    /// Seeds one fully valid resolution assignment for `path` with the given
    /// lifecycle state so the active-assignment refusal can be exercised
    /// without a full job preparation. The resolution store validates every
    /// job record on load, so the seeded job is complete and canonical.
    fn seed_resolution_job(
        base: &Path,
        path: &str,
        assignment_state: crate::resolution::ResolutionAssignmentState,
    ) {
        let store = crate::resolution::ResolutionStore::open(base).unwrap();
        store
            .update(|state| {
                let conflict = feanorfs_common::ConflictIdentity {
                    schema_version: feanorfs_common::RESOLUTION_SCHEMA_VERSION,
                    workspace_id: "workspace".to_string(),
                    current_snapshot: "a".repeat(64),
                    about_snapshot: "a".repeat(64),
                    tree_root: "a".repeat(64),
                    path: path.to_string(),
                    base: feanorfs_common::ConflictLegDescriptor {
                        present: true,
                        deleted: false,
                        hash: "b".repeat(64),
                        size: 4,
                        mode: 0,
                    },
                    ours: feanorfs_common::ConflictLegDescriptor {
                        present: true,
                        deleted: false,
                        hash: "c".repeat(64),
                        size: 4,
                        mode: 0,
                    },
                    theirs: feanorfs_common::ConflictLegDescriptor {
                        present: true,
                        deleted: false,
                        hash: "d".repeat(64),
                        size: 4,
                        mode: 0,
                    },
                    kind: feanorfs_common::ConflictKind::EditEdit,
                    task_id: Some("parser-impl".to_string()),
                    intent_message_ids: vec!["a".repeat(64)],
                    assignment_id: Some("11111111111111111111111111111111".to_string()),
                    attempt: Some(0),
                    designated_owner: Some("agent-b".to_string()),
                    verification_policy: Some(
                        feanorfs_common::RESOLUTION_VERIFICATION_POLICY_ID.to_string(),
                    ),
                };
                let job_id = "22222222222222222222222222222222".to_string();
                state.jobs.push(crate::resolution::PersistedResolutionJob {
                    schema_version: 1,
                    job: feanorfs_common::ResolutionJob {
                        schema_version: feanorfs_common::RESOLUTION_SCHEMA_VERSION,
                        job_id: job_id.clone(),
                        task_id: "parser-impl".to_string(),
                        assignment_id: "11111111111111111111111111111111".to_string(),
                        attempt: 0,
                        workspace_id: "workspace".to_string(),
                        owner: "agent-b".to_string(),
                        conflict_fingerprint: feanorfs_common::compute_conflict_identity_fingerprint(
                            &conflict,
                        ),
                        current_snapshot: "a".repeat(64),
                        about_snapshot: "a".repeat(64),
                        tree_root: "a".repeat(64),
                        accepted_intents: vec!["a".repeat(64)],
                        causal_refs: vec!["a".repeat(64)],
                        artifacts: vec![feanorfs_common::ArtifactDescriptor {
                            role: feanorfs_common::ArtifactRoleName::Original,
                            path: format!("orchestrator/resolution/jobs/{job_id}/base.bin"),
                        }],
                        candidate_destination: feanorfs_common::CandidateDestination {
                            path: format!(
                                "orchestrator/resolution/jobs/{job_id}/candidate-0.bin"
                            ),
                            create_new: true,
                        },
                        allowed_output_paths: vec![path.to_string()],
                        verification: feanorfs_common::VerificationPolicyRef {
                            policy_id: feanorfs_common::RESOLUTION_VERIFICATION_POLICY_ID
                                .to_string(),
                            command_config_ref: feanorfs_common::RESOLUTION_VERIFICATION_CONFIG_REF
                                .to_string(),
                            timeout_ms: feanorfs_common::RESOLUTION_DEFAULT_VERIFICATION_TIMEOUT_MS,
                            freshness_required: true,
                        },
                        prevention: feanorfs_common::PreventionReason::Exhausted {
                            detail: "seeded for designation test".to_string(),
                        },
                        last_resort_reason: "seeded for designation test".to_string(),
                        designation: feanorfs_common::resolution_contract::OwnerDesignationEvidence {
                            method: feanorfs_common::resolution_contract::OwnerDesignationMethod::IntegratorFallback,
                            nonce: Some("f".repeat(64)),
                            roster_fingerprint: Some("e".repeat(64)),
                            eligible: vec!["agent-b".to_string()],
                            ranked: vec!["agent-b".to_string()],
                            reasoning: "seeded".to_string(),
                            attempt: 0,
                        },
                        conflict,
                    },
                    assignment_state,
                    created_at_ms: 1,
                    verified_at_ms: None,
                    result: None,
                    question_generation: 0,
                    human_answer: None,
                    answer_message_id: None,
                });
                Ok(())
            })
            .unwrap();
    }

    #[tokio::test]
    async fn designation_refuses_when_active_assignment_exists_for_the_conflict() {
        let (base, _hub_data, api, db) = designation_ctx().await;
        let ctx = crate::SyncCtx::with_format_version(
            &api,
            &db,
            base.path(),
            "workspace",
            Some("shared-key"),
            feanorfs_common::LegacyPolicy::Reject,
            3,
        );
        publish_head(&ctx).await;
        let a = work_proposal("agent-a", "src/main.rs", 'a', None, None, &["rust"]);
        write_work_state(base.path(), "parser-impl", vec![a], false);
        seed_resolution_job(
            base.path(),
            "src/main.rs",
            crate::resolution::ResolutionAssignmentState::Active,
        );

        let refusal = designate_conflict_owner(&ctx, "src/main.rs")
            .await
            .expect_err("an active assignment for the conflict must refuse");
        assert_eq!(refusal.kind, DesignationRefusalKind::ActiveAssignmentExists);
        assert!(refusal.detail.contains("src/main.rs"));
    }

    #[tokio::test]
    async fn designation_ignores_terminal_assignments_for_the_conflict() {
        let (base, _hub_data, api, db) = designation_ctx().await;
        let ctx = crate::SyncCtx::with_format_version(
            &api,
            &db,
            base.path(),
            "workspace",
            Some("shared-key"),
            feanorfs_common::LegacyPolicy::Reject,
            3,
        );
        publish_head(&ctx).await;
        let a = work_proposal("agent-a", "src/main.rs", 'a', None, None, &["rust"]);
        write_work_state(base.path(), "parser-impl", vec![a], false);
        seed_resolution_job(
            base.path(),
            "src/main.rs",
            crate::resolution::ResolutionAssignmentState::Revoked,
        );

        let designation = designate_conflict_owner(&ctx, "src/main.rs")
            .await
            .expect("a terminal assignment must not block designation");
        assert_eq!(designation.owner, "agent-a");
    }

    #[test]
    fn assignment_profiles_are_ignored_by_the_dispatcher() {
        let mut a = assignment(IntegratorAssignmentState::Offered);
        let profile = IntegratorProfile::Assignment {
            assignment_id: a.assignment_id.clone(),
            attempt: 0,
            selected: "agent-b".to_string(),
            about_snapshot: a.about_snapshot.clone(),
            roster_fingerprint: "b".repeat(64),
            neutral_integrator: true,
            task: "Integrate parser implementation and tests".to_string(),
        };
        assert!(!apply_profile(&mut a, &profile, &message(&profile, None), "human", 2).unwrap());
        assert_eq!(a.state, IntegratorAssignmentState::Offered);
    }
}
