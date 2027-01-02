#![cfg(feature = "coordination")]

use feanorfs_common::coordination_contract::{Availability, WorkerReply};

fn active_request_id() -> String {
    "0123456789abcdef".repeat(4)
}

fn reply(state: Availability, pending: usize, active_request: Option<String>) -> WorkerReply {
    WorkerReply {
        tasks: Default::default(),
        profiles: Default::default(),
        capabilities: vec!["alpha".to_owned(), "beta".to_owned()],
        state,
        pending,
        active_request,
    }
}

#[test]
fn canonical_replies_round_trip() {
    for original in [
        reply(Availability::Idle, 0, None),
        reply(Availability::Busy, 1, Some(active_request_id())),
        reply(Availability::Busy, 1, None),
        reply(Availability::Waiting, 1, None),
        reply(Availability::NeedsAttention, 0, None),
        reply(Availability::Expired, 1, Some(active_request_id())),
    ] {
        let encoded = original.encode().unwrap();
        assert_eq!(WorkerReply::parse(&encoded), Some(original));
    }
}

#[test]
fn parse_rejects_leading_and_trailing_whitespace() {
    let replies = [
        reply(Availability::Idle, 0, None),
        reply(Availability::Busy, 1, Some(active_request_id())),
    ];

    for original in replies {
        let encoded = original.encode().expect("valid reply should encode");
        for whitespace in [" ", "\t", "\n", "\r\n"] {
            let prefixed = format!("{whitespace}{encoded}");
            assert!(
                WorkerReply::parse(&prefixed).is_none(),
                "parse accepted leading whitespace {whitespace:?}"
            );

            let suffixed = format!("{encoded}{whitespace}");
            assert!(
                WorkerReply::parse(&suffixed).is_none(),
                "parse accepted trailing whitespace {whitespace:?}"
            );
        }
    }
}

#[test]
fn encode_rejects_invalid_capabilities() {
    let cases: [(&str, Vec<String>); 3] = [
        ("empty", Vec::new()),
        ("uppercase", vec!["Alpha".to_owned()]),
        ("unsorted", vec!["beta".to_owned(), "alpha".to_owned()]),
    ];

    for (name, capabilities) in cases {
        let mut candidate = reply(Availability::Idle, 0, None);
        candidate.capabilities = capabilities;
        assert!(
            candidate.encode().is_err(),
            "encode accepted {name} capabilities"
        );
    }
}

#[test]
fn parse_rejects_invalid_capabilities() {
    let original = reply(Availability::Idle, 0, None);
    let encoded = original.encode().expect("valid reply should encode");

    let uppercase = encoded.replace("alpha", "Alpha");
    assert_ne!(uppercase, encoded);
    assert!(
        WorkerReply::parse(&uppercase).is_none(),
        "parse accepted uppercase capability"
    );

    let unsorted = encoded.replace("alpha", "gamma");
    assert_ne!(unsorted, encoded);
    assert!(
        WorkerReply::parse(&unsorted).is_none(),
        "parse accepted unsorted capabilities"
    );
}

#[test]
fn capability_validation_enforces_limit_and_uniqueness() {
    let capabilities = (0..65u8)
        .map(|index| {
            let first = char::from(b'a' + index / 26);
            let second = char::from(b'a' + index % 26);
            format!("{first}{second}")
        })
        .collect::<Vec<_>>();

    let mut at_limit = reply(Availability::Idle, 0, None);
    at_limit.capabilities = capabilities[..64].to_vec();
    assert!(at_limit.encode().is_ok());

    let mut over_limit = reply(Availability::Idle, 0, None);
    over_limit.capabilities = capabilities;
    assert!(over_limit.encode().is_err());

    let mut duplicate = reply(Availability::Idle, 0, None);
    duplicate.capabilities = vec!["alpha".to_owned(), "alpha".to_owned()];
    assert!(duplicate.encode().is_err());

    let original = reply(Availability::Idle, 0, None);
    let encoded = original.encode().expect("valid reply should encode");
    let duplicated = encoded.replace("beta", "alpha");
    assert_ne!(duplicated, encoded);
    assert!(
        WorkerReply::parse(&duplicated).is_none(),
        "parse accepted duplicate capabilities"
    );
}

#[test]
fn encode_rejects_invalid_state_combinations() {
    let active = active_request_id();
    let cases = [
        ("busy with zero pending", reply(Availability::Busy, 0, None)),
        (
            "waiting with zero pending",
            reply(Availability::Waiting, 0, None),
        ),
        ("idle with pending", reply(Availability::Idle, 1, None)),
        (
            "needs attention active request with zero pending",
            reply(Availability::NeedsAttention, 0, Some(active.clone())),
        ),
        (
            "waiting with active request",
            reply(Availability::Waiting, 1, Some(active)),
        ),
    ];

    for (name, candidate) in cases {
        assert!(candidate.encode().is_err(), "encode accepted {name}");
    }
}

#[test]
fn busy_rejects_malformed_request_ids() {
    for id in [
        "a".repeat(63),
        "a".repeat(65),
        "A".repeat(64),
        "g".repeat(64),
    ] {
        assert!(reply(Availability::Busy, 1, Some(id)).encode().is_err());
    }
    assert!(reply(Availability::Busy, 1, Some("a".repeat(64)))
        .encode()
        .is_ok());
}
