use integration::{CHANGE_TIMEOUT, Harness};
use reqwest::StatusCode;

#[test]
fn accounts_from_the_stream_become_searchable_quickly() {
    let harness = Harness::connect();
    harness.create_account(
        "did:plc:freshaaaaaaaaaaaaaaaaaaa",
        "freshness.test",
        "Fresh Account",
    );

    let elapsed = harness.wait_for_top_result("freshn", "freshness.test");

    assert!(elapsed < CHANGE_TIMEOUT);
    let actor = harness.search("freshness.test").remove(0);
    assert_eq!(actor.did, "did:plc:freshaaaaaaaaaaaaaaaaaaa");
    assert_eq!(actor.display_name.as_deref(), Some("Fresh Account"));
    assert_eq!(
        actor.avatar.as_deref(),
        Some(
            "https://cdn.bsky.app/img/avatar/plain/did:plc:freshaaaaaaaaaaaaaaaaaaa/bafkreibl3adms7yoacxruh6dgkh2oy5je2lshsg3r6we7e5pohnrq3losa"
        ),
    );
}

#[test]
fn accounts_from_the_stream_become_searchable_quickly_on_replica() {
    let harness = Harness::connect();
    let replica_harness = Harness::connect_replica();
    harness.create_account(
        "did:plc:replicaaaaaaaaaaaaaaaaaa",
        "replication.test",
        "Fresh Account",
    );

    let elapsed = replica_harness.wait_for_top_result("replic", "replication.test");

    assert!(elapsed < CHANGE_TIMEOUT);
    let actor = replica_harness.search("replication.test").remove(0);
    assert_eq!(actor.did, "did:plc:replicaaaaaaaaaaaaaaaaaa");
    assert_eq!(actor.display_name.as_deref(), Some("Fresh Account"));
    assert_eq!(
        actor.avatar.as_deref(),
        Some(
            "https://cdn.bsky.app/img/avatar/plain/did:plc:replicaaaaaaaaaaaaaaaaaa/bafkreibl3adms7yoacxruh6dgkh2oy5je2lshsg3r6we7e5pohnrq3losa"
        ),
    );
}

#[test]
fn fixture_accounts_are_searchable() {
    let harness = Harness::connect();
    let fixture = include_str!("../../fixtures/accounts.jsonl");
    let first: serde_json::Value = serde_json::from_str(fixture.lines().next().unwrap()).unwrap();
    let handle = first["handle"].as_str().unwrap();

    harness.wait_for_top_result(handle, handle);
}

#[test]
fn display_names_are_searchable() {
    let harness = Harness::connect();
    harness.create_account(
        "did:plc:namedaaaaaaaaaaaaaaaaaaa",
        "xq9.test",
        "Wilhelmina Quark",
    );

    harness.wait_for_top_result("wilhelmina qua", "xq9.test");
}

#[test]
fn a_handle_change_replaces_the_old_handle() {
    let harness = Harness::connect();
    harness.create_account(
        "did:plc:renamedaaaaaaaaaaaaaaaaa",
        "oldname.test",
        "Renamed",
    );
    harness.wait_for_top_result("oldname", "oldname.test");

    harness.change_handle("did:plc:renamedaaaaaaaaaaaaaaaaa", "newname.test");

    harness.wait_for_top_result("newname", "newname.test");
    harness.wait_until_gone("oldname");
}

#[test]
fn deactivated_accounts_disappear_and_can_return() {
    let harness = Harness::connect();
    harness.create_account("did:plc:pausedaaaaaaaaaaaaaaaaaa", "paused.test", "Paused");
    harness.wait_for_top_result("paused", "paused.test");

    harness.deactivate("did:plc:pausedaaaaaaaaaaaaaaaaaa");
    harness.wait_until_gone("paused");

    harness.reactivate("did:plc:pausedaaaaaaaaaaaaaaaaaa");
    harness.wait_for_top_result("paused", "paused.test");
}

#[test]
fn deleted_accounts_disappear() {
    let harness = Harness::connect();
    harness.create_account("did:plc:deletedaaaaaaaaaaaaaaaaa", "goner.test", "Goner");
    harness.wait_for_top_result("goner", "goner.test");

    harness.delete("did:plc:deletedaaaaaaaaaaaaaaaaa");

    harness.wait_until_gone("goner");
}

#[test]
fn a_label_from_the_labeler_shows_until_it_is_withdrawn() {
    let harness = Harness::connect();
    harness.create_account(
        "did:plc:labelledaaaaaaaaaaaaaaaa",
        "labelled.test",
        "Labelled",
    );
    harness.wait_for_top_result("labelled", "labelled.test");

    harness.label("did:plc:labelledaaaaaaaaaaaaaaaa", "spam");
    harness.wait_for_labels("labelled", &["spam"]);
    let actor = harness.search("labelled").remove(0);
    assert_eq!(actor.labels[0].src, "did:plc:labeleraaaaaaaaaaaaaaaaa");

    harness.withdraw_label("did:plc:labelledaaaaaaaaaaaaaaaa", "spam");
    harness.wait_for_labels("labelled", &[]);
}

#[test]
fn a_label_issued_before_its_account_exists_shows_once_the_account_appears() {
    let harness = Harness::connect();

    harness.label("did:plc:labelledearlyaaaaaaaaaaa", "spam");
    harness.create_account(
        "did:plc:labelledearlyaaaaaaaaaaa",
        "labelledearly.test",
        "Early",
    );

    harness.wait_for_labels("labelledearly", &["spam"]);
}

#[test]
fn more_followers_rank_higher() {
    let harness = Harness::connect();
    harness.create_account("did:plc:rankoneaaaaaaaaaaaaaaaaa", "rankfirst.test", "Rank");
    harness.create_account(
        "did:plc:ranktwoaaaaaaaaaaaaaaaaa",
        "ranksecond.test",
        "Rank",
    );
    harness.set_followers("did:plc:rankoneaaaaaaaaaaaaaaaaa", 100);
    harness.set_followers("did:plc:ranktwoaaaaaaaaaaaaaaaaa", 1);
    harness.wait_for_top_result("rank", "rankfirst.test");

    harness.set_followers("did:plc:ranktwoaaaaaaaaaaaaaaaaa", 100_000);

    harness.wait_for_top_result("rank", "ranksecond.test");
}

#[test]
fn an_exact_handle_beats_a_more_popular_prefix_match() {
    let harness = Harness::connect();
    harness.create_account("did:plc:exactaaaaaaaaaaaaaaaaaaa", "exact.test", "Exact");
    harness.create_account(
        "did:plc:loudaaaaaaaaaaaaaaaaaaaa",
        "exact.test.loud",
        "Loud",
    );
    harness.set_followers("did:plc:loudaaaaaaaaaaaaaaaaaaaa", 100_000);
    harness.wait_for_top_result("exact.test.l", "exact.test.loud");

    harness.wait_for_top_result("exact.test", "exact.test");
}

#[test]
fn state_survives_a_restart_and_the_stream_resumes_from_the_cursor() {
    let harness = Harness::connect();
    harness.create_account(
        "did:plc:durableaaaaaaaaaaaaaaaaa",
        "durable.test",
        "Durable",
    );
    harness.wait_for_top_result("durable", "durable.test");

    harness.restart_service();

    harness.wait_for_top_result("durable", "durable.test");
    let cursors = harness.jetstream_cursors();
    assert!(cursors.last().unwrap().is_some(), "{cursors:?}");
}

#[test]
fn a_failed_lookup_keeps_a_known_handle() {
    let harness = Harness::connect();
    harness.create_account(
        "did:plc:steadyaaaaaaaaaaaaaaaaaa",
        "steadfast.test",
        "Steady",
    );
    harness.wait_for_top_result("steadfast", "steadfast.test");

    harness.fail_lookup("did:plc:steadyaaaaaaaaaaaaaaaaaa");
    harness.create_account("did:plc:lateraaaaaaaaaaaaaaaaaaa", "laterone.test", "Later");
    harness.wait_for_top_result("laterone", "laterone.test");

    harness.wait_for_top_result("steadfast", "steadfast.test");
}

#[test]
fn invalid_limits_get_xrpc_errors() {
    let harness = Harness::connect();
    for limit in ["0", "101", "abc"] {
        let (status, body) = harness.search_with_limit(limit);
        assert_eq!(status, StatusCode::BAD_REQUEST, "limit={limit}");
        assert_eq!(body["error"], "InvalidRequest", "limit={limit}");
    }
}

#[test]
fn resolve_handle() {
    let harness = Harness::connect();
    let fixture = include_str!("../../fixtures/accounts.jsonl");
    let first: serde_json::Value = serde_json::from_str(fixture.lines().next().unwrap()).unwrap();
    let handle = first["handle"].as_str().unwrap();

    harness.wait_for_resolve_handle(handle);
}

#[test]
fn resolve_mini_doc() {
    let harness = Harness::connect();
    let fixture = include_str!("../../fixtures/accounts.jsonl");
    let first: serde_json::Value = serde_json::from_str(fixture.lines().next().unwrap()).unwrap();
    let did = first["did"].as_str().unwrap();

    harness.wait_for_resolve_mini_doc(did);
}

#[test]
fn metrics_are_exposed() {
    let harness = Harness::connect();
    harness.create_account(
        "did:plc:countedaaaaaaaaaaaaaaaaa",
        "counted.test",
        "Counted",
    );
    harness.wait_for_top_result("counted", "counted.test");
    harness.search("counted");

    let metrics = harness.metrics();

    for name in [
        "tern_events_total",
        "tern_jetstream_lag_seconds",
        "tern_source_fetch_seconds_bucket",
        "tern_commit_seconds_bucket",
        "tern_indexed_accounts",
        "tern_search_seconds_bucket",
    ] {
        assert!(metrics.contains(name), "missing {name}");
    }
}

#[test]
fn backfill_finds_accounts_that_sent_no_events() {
    let harness = Harness::connect();

    harness.wait_for_top_result("quiet archiv", "quietarchivist.test");
    harness.wait_for_top_result("dormantlurker", "dormantlurker.test");
    let actor = harness.search("quietarchivist.test").remove(0);
    assert_eq!(actor.display_name.as_deref(), Some("Quiet Archivist"));
    assert!(
        actor
            .avatar
            .unwrap()
            .ends_with("/bafkreibl3adms7yoacxruh6dgkh2oy5je2lshsg3r6we7e5pohnrq3losa")
    );
}

#[test]
fn backfill_finishes() {
    let harness = Harness::connect();
    harness.wait_for_metric("tern_backfill_finished", 1.0);

    assert!(harness.metrics().contains("tern_backfill_listed"));
}

#[test]
fn metrics_are_not_on_the_public_port() {
    let harness = Harness::connect();
    assert_eq!(harness.public_metrics_status(), StatusCode::NOT_FOUND);
}

#[test]
fn stats_count_indexed_accounts() {
    let harness = Harness::connect();
    harness.create_account(
        "did:plc:statscountedaaaaaaaaaaaa",
        "statscounted.test",
        "Counted",
    );
    harness.wait_for_top_result("statscounted.test", "statscounted.test");

    let accounts = harness.stats()["index"]["accounts"].as_u64().unwrap();
    assert!(accounts > 0);
}

#[test]
fn any_web_origin_can_call_the_api() {
    let harness = Harness::connect();
    assert_eq!(harness.allowed_origin().as_deref(), Some("*"));
}

#[test]
fn browsers_may_send_atproto_headers() {
    let harness = Harness::connect();
    let allowed = harness.preflight_allowed_headers("atproto-accept-labelers");
    assert_eq!(allowed.as_deref(), Some("atproto-accept-labelers"));
}
