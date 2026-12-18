use chaski_agents::semantic_effect::{Decision, Intent, ReusePolicy, compare};

#[test]
fn confirmations_do_not_discard_independent_evidence() {
    let original = Intent {
        scope: "blue",
        entity: "hotel-12",
        occurrence: "closure-6",
        revision: 7,
        effect: "close:permanent",
        event_ms: 100,
        evidence: ("supplier", "A"),
    };
    let mut report = original.clone();
    let rule = ReusePolicy {
        effect: "close:permanent",
        window_ms: 10,
    };
    assert_eq!(compare(&original, &report, None), Decision::Independent);
    assert_eq!(compare(&original, &report, Some(&rule)), Decision::Replay);
    report.effect = "close:temporary";
    assert_eq!(compare(&original, &report, Some(&rule)), Decision::Review);
    report.evidence = ("registry", "B");
    assert_eq!(compare(&original, &report, Some(&rule)), Decision::Review);
    report.effect = original.effect;
    report.event_ms = 110;
    assert_eq!(
        compare(&original, &report, Some(&rule)),
        Decision::Corroborated
    );
    assert_ne!(original.evidence, report.evidence);
    report.event_ms = 111;
    assert_eq!(
        compare(&original, &report, Some(&rule)),
        Decision::Independent
    );
    report.event_ms = 99;
    assert_eq!(compare(&original, &report, Some(&rule)), Decision::Review);
    report.event_ms = 105;
    report.scope = "green";
    assert_eq!(
        compare(&original, &report, Some(&rule)),
        Decision::Independent
    );
    report.scope = original.scope;
    report.revision = 8;
    report.effect = "reopen";
    assert_eq!(
        compare(&original, &report, Some(&rule)),
        Decision::Independent
    );
    report.revision = 9;
    report.effect = original.effect;
    assert_eq!(
        compare(&original, &report, Some(&rule)),
        Decision::Independent
    );
    report.occurrence = "";
    assert_eq!(compare(&original, &report, Some(&rule)), Decision::Review);
}
