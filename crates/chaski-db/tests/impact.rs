//! Compare the incremental result against recomputing the entire ordered answer.
#![allow(clippy::unwrap_used)]
use chaski_db::impact::{Change, Impact, ImpactRequest, QueryImpactRequest, RankedRow};
use serde_json::{Value, json};

fn row(id: &str, rank: u64) -> RankedRow {
    RankedRow {
        id: id.into(),
        rank,
        projection: json!({"name":id}),
    }
}
fn full(mut rows: Vec<RankedRow>, k: usize) -> Vec<RankedRow> {
    rows.sort_by(|a, b| a.rank.cmp(&b.rank).then(a.id.cmp(&b.id)));
    rows.truncate(k);
    rows
}
#[test]
fn impact_matches_recomputation() {
    let hotels = vec![
        row("A", 1000),
        row("B", 2000),
        row("C", 3000),
        row("D", 4000),
    ];
    for k in 1..=5 {
        let rows = full(hotels.clone(), k);
        for id in ["0", "A", "B", "C", "D", "E"] {
            for rank in [
                None,
                Some(500),
                Some(1000),
                Some(1500),
                Some(3000),
                Some(20000),
            ] {
                let mut next = hotels.clone();
                next.retain(|r| r.id != id);
                let change = if let Some(d) = rank {
                    let r = row(id, d);
                    next.push(r.clone());
                    Change::Eligible { row: r }
                } else {
                    Change::Excluded { id: id.into() }
                };
                let req = ImpactRequest {
                    k,
                    rows: rows.clone(),
                    revision: 7,
                    previous_revision: 7,
                    change,
                };
                assert_eq!(
                    req.evaluate() == Impact::Keep,
                    full(next, k) == rows,
                    "{req:?}"
                );
            }
        }
    }
}

#[test]
fn revalidate_on_gaps_and_ambiguous_events() {
    let mut req = ImpactRequest {
        k: 3,
        rows: vec![row("A", 1000)],
        revision: 7,
        previous_revision: 8,
        change: Change::Excluded { id: "Z".into() },
    };
    assert_eq!(req.evaluate(), Impact::Revalidate);
    req.previous_revision = 7;
    req.change = Change::Unknown;
    assert_eq!(req.evaluate(), Impact::Revalidate);
    let mut changed = row("A", 1000);
    changed.projection = json!({"name":"renamed"});
    req.change = Change::Eligible { row: changed };
    assert_eq!(req.evaluate(), Impact::SelectedChanged);
    req.rows.push(row("A", 2000));
    assert_eq!(req.evaluate(), Impact::Revalidate);
}

#[test]
fn validate_transition_history_and_policy() {
    let mut req = ImpactRequest {
        k: 1,
        rows: vec![row("A", 10)],
        revision: 4,
        previous_revision: 4,
        change: Change::PolicyChanged,
    };
    assert_eq!(req.evaluate(), Impact::Revalidate);
    for (before, after, expected) in [
        (Some(row("B", 2)), None, Impact::Revalidate),
        (None, Some(row("A", 2)), Impact::Revalidate),
        (None, Some(row("B", 10)), Impact::Keep),
        (Some(row("B", 11)), Some(row("B", 2)), Impact::EntersRanking),
    ] {
        req.change = Change::Transition {
            id: "B".into(),
            before,
            after,
        };
        assert_eq!(req.evaluate(), expected);
    }
    req.change = Change::Transition {
        id: "A".into(),
        before: Some(row("A", 11)),
        after: None,
    };
    assert_eq!(req.evaluate(), Impact::Revalidate);
    req.change = Change::Transition {
        id: "A".into(),
        before: Some(row("A", 10)),
        after: None,
    };
    assert_eq!(req.evaluate(), Impact::SelectedChanged);
    req.previous_revision = 3;
    assert_eq!(req.evaluate(), Impact::Revalidate);
}

/// The query of the test below, written by hand: open hotels with at least four stars, the best
/// rating first, then the nearest. The answer shows the name.
fn best_hotels(hotels: &[(String, Value)], k: usize) -> Vec<(String, Value)> {
    let mut found: Vec<_> = hotels
        .iter()
        .filter(|(_, p)| p["open"] == true && p["stars"].as_f64() >= Some(4.0))
        .cloned()
        .collect();
    found.sort_by(|(a, x), (b, y)| {
        let rating = y["rating"].as_f64().partial_cmp(&x["rating"].as_f64());
        let distance = x["at"]["km"].as_i64().cmp(&y["at"]["km"].as_i64());
        rating.unwrap().then(distance).then(a.cmp(b))
    });
    found.truncate(k);
    found
}

/// What a reader of the answer can see, and what later changes are compared with.
fn answer(hotels: &[(String, Value)]) -> Vec<Value> {
    let seen = |(id, p): &(String, Value)| json!([id, p["name"], p["rating"], p["at"]["km"]]);
    hotels.iter().map(seen).collect()
}

#[test]
fn a_query_decides_like_a_recomputation() {
    let hotel = |stars: i32, open: bool, rating: f64, km: i32, name: &str, phone: i32| json!({"stars":stars,"open":open,"rating":rating,"at":{"km":km},"name":name,"phone":phone});
    let hotels = [
        ("b", hotel(4, true, 9.0, 5, "B", 1)),
        ("c", hotel(5, true, 9.0, 8, "C", 1)),
        ("d", hotel(4, true, 8.5, 2, "D", 1)),
        ("e", hotel(4, true, 7.0, 1, "E", 1)),
        ("f", hotel(3, true, 9.9, 1, "F", 1)),
        ("g", hotel(5, false, 9.9, 1, "G", 1)),
    ]
    .map(|(id, p)| (id.to_owned(), p));
    let mut images = vec![None];
    for stars in [3, 4] {
        for open in [true, false] {
            for (rating, km) in [(9.5, 9), (9.0, 5), (9.0, 6), (8.5, 2), (7.0, 1), (6.0, 1)] {
                for (name, phone) in [("B", 1), ("B", 2), ("X", 1)] {
                    images.push(Some(hotel(stars, open, rating, km, name, phone)));
                }
            }
        }
    }
    let (mut kept, mut changed) = (0, 0);
    for k in 1..=6 {
        let rows = best_hotels(&hotels, k);
        for id in ["a", "b", "c", "d", "e", "f", "g", "z"] {
            let before = hotels.iter().find(|(known, _)| known == id);
            for after in &images {
                let mut next = hotels.to_vec();
                next.retain(|(known, _)| known != id);
                next.extend(after.clone().map(|p| (id.to_owned(), p)));
                let same = answer(&best_hotels(&next, k)) == answer(&rows);
                for change in [
                    json!({"state":"transition","id":id,"before":before.map(|b| &b.1),"after":after}),
                    json!({"state":"current","id":id,"after":after}),
                ] {
                    let request: QueryImpactRequest = serde_json::from_value(json!({
                        "query": {
                            "k": k,
                            "filters": [
                                {"field":"stars","op":"gte","value":4},
                                {"field":"open","op":"eq","value":true}
                            ],
                            "order": [
                                {"field":"rating","direction":"descending"},
                                {"field":"at.km"}
                            ],
                            "projection": ["name"]
                        },
                        "rows": rows.iter().map(|(id, p)| json!({"id":id,"properties":p})).collect::<Vec<_>>(),
                        "revision": 7,
                        "previous_revision": 7,
                        "change": change
                    }))
                    .unwrap();
                    let impact = request.evaluate();
                    assert_ne!(impact, Impact::Revalidate, "{request:?}");
                    assert_eq!(impact == Impact::Keep, same, "{request:?}");
                    if same { kept += 1 } else { changed += 1 }
                }
            }
        }
    }
    assert!(kept > 1000 && changed > 1000, "{kept} {changed}");
}

#[test]
fn a_query_revalidates_what_it_cannot_decide() {
    let evaluate = |edit: &dyn Fn(&mut Value)| {
        let mut request = json!({
            "query": {"k":2,"filters":[{"field":"open","op":"neq","value":false}],"order":[{"field":"km"}],"projection":["name"]},
            "rows": [{"id":"a","properties":{"open":true,"km":1,"name":"A"}},
                     {"id":"b","properties":{"open":true,"km":3,"name":"B"}}],
            "revision": 7, "previous_revision": 7,
            "change": {"state":"current","id":"c","after":{"open":true,"km":9,"name":"C"}}
        });
        edit(&mut request);
        serde_json::from_value::<QueryImpactRequest>(request)
            .unwrap()
            .evaluate()
    };
    assert_eq!(evaluate(&|_| ()), Impact::Keep);
    let fields: [(&str, Value); 10] = [
        // A field that the query needs is absent or cannot be sorted.
        ("/change/after", json!({"km":9,"name":"C"})),
        ("/change/after", json!({"open":true,"name":"C"})),
        ("/change/after", json!({"open":true,"km":9})),
        ("/change/after/km", json!("9")),
        ("/change/after/km", json!(null)),
        // Late, repeated and missing changes.
        ("/previous_revision", json!(6)),
        ("/previous_revision", json!(8)),
        // The answer does not fit the query.
        ("/rows/0/properties/open", json!(false)),
        ("/rows/0/properties/km", json!(4)),
        ("/query/order", json!([])),
    ];
    for (path, value) in fields {
        let edit = |request: &mut Value| *request.pointer_mut(path).unwrap() = value.clone();
        assert_eq!(evaluate(&edit), Impact::Revalidate, "{path} {value}");
    }
    for state in ["policy_changed", "unknown"] {
        let edit = |request: &mut Value| request["change"] = json!({"state":state});
        assert_eq!(evaluate(&edit), Impact::Revalidate);
    }
    // The state before the change does not match the answer.
    let lost = json!({"state":"transition","id":"a","before":null,"after":null});
    assert_eq!(
        evaluate(&|r| r["change"] = lost.clone()),
        Impact::Revalidate
    );

    // Neighbours beyond 2^53 are the same number as floats.
    let km = [9_007_199_254_740_992_u64, 9_007_199_254_740_994];
    let large = |request: &mut Value, new: Value| {
        for (row, km) in km.iter().enumerate() {
            request["rows"][row]["properties"]["km"] = json!(km);
        }
        request["change"]["after"]["km"] = new;
    };
    assert_eq!(
        evaluate(&|r| large(r, json!(km[0] + 1))),
        Impact::EntersRanking
    );
    assert_eq!(evaluate(&|r| large(r, json!(km[0] + 3))), Impact::Keep);
    assert_eq!(evaluate(&|r| large(r, json!(0.5))), Impact::Revalidate);
}
