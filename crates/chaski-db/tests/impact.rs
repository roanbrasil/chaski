//! Compare the incremental result against recomputing the entire ordered answer.
use chaski_db::impact::{Change, Impact, ImpactRequest, RankedRow};
use serde_json::json;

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
