#!/usr/bin/env python3
"""Reproducible Benchmark Harness: Event-Driven Semantic Cache Invalidation
for LLM-Based Agents over Dynamic Geographic Knowledge Sources (Montreal YUL POIs).

Compares 5 caching strategies on the exact same seeded stream of agent queries
and external knowledge mutation events:
  1. NoCache
  2. ExactCache (string-match only)
  3. SemanticCache+TTL (fixed TTL window)
  4. ExplicitDepInvalidation (invalidates on cited entity_deps, misses new entities)
  5. Chaski Event-Driven Semantic Cache (explicit field-filtered + implicit spatial/topic)

Can run fully self-contained (default) or live against a running Chaski broker
via `--chaski-url http://127.0.0.1:8080 [--token <API_KEY>]`.
"""

from __future__ import annotations

import argparse
import json
import math
import random
import urllib.request
from dataclasses import dataclass
from typing import Any

YUL_LAT, YUL_LON = 45.4706, -73.7408
YUL_BBOX = {"min_lat": 45.40, "max_lat": 45.55, "min_lon": -73.85, "max_lon": -73.65}
TOKENS_PER_AGENT_RUN = 1800

QUERY_PARAPHRASES = [
    "What are the top 3 four-star hotels nearest to Montreal Airport?",
    "List the 3 closest 4-star hotels to YUL.",
    "Which three four-star hotels are closest to Montreal-Trudeau Airport?",
    "Top three 4-star hotels near YUL airport",
    "Nearest three four-star hotels around Montreal airport",
]


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    earth_r = 6371.0088
    d_lat = math.radians(lat2 - lat1)
    d_lon = math.radians(lon2 - lon1)
    a = (
        math.sin(d_lat / 2.0) ** 2
        + math.cos(math.radians(lat1))
        * math.cos(math.radians(lat2))
        * math.sin(d_lon / 2.0) ** 2
    )
    return earth_r * 2.0 * math.atan2(math.sqrt(a), math.sqrt(max(0.0, 1.0 - a)))


@dataclass
class HotelPoi:
    poi_id: str
    stars: int
    lat: float
    lon: float
    status: str = "OPEN"
    phone: str = "514-555-0100"

    def distance_km(self) -> float:
        return haversine_km(YUL_LAT, YUL_LON, self.lat, self.lon)


@dataclass
class StrategyResult:
    name: str
    queries: int
    hits: int
    stale_answers: int
    recomputations: int
    false_invalidations: int
    tokens_used: int
    tokens_baseline: int
    maintenance_ops: int

    def to_dict(self, c_r: float = 1.0, c_e: float = 10.0, c_m: float = 0.01) -> dict[str, Any]:
        hit_rate = (self.hits / self.queries * 100.0) if self.queries else 0.0
        stale_rate = (self.stale_answers / self.queries * 100.0) if self.queries else 0.0
        token_reduction = (
            (1.0 - self.tokens_used / self.tokens_baseline) * 100.0
            if self.tokens_baseline
            else 0.0
        )
        total_cost_j = (
            c_r * self.recomputations + c_e * self.stale_answers + c_m * self.maintenance_ops
        )
        return {
            "strategy": self.name,
            "queries": self.queries,
            "hit_rate_pct": round(hit_rate, 2),
            "stale_answer_rate_pct": round(stale_rate, 2),
            "false_invalidations": self.false_invalidations,
            "token_reduction_pct": round(token_reduction, 2),
            "recomputations": self.recomputations,
            "total_cost_j": round(total_cost_j, 2),
        }


def ground_truth_top3(pois: dict[str, HotelPoi]) -> list[str]:
    eligible = [p for p in pois.values() if p.stars == 4 and p.status == "OPEN"]
    eligible.sort(key=lambda p: (p.distance_km(), p.poi_id))
    return [p.poi_id for p in eligible[:3]]


def build_workload(seed: int, steps: int) -> tuple[dict[str, HotelPoi], list[dict[str, Any]]]:
    rng = random.Random(seed)
    initial_pois = {
        "poi:hotel-1": HotelPoi("poi:hotel-1", 4, 45.475, -73.742),
        "poi:hotel-2": HotelPoi("poi:hotel-2", 4, 45.485, -73.748),
        "poi:hotel-3": HotelPoi("poi:hotel-3", 4, 45.495, -73.755),
        "poi:hotel-4": HotelPoi("poi:hotel-4", 4, 45.510, -73.760),
        "poi:hotel-5": HotelPoi("poi:hotel-5", 3, 45.471, -73.741),
    }

    timeline: list[dict[str, Any]] = []
    new_hotel_seq = 0
    for step in range(steps):
        if step > 0 and step % 5 == 0:
            roll = rng.random()
            if roll < 0.40:
                # Irrelevant attribute update (phone) on a cited hotel -> must NOT invalidate
                timeline.append(
                    {
                        "type": "event",
                        "step": step,
                        "event_id": f"evt-phone-{step}",
                        "kind": "entity_updated",
                        "entity_id": "poi:hotel-1",
                        "changed_fields": ["phone"],
                        "geo_point": [45.475, -73.742],
                        "topic_tags": ["hotel"],
                    }
                )
            elif roll < 0.65:
                # New hotel opens in Tokyo (outside Montreal YUL bbox) -> must NOT invalidate
                new_hotel_seq += 1
                timeline.append(
                    {
                        "type": "event",
                        "step": step,
                        "event_id": f"evt-tokyo-{step}",
                        "kind": "entity_created",
                        "entity_id": f"poi:hotel-tokyo-{new_hotel_seq}",
                        "changed_fields": [],
                        "geo_point": [35.68, 139.76],
                        "stars": 4,
                        "topic_tags": ["hotel"],
                    }
                )
            elif roll < 0.85:
                # New 4-star hotel opens RIGHT NEXT to YUL -> IMPLICIT invalidation!
                new_hotel_seq += 1
                lat = 45.4706 + rng.uniform(-0.004, 0.004)
                lon = -73.7408 + rng.uniform(-0.004, 0.004)
                timeline.append(
                    {
                        "type": "event",
                        "step": step,
                        "event_id": f"evt-yul-new-{step}",
                        "kind": "entity_created",
                        "entity_id": f"poi:hotel-yul-new-{new_hotel_seq}",
                        "changed_fields": [],
                        "geo_point": [lat, lon],
                        "stars": 4,
                        "topic_tags": ["hotel"],
                    }
                )
            else:
                # Cited hotel category/status changed -> EXPLICIT invalidation!
                timeline.append(
                    {
                        "type": "event",
                        "step": step,
                        "event_id": f"evt-cat-{step}",
                        "kind": "entity_updated",
                        "entity_id": "poi:hotel-2",
                        "changed_fields": ["category"],
                        "new_stars": 3 if (step % 2 == 0) else 4,
                        "geo_point": [45.485, -73.748],
                        "topic_tags": ["hotel"],
                    }
                )
        else:
            q = rng.choice(QUERY_PARAPHRASES)
            timeline.append(
                {
                    "type": "query",
                    "step": step,
                    "query": q,
                    "embedding": [0.99, 0.05, 0.0],
                }
            )
    return initial_pois, timeline


def apply_event_to_world(pois: dict[str, HotelPoi], ev: dict[str, Any]) -> None:
    kind = ev["kind"]
    eid = ev["entity_id"]
    if kind == "entity_created":
        lat, lon = ev["geo_point"]
        pois[eid] = HotelPoi(eid, ev.get("stars", 4), lat, lon)
    elif kind == "entity_updated" and eid in pois:
        if "phone" in ev["changed_fields"]:
            pois[eid].phone = f"514-555-{ev['step']:04d}"
        if "category" in ev["changed_fields"]:
            pois[eid].stars = ev.get("new_stars", 3)


def _chaski_http(
    base_url: str, method: str, path: str, body: dict[str, Any] | None, token: str | None
) -> dict[str, Any]:
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(f"{base_url.rstrip('/')}{path}", data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.loads(resp.read().decode("utf-8"))


def evaluate_strategy(
    strategy: str,
    initial_pois: dict[str, HotelPoi],
    timeline: list[dict[str, Any]],
    *,
    ttl_steps: int = 25,
    chaski_url: str | None = None,
    token: str | None = None,
) -> StrategyResult:
    pois = {k: HotelPoi(**vars(v)) for k, v in initial_pois.items()}
    exact_cache: dict[str, list[str]] = {}
    sem_entry: dict[str, Any] | None = None

    queries = hits = stale = recomps = false_inval = maint = 0
    total_queries = sum(1 for item in timeline if item["type"] == "query")

    for item in timeline:
        if item["type"] == "event":
            before = ground_truth_top3(pois)
            apply_event_to_world(pois, item)
            after = ground_truth_top3(pois)
            answer_actually_changed = before != after

            if strategy == "ExplicitDepInvalidation":
                maint += 1
                if sem_entry is not None and item["entity_id"] in sem_entry["entity_deps"]:
                    if not answer_actually_changed:
                        false_inval += 1
                    sem_entry = None
            elif strategy in ("Chaski Event-Driven (Static BBox)", "Chaski Event-Driven (Dynamic R_k)"):
                maint += 1
                ns = "bench-yul-rk" if "Dynamic" in strategy else "bench-yul-bbox"
                if chaski_url:
                    rep = _chaski_http(
                        chaski_url,
                        "POST",
                        "/v1/ai/cache/events",
                        {
                            "event_id": item["event_id"],
                            "namespace": ns,
                            "kind": item["kind"],
                            "entity_id": item["entity_id"],
                            "changed_fields": item["changed_fields"],
                            "topic_tags": item["topic_tags"],
                            "geo_point": item["geo_point"],
                            "event_embedding": [0.95, 0.1, 0.0],
                        },
                        token,
                    )
                    invalidated = bool(rep["explicit_invalidated"] or rep["implicit_invalidated"])
                    if invalidated and not answer_actually_changed:
                        false_inval += 1
                elif sem_entry is not None:
                    inv = False
                    if item["entity_id"] in sem_entry["entity_deps"]:
                        if set(item["changed_fields"]) & {"category", "coordinates", "status"}:
                            inv = True
                    elif item["kind"] == "entity_created":
                        lat, lon = item["geo_point"]
                        if "Dynamic" in strategy:
                            in_scope = haversine_km(YUL_LAT, YUL_LON, lat, lon) <= sem_entry["r_k"]
                        else:
                            in_scope = (
                                YUL_BBOX["min_lat"] <= lat <= YUL_BBOX["max_lat"]
                                and YUL_BBOX["min_lon"] <= lon <= YUL_BBOX["max_lon"]
                            )
                        if in_scope and "hotel" in item["topic_tags"]:
                            inv = True
                    if inv:
                        if not answer_actually_changed:
                            false_inval += 1
                        sem_entry = None
            continue

        # Query step
        queries += 1
        truth = ground_truth_top3(pois)

        if strategy == "NoCache":
            recomps += 1
            continue

        if strategy == "ExactCache":
            q = item["query"]
            if q in exact_cache:
                hits += 1
                if exact_cache[q] != truth:
                    stale += 1
            else:
                recomps += 1
                exact_cache[q] = truth
            continue

        if strategy == "SemanticCache+TTL":
            if sem_entry is not None and (item["step"] - sem_entry["step"]) <= ttl_steps:
                hits += 1
                if sem_entry["answer"] != truth:
                    stale += 1
            else:
                recomps += 1
                sem_entry = {"answer": truth, "step": item["step"], "entity_deps": set(truth)}
            continue

        if strategy == "ExplicitDepInvalidation":
            if sem_entry is not None:
                hits += 1
                if sem_entry["answer"] != truth:
                    stale += 1
            else:
                recomps += 1
                sem_entry = {"answer": truth, "step": item["step"], "entity_deps": set(truth)}
            continue

        if strategy in ("Chaski Event-Driven (Static BBox)", "Chaski Event-Driven (Dynamic R_k)"):
            ns = "bench-yul-rk" if "Dynamic" in strategy else "bench-yul-bbox"
            r_k = max((pois[pid].distance_km() for pid in truth), default=0.0)
            if chaski_url:
                res = _chaski_http(
                    chaski_url,
                    "POST",
                    "/v1/ai/cache/lookup",
                    {
                        "namespace": ns,
                        "query": item["query"],
                        "query_embedding": item["embedding"],
                    },
                    token,
                )
                if res["hit"]:
                    hits += 1
                    if res["entry"]["answer"]["hotels"] != truth:
                        stale += 1
                else:
                    recomps += 1
                    entry_body: dict[str, Any] = {
                        "query": item["query"],
                        "entry_id": f"cache-{ns}",
                        "namespace": ns,
                        "query_sha256": "",
                        "query_embedding": [1.0, 0.0, 0.0],
                        "answer": {"hotels": truth},
                        "model_version": "bge-m3+gpt-4o-2026",
                        "estimated_tokens": TOKENS_PER_AGENT_RUN,
                        "entity_deps": truth,
                        "relevant_fields": ["category", "coordinates", "status"],
                        "topic_tags": ["hotel"],
                        "evidence_ids": [f"step-{item['step']}"],
                        "inserted_epoch": 0,
                    }
                    if "Dynamic" in strategy:
                        entry_body["spatial_radius"] = {
                            "center_lat": YUL_LAT,
                            "center_lon": YUL_LON,
                            "radius_km": r_k,
                        }
                    else:
                        entry_body["spatial_scope"] = YUL_BBOX
                    _chaski_http(chaski_url, "POST", "/v1/ai/cache/entries", entry_body, token)
            else:
                if sem_entry is not None:
                    hits += 1
                    if sem_entry["answer"] != truth:
                        stale += 1
                else:
                    recomps += 1
                    sem_entry = {
                        "answer": truth,
                        "step": item["step"],
                        "entity_deps": set(truth),
                        "r_k": r_k,
                    }

    return StrategyResult(
        name=strategy,
        queries=queries,
        hits=hits,
        stale_answers=stale,
        recomputations=recomps,
        false_invalidations=false_inval,
        tokens_used=recomps * TOKENS_PER_AGENT_RUN,
        tokens_baseline=total_queries * TOKENS_PER_AGENT_RUN,
        maintenance_ops=maint,
    )


def run_benchmark(
    *, seed: int = 42, steps: int = 600, chaski_url: str | None = None, token: str | None = None
) -> list[dict[str, Any]]:
    initial_pois, timeline = build_workload(seed=seed, steps=steps)
    strategies = [
        "NoCache",
        "ExactCache",
        "SemanticCache+TTL",
        "ExplicitDepInvalidation",
        "Chaski Event-Driven (Static BBox)",
        "Chaski Event-Driven (Dynamic R_k)",
    ]
    return [
        evaluate_strategy(
            s,
            initial_pois,
            timeline,
            chaski_url=chaski_url if s.startswith("Chaski") else None,
            token=token,
        ).to_dict()
        for s in strategies
    ]


def main() -> None:
    parser = argparse.ArgumentParser(description="Chaski Semantic Cache Invalidation Benchmark")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--steps", type=int, default=600)
    parser.add_argument("--chaski-url", type=str, default=None)
    parser.add_argument("--token", type=str, default=None)
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()

    results = run_benchmark(
        seed=args.seed, steps=args.steps, chaski_url=args.chaski_url, token=args.token
    )
    if args.json:
        print(json.dumps(results, indent=2))
        return

    print("| Strategy | Hit Rate | Stale Rate | False Inval. | Token Reduction | Total Cost J |")
    print("|---|---:|---:|---:|---:|---:|")
    for r in results:
        print(
            f"| {r['strategy']} | {r['hit_rate_pct']:.2f}% | {r['stale_answer_rate_pct']:.2f}% "
            f"| {r['false_invalidations']} | {r['token_reduction_pct']:.2f}% | {r['total_cost_j']:.2f} |"
        )


if __name__ == "__main__":
    main()
