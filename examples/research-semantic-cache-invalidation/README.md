# Research Benchmark: Event-Driven Semantic Cache Invalidation (Montreal YUL POIs)

Reproducible experimental harness comparing 5 caching strategies for LLM agents operating over dynamic geographic knowledge sources:

1. **NoCache**
2. **ExactCache**
3. **SemanticCache+TTL**
4. **ExplicitDepInvalidation** (misses newly created entities not present in the original query)
5. **Chaski Event-Driven Semantic Cache** (explicit field-filtered + implicit spatial/topic invalidation)

## Run Offline (Reproducible Seed)

```bash
python3 examples/research-semantic-cache-invalidation/benchmark_invalidation.py --seed 42 --steps 600
```

## Run Live Against a Chaski Broker

```bash
python3 examples/research-semantic-cache-invalidation/benchmark_invalidation.py \
  --seed 42 --steps 600 --chaski-url http://127.0.0.1:8080 --token "$CHASKI_TOKEN"
```

## Run Automated Tests

```bash
python3 -m unittest discover -s examples/research-semantic-cache-invalidation -p "test_*.py"
```
