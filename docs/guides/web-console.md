# Embedded Web Console v7 & OpenAPI 3.1 Explorer Guide

[Exemplos executáveis dos 17 menus e fluxo integrado em português](samples.md)

Chaski compiles its entire React + TypeScript operational control plane directly into the single binary (`web/dist/index.html`, zero external CDN dependencies) and serves it at **`/ui`**, alongside an air-gap-ready interactive **OpenAPI 3.1 Explorer** at **`/docs`**.

---

## 1. Streams & Live Event Visualizer (`/ui`)

Inspect partitioned streams, `CloudEvents` envelopes, schema-enforced contract badges (`schema`), PII markers, consumer groups, and watch events arrive in real time via SSE.

![Streams & Live Event Visualizer](../assets/screenshots/01-streams-live-tail.png)

---

## 2. Declarative Event Pipes & Event-Sourced Sagas

Create declarative stream-to-stream routing pipes with anti-loop `max_hops` protection, and monitor Event-Sourced Sagas persisted on `_sys.sagas` with live step status and LIFO reverse compensation controls.

![Declarative Event Pipes & Saga Orchestrator](../assets/screenshots/02-pipes-sagas.png)

---

## 3. Agent Patterns v5 & Context Engineering Compiler

Configure Event Coalescing / Debounce Windows, inspect active Scatter-Gather / Fan-In Barriers, manage Schema-Guided Self-Correction / Reflection Policies, and test Token-Budgeted Context Pack compilation live.

![Agent Patterns v5 & Context Compiler](../assets/screenshots/03-patterns-context.png)

---

## 4. Eval Drift Gate & Two-Phase Budget Guard

Run baseline-vs-candidate semantic drift evaluations (archived on `_sys.evals`) with field-level diffing and PASS/FAIL release gates, and manage two-phase USD/token budget reservations (`_sys.budgets`) for parallel fan-out agents.

![Eval Drift Gate & Two-Phase Budget Guard](../assets/screenshots/04-evals-budgets.png)

---

## 5. Outbound Webhooks, Canary A/B Splits & Stream Snapshots

Push events to serverless HTTP endpoints with anti-replay `X-Chaski-Signature-256` HMAC signing, split agent capability traffic across versions (e.g. `80/20` canary rollouts), and export/restore portable NDJSON stream archives.

![Outbound Webhooks, Canary Splits & Snapshots](../assets/screenshots/05-webhooks-canary.png)

---

## 6. Air-Gap Interactive OpenAPI 3.1 Explorer (`/docs`)

Filter every Chaski REST endpoint by path, tag, or summary, inspect status codes, and download the raw OpenAPI 3.1 specification at `/openapi.json` — completely offline.

![OpenAPI 3.1 Explorer](../assets/screenshots/06-openapi-docs.png)
