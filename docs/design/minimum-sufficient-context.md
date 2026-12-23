# Minimum Sufficient Context Selection

Chaski implements **Minimum Sufficient Context Selection** in `crates/chaski-agents/src/context_selector.rs` and exposes it over HTTP at `/v1/context/select` (`crates/chaski-server/src/context_selector_http.rs`).

## Mathematical Formulation

Given a full knowledge pool $X$ (e.g. 200,000 tokens of retrieved documents and events), a query embedding $q$, a hard `token_budget`, and a tolerated decision error bound $\epsilon$, we approximate:

$$\min_{Z \subseteq X} \operatorname{Tokens}(Z) \quad \text{subject to} \quad P(\hat{Y}_Z \neq Y) \le \epsilon$$

Using cost-aware submodular greedy optimization with Maximal Marginal Relevance (MMR) redundancy penalty and novel-entity coverage gain:

$$\arg\max_{c \in X \setminus Z} \frac{\text{rel}(c, q) - \lambda \max_{s \in Z} \text{sim}(c, s) + \text{entity\_bonus}(c)}{\operatorname{Tokens}(c)}$$

Selection stops early (`stopped_early = true`) as soon as cumulative non-redundant relevance coverage reaches $1 - \epsilon$, eliminating redundant verbose chunks and irrelevant noise before LLM inference.

## HTTP API (`/v1/context/*`)

All endpoints are fail-closed under `SecurityManager` when `enforce_mode` is enabled (`401 Unauthorized` without valid auth).

| Method & Path | Purpose |
|---|---|
| `POST /v1/context/select` | Select the minimum sufficient subset $Z \subseteq X$ and return `selected`, `selected_tokens`, `tokens_saved`, `compression_ratio`, `achieved_coverage`, `estimated_error_bound`, and `stopped_early`. |
| `GET /v1/context/selector/stats` | Retrieve cumulative `ContextSelectorStats` (`selections_executed`, `total_candidate_tokens`, `total_selected_tokens`, `total_tokens_saved`, `early_stops`). |
