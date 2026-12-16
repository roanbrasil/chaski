/**
 * Zero-dependency TypeScript / Node 20+ SDK for the Chaski AI Agent Event Broker.
 */

export interface ChaskiClientOptions {
  baseUrl?: string;
  apiKey?: string;
  agentId?: string;
  namespace?: string;
}

export interface PublishOptions {
  namespace?: string;
  id?: string;
  partitionKey?: string;
  taskId?: string;
  correlationId?: string;
  causationId?: string;
  source?: string;
}

export class ChaskiError extends Error {
  constructor(
    public readonly status: number,
    public readonly body: string
  ) {
    super(`HTTP ${status}: ${body}`);
    this.name = "ChaskiError";
  }
}

export class ChaskiClient {
  private readonly baseUrl: string;
  private readonly apiKey?: string;
  private readonly agentId: string;
  private readonly namespace: string;

  constructor(opts: ChaskiClientOptions = {}) {
    this.baseUrl = (opts.baseUrl ?? "http://127.0.0.1:8080").replace(/\/+$/, "");
    this.apiKey = opts.apiKey;
    this.agentId = opts.agentId ?? "";
    this.namespace = opts.namespace ?? "default";
  }

  private headers(): Record<string, string> {
    const h: Record<string, string> = { Accept: "application/json" };
    if (this.apiKey) h["Authorization"] = `Bearer ${this.apiKey}`;
    if (this.agentId) h["X-Chaski-Agent-Id"] = this.agentId;
    if (this.namespace) h["X-Chaski-Namespace"] = this.namespace;
    return h;
  }

  private async request<T>(
    method: string,
    path: string,
    body?: unknown,
    extraHeaders?: Record<string, string>
  ): Promise<T> {
    const headers: Record<string, string> = { Accept: "application/json" };
    if (this.apiKey) headers["Authorization"] = `Bearer ${this.apiKey}`;
    if (this.agentId) headers["X-Chaski-Agent-Id"] = this.agentId;
    if (this.namespace) headers["X-Chaski-Namespace"] = this.namespace;
    if (body !== undefined) headers["Content-Type"] = "application/json";
    if (extraHeaders) Object.assign(headers, extraHeaders);

    const res = await fetch(`${this.baseUrl}${path}`, {
      method,
      headers,
      body: body !== undefined ? JSON.stringify(body) : undefined,
    });
    const text = await res.text();
    if (!res.ok) {
      throw new ChaskiError(res.status, text);
    }
    return (text ? JSON.parse(text) : undefined) as T;
  }

  healthz(): Promise<{ status: string }> {
    return this.request("GET", "/healthz");
  }

  createStream(
    name: string,
    opts: { namespace?: string; partitions?: number; schemaless?: boolean } = {}
  ): Promise<Record<string, unknown>> {
    return this.request("POST", "/admin/v1/streams", {
      namespace: opts.namespace ?? this.namespace,
      name,
      partitions: opts.partitions ?? 1,
      schemaless: opts.schemaless ?? true,
    });
  }

  publish(
    stream: string,
    eventType: string,
    payload: unknown,
    opts: PublishOptions = {}
  ): Promise<{ message_id: string; partition: number; sequence: number; deduplicated: boolean }> {
    const ns = encodeURIComponent(opts.namespace ?? this.namespace);
    const st = encodeURIComponent(stream);
    return this.request("POST", `/v1/namespaces/${ns}/streams/${st}/events`, {
      id: opts.id ?? "",
      type: eventType,
      source: opts.source ?? `agent://${this.agentId || "ts-sdk"}`,
      partition_key: opts.partitionKey ?? "",
      task_id: opts.taskId ?? "",
      correlation_id: opts.correlationId ?? "",
      causation_id: opts.causationId ?? "",
      payload,
    });
  }

  readEvents(
    stream: string,
    opts: { namespace?: string; fromSequence?: number; limit?: number } = {}
  ): Promise<{ events: Record<string, unknown>[] }> {
    const ns = encodeURIComponent(opts.namespace ?? this.namespace);
    const st = encodeURIComponent(stream);
    const fromSeq = opts.fromSequence ?? 1;
    const limit = opts.limit ?? 100;
    return this.request(
      "GET",
      `/v1/namespaces/${ns}/streams/${st}/events?from_sequence=${fromSeq}&limit=${limit}`
    );
  }

  aiChat(
    model: string,
    messages: { role: string; content: string }[],
    temperature = 0.0
  ): Promise<Record<string, unknown>> {
    return this.request("POST", "/ai/v1/chat/completions", {
      model,
      temperature,
      messages,
    });
  }

  mcpRpc(method: string, params?: Record<string, unknown>): Promise<Record<string, unknown>> {
    return this.request(
      "POST",
      "/mcp",
      { jsonrpc: "2.0", id: 1, method, params },
      { "Mcp-Method": method }
    );
  }

  a2aAgentCard(): Promise<Record<string, unknown>> {
    return this.request("GET", "/.well-known/agent-card.json");
  }

  a2aSendMessage(skill: string, text: string): Promise<Record<string, unknown>> {
    return this.request("POST", "/a2a/v1/message:send", {
      skill,
      namespace: this.namespace,
      message: { role: "user", parts: [{ text }] },
    });
  }

  causationGraph(taskId = ""): Promise<Record<string, unknown>> {
    const qs = taskId ? `?task_id=${encodeURIComponent(taskId)}` : "";
    return this.request("GET", `/admin/v1/causation${qs}`);
  }

  topology(): Promise<{ nodes: Record<string, unknown>[]; edges: Record<string, unknown>[] }> {
    return this.request("GET", "/admin/v1/topology");
  }

  exportOtlpTraces(correlationId = "", taskId = ""): Promise<Record<string, unknown>> {
    const params = new URLSearchParams({ namespace: this.namespace });
    if (correlationId) params.set("correlation_id", correlationId);
    if (taskId) params.set("task_id", taskId);
    return this.request("GET", `/admin/v1/traces/otlp?${params.toString()}`);
  }

  upsertMemory(body: {
    id?: string;
    namespace?: string;
    agent_id: string;
    session_id?: string;
    content: string;
    tags?: string[];
    ttl_ms?: number;
  }): Promise<Record<string, unknown>> {
    return this.request("POST", "/admin/v1/memory", {
      namespace: this.namespace,
      ...body,
    });
  }

  searchMemory(body: {
    namespace?: string;
    agent_id?: string;
    session_id?: string;
    query: string;
    required_tags?: string[];
    top_k?: number;
    min_similarity?: number;
  }): Promise<Record<string, unknown>> {
    return this.request("POST", "/admin/v1/memory/search", {
      namespace: this.namespace,
      ...body,
    });
  }

  deleteMemory(memoryId: string): Promise<Record<string, unknown>> {
    return this.request("DELETE", `/admin/v1/memory/${encodeURIComponent(memoryId)}`);
  }

  queryStream(
    stream: string,
    query: {
      event_type?: string;
      sender?: string;
      filters?: { path: string; op: string; value?: unknown }[];
      group_by?: string;
      limit?: number;
    },
    namespace?: string
  ): Promise<Record<string, unknown>> {
    const ns = encodeURIComponent(namespace ?? this.namespace);
    const st = encodeURIComponent(stream);
    return this.request("POST", `/v1/namespaces/${ns}/streams/${st}/query`, query);
  }

  routeSemantic(intent: string, minSimilarity = 0.15): Promise<Record<string, unknown>> {
    return this.request("POST", "/admin/v1/agents/route/semantic", {
      namespace: this.namespace,
      intent,
      min_similarity: minSimilarity,
    });
  }

  createSchedule(body: {
    id?: string;
    namespace?: string;
    stream: string;
    event_type: string;
    cron?: string;
    interval_ms?: number;
    max_runs?: number;
    payload?: unknown;
  }): Promise<Record<string, unknown>> {
    return this.request("POST", "/admin/v1/schedules", {
      namespace: this.namespace,
      ...body,
    });
  }

  listSchedules(): Promise<Record<string, unknown>> {
    return this.request("GET", `/admin/v1/schedules?namespace=${encodeURIComponent(this.namespace)}`);
  }

  triggerSchedule(scheduleId: string): Promise<Record<string, unknown>> {
    return this.request("POST", `/admin/v1/schedules/${encodeURIComponent(scheduleId)}/trigger`, {});
  }

  deleteSchedule(scheduleId: string): Promise<Record<string, unknown>> {
    return this.request("DELETE", `/admin/v1/schedules/${encodeURIComponent(scheduleId)}`);
  }

  createPipe(body: {
    id?: string;
    namespace?: string;
    source_stream: string;
    target_stream: string;
    event_type_filter?: string;
    filters?: { path: string; op: string; value?: unknown }[];
    override_event_type?: string;
    add_headers?: Record<string, string>;
  }): Promise<Record<string, unknown>> {
    return this.request("POST", "/admin/v1/pipes", {
      namespace: this.namespace,
      ...body,
    });
  }

  listPipes(): Promise<Record<string, unknown>> {
    return this.request("GET", `/admin/v1/pipes?namespace=${encodeURIComponent(this.namespace)}`);
  }

  deletePipe(pipeId: string): Promise<Record<string, unknown>> {
    return this.request("DELETE", `/admin/v1/pipes/${encodeURIComponent(pipeId)}`);
  }

  startSaga(
    name: string,
    steps: { name: string; action: string; compensation?: string; payload?: unknown }[],
    sagaId?: string
  ): Promise<Record<string, unknown>> {
    return this.request("POST", "/admin/v1/sagas", {
      id: sagaId,
      namespace: this.namespace,
      name,
      steps,
    });
  }

  getSaga(sagaId: string): Promise<Record<string, unknown>> {
    return this.request("GET", `/admin/v1/sagas/${encodeURIComponent(sagaId)}`);
  }

  completeSagaStep(sagaId: string, stepName: string, output: unknown = null): Promise<Record<string, unknown>> {
    return this.request(
      "POST",
      `/admin/v1/sagas/${encodeURIComponent(sagaId)}/step/${encodeURIComponent(stepName)}/complete`,
      { output }
    );
  }

  failSagaStep(sagaId: string, stepName: string, reason: string): Promise<Record<string, unknown>> {
    return this.request(
      "POST",
      `/admin/v1/sagas/${encodeURIComponent(sagaId)}/step/${encodeURIComponent(stepName)}/fail`,
      { reason }
    );
  }

  completeSagaCompensation(sagaId: string, stepName: string): Promise<Record<string, unknown>> {
    return this.request(
      "POST",
      `/admin/v1/sagas/${encodeURIComponent(sagaId)}/compensate/${encodeURIComponent(stepName)}/complete`,
      {}
    );
  }

  // --- Coalescing Windows, Scatter-Gather, Context Compiler & Reflection ---

  createWindow(opts: {
    source_stream: string;
    target_stream: string;
    max_events?: number;
    max_wait_ms?: number;
    debounce_ms?: number;
    event_type_filter?: string;
    namespace?: string;
  }): Promise<Record<string, unknown>> {
    return this.request("POST", "/admin/v1/windows", {
      namespace: opts.namespace ?? this.namespace,
      ...opts,
    });
  }

  listWindows(): Promise<Record<string, unknown>> {
    return this.request("GET", "/admin/v1/windows");
  }

  deleteWindow(windowId: string): Promise<Record<string, unknown>> {
    return this.request("DELETE", `/admin/v1/windows/${encodeURIComponent(windowId)}`);
  }

  createGather(opts: {
    target_stream: string;
    expected_contributors: string[];
    policy?: { mode: string; required?: number };
    timeout_ms?: number;
    namespace?: string;
  }): Promise<Record<string, unknown>> {
    return this.request("POST", "/admin/v1/gathers", {
      namespace: opts.namespace ?? this.namespace,
      ...opts,
    });
  }

  listGathers(): Promise<Record<string, unknown>> {
    return this.request("GET", "/admin/v1/gathers");
  }

  getGather(gatherId: string): Promise<Record<string, unknown>> {
    return this.request("GET", `/admin/v1/gathers/${encodeURIComponent(gatherId)}`);
  }

  contributeGather(
    gatherId: string,
    contributor: string,
    payload: unknown
  ): Promise<Record<string, unknown>> {
    return this.request(
      "POST",
      `/admin/v1/gathers/${encodeURIComponent(gatherId)}/contribute`,
      { contributor, payload }
    );
  }

  compileContext(opts: {
    stream?: string;
    agent_id?: string;
    query?: string;
    max_tokens?: number;
    recent_limit?: number;
    memory_top_k?: number;
    include_tasks?: boolean;
    include_sagas?: boolean;
    namespace?: string;
  }): Promise<Record<string, unknown>> {
    return this.request("POST", "/admin/v1/context/compile", {
      namespace: opts.namespace ?? this.namespace,
      ...opts,
    });
  }

  registerReflectionPolicy(opts: {
    source_stream: string;
    repair_stream: string;
    max_repair_attempts?: number;
    dlq_stream?: string;
    namespace?: string;
  }): Promise<Record<string, unknown>> {
    return this.request("POST", "/admin/v1/reflection/policies", {
      namespace: opts.namespace ?? this.namespace,
      ...opts,
    });
  }

  listReflectionPolicies(): Promise<Record<string, unknown>> {
    return this.request("GET", "/admin/v1/reflection/policies");
  }

  deleteReflectionPolicy(
    sourceStream: string,
    namespace?: string
  ): Promise<Record<string, unknown>> {
    const ns = encodeURIComponent(namespace ?? this.namespace);
    const st = encodeURIComponent(sourceStream);
    return this.request("DELETE", `/admin/v1/reflection/policies/${ns}/${st}`);
  }

  // --- Eval Drift Gate & Two-Phase Budget Guard ---

  evalCompare(opts: {
    baseline_stream: string;
    candidate_stream: string;
    name?: string;
    event_type?: string;
    compare_fields?: string[];
    ignore_fields?: string[];
    min_pass_rate?: number;
    namespace?: string;
  }): Promise<Record<string, unknown>> {
    return this.request("POST", "/admin/v1/evals/compare", {
      namespace: opts.namespace ?? this.namespace,
      ...opts,
    });
  }

  evalHistory(limit = 50, namespace?: string): Promise<Record<string, unknown>> {
    const ns = encodeURIComponent(namespace ?? this.namespace);
    return this.request("GET", `/admin/v1/evals/history?namespace=${ns}&limit=${limit}`);
  }

  upsertBudget(opts: {
    budget_id: string;
    max_usd?: number;
    max_tokens?: number;
    namespace?: string;
  }): Promise<Record<string, unknown>> {
    return this.request("POST", "/admin/v1/budgets", {
      namespace: opts.namespace ?? this.namespace,
      ...opts,
    });
  }

  listBudgets(): Promise<Record<string, unknown>> {
    return this.request("GET", "/admin/v1/budgets");
  }

  getBudget(budgetId: string): Promise<Record<string, unknown>> {
    return this.request("GET", `/admin/v1/budgets/${encodeURIComponent(budgetId)}`);
  }

  reserveBudget(
    budgetId: string,
    opts: {
      reservation_id?: string;
      estimated_usd?: number;
      estimated_tokens?: number;
      ttl_ms?: number;
    }
  ): Promise<Record<string, unknown>> {
    return this.request("POST", `/admin/v1/budgets/${encodeURIComponent(budgetId)}/reserve`, opts);
  }

  settleBudget(
    budgetId: string,
    opts: { reservation_id: string; actual_usd?: number; actual_tokens?: number }
  ): Promise<Record<string, unknown>> {
    return this.request("POST", `/admin/v1/budgets/${encodeURIComponent(budgetId)}/settle`, opts);
  }

  releaseBudget(budgetId: string, reservationId: string): Promise<Record<string, unknown>> {
    return this.request("POST", `/admin/v1/budgets/${encodeURIComponent(budgetId)}/release`, {
      reservation_id: reservationId,
    });
  }

  // --- Outbox Batch Flush, Consumer Inbox & Agent Circuit Breakers ---

  outboxFlush(
    stream: string,
    events: Record<string, unknown>[],
    namespace?: string
  ): Promise<Record<string, unknown>> {
    const ns = encodeURIComponent(namespace ?? this.namespace);
    const st = encodeURIComponent(stream);
    return this.request("POST", `/v1/namespaces/${ns}/streams/${st}/outbox/flush`, { events });
  }

  inboxClaim(
    consumerGroup: string,
    opts: { event_id: string; source?: string; ttl_ms?: number }
  ): Promise<Record<string, unknown>> {
    return this.request(
      "POST",
      `/admin/v1/inbox/${encodeURIComponent(consumerGroup)}/claim`,
      opts
    );
  }

  inboxStats(consumerGroup: string): Promise<Record<string, unknown>> {
    return this.request("GET", `/admin/v1/inbox/${encodeURIComponent(consumerGroup)}/stats`);
  }

  agentCircuitStatus(agentId: string, namespace?: string): Promise<Record<string, unknown>> {
    const ns = encodeURIComponent(namespace ?? this.namespace);
    const aid = encodeURIComponent(agentId);
    return this.request("GET", `/admin/v1/agents/${ns}/${aid}/circuit`);
  }

  agentRecordFailure(
    agentId: string,
    opts: { threshold?: number; cooldown_ms?: number } = {},
    namespace?: string
  ): Promise<Record<string, unknown>> {
    const ns = encodeURIComponent(namespace ?? this.namespace);
    const aid = encodeURIComponent(agentId);
    return this.request("POST", `/admin/v1/agents/${ns}/${aid}/health/failure`, opts);
  }

  agentRecordSuccess(agentId: string, namespace?: string): Promise<Record<string, unknown>> {
    const ns = encodeURIComponent(namespace ?? this.namespace);
    const aid = encodeURIComponent(agentId);
    return this.request("POST", `/admin/v1/agents/${ns}/${aid}/health/success`, {});
  }

  agentResetCircuit(agentId: string, namespace?: string): Promise<Record<string, unknown>> {
    const ns = encodeURIComponent(namespace ?? this.namespace);
    const aid = encodeURIComponent(agentId);
    return this.request("POST", `/admin/v1/agents/${ns}/${aid}/circuit/reset`, {});
  }

  // --- Outbound Webhooks, Stream Snapshots & Canary Routing ---

  createWebhook(opts: {
    id?: string;
    source_stream: string;
    target_url: string;
    event_type_filter?: string;
    signing_secret?: string;
    max_retries?: number;
    namespace?: string;
  }): Promise<Record<string, unknown>> {
    return this.request("POST", "/admin/v1/webhooks", {
      namespace: opts.namespace ?? this.namespace,
      ...opts,
    });
  }

  listWebhooks(): Promise<Record<string, unknown>> {
    return this.request("GET", "/admin/v1/webhooks");
  }

  deleteWebhook(webhookId: string): Promise<Record<string, unknown>> {
    return this.request("DELETE", `/admin/v1/webhooks/${encodeURIComponent(webhookId)}`);
  }

  async exportSnapshot(stream: string, namespace?: string): Promise<string> {
    const ns = encodeURIComponent(namespace ?? this.namespace);
    const st = encodeURIComponent(stream);
    const res = await fetch(`${this.baseUrl}/admin/v1/streams/${ns}/${st}/snapshot`, {
      headers: this.headers(),
    });
    if (!res.ok) {
      throw new Error(`Chaski HTTP ${res.status}: ${await res.text()}`);
    }
    return res.text();
  }

  async restoreSnapshot(
    stream: string,
    ndjson: string,
    namespace?: string
  ): Promise<Record<string, unknown>> {
    const ns = encodeURIComponent(namespace ?? this.namespace);
    const st = encodeURIComponent(stream);
    const res = await fetch(`${this.baseUrl}/admin/v1/streams/${ns}/${st}/restore`, {
      method: "POST",
      headers: { ...this.headers(), "Content-Type": "application/x-ndjson" },
      body: ndjson,
    });
    if (!res.ok) {
      throw new Error(`Chaski HTTP ${res.status}: ${await res.text()}`);
    }
    return (await res.json()) as Record<string, unknown>;
  }

  setCanaryPolicy(opts: {
    capability: string;
    version_weights: Record<string, number>;
    namespace?: string;
  }): Promise<Record<string, unknown>> {
    return this.request("POST", "/admin/v1/agents/canary", {
      namespace: opts.namespace ?? this.namespace,
      ...opts,
    });
  }

  listCanaryPolicies(): Promise<Record<string, unknown>> {
    return this.request("GET", "/admin/v1/agents/canary");
  }

  deleteCanaryPolicy(capability: string, namespace?: string): Promise<Record<string, unknown>> {
    const ns = encodeURIComponent(namespace ?? this.namespace);
    const cap = encodeURIComponent(capability);
    return this.request("DELETE", `/admin/v1/agents/canary/${ns}/${cap}`);
  }

  // --- DAG Workflow Orchestrator (v1.3.0) ---

  startDag(opts: {
    id?: string;
    name: string;
    nodes: Array<{
      id: string;
      action: string;
      depends_on?: string[];
      payload?: unknown;
    }>;
    correlation_id?: string;
    namespace?: string;
  }): Promise<Record<string, unknown>> {
    return this.request("POST", "/admin/v1/dags", {
      namespace: opts.namespace ?? this.namespace,
      ...opts,
    });
  }

  listDags(): Promise<Record<string, unknown>> {
    return this.request("GET", "/admin/v1/dags");
  }

  getDag(dagId: string): Promise<Record<string, unknown>> {
    return this.request("GET", `/admin/v1/dags/${encodeURIComponent(dagId)}`);
  }

  startDagNode(dagId: string, nodeId: string): Promise<Record<string, unknown>> {
    return this.request(
      "POST",
      `/admin/v1/dags/${encodeURIComponent(dagId)}/nodes/${encodeURIComponent(nodeId)}/start`
    );
  }

  completeDagNode(
    dagId: string,
    nodeId: string,
    output: unknown = null
  ): Promise<Record<string, unknown>> {
    return this.request(
      "POST",
      `/admin/v1/dags/${encodeURIComponent(dagId)}/nodes/${encodeURIComponent(nodeId)}/complete`,
      { output }
    );
  }

  failDagNode(
    dagId: string,
    nodeId: string,
    reason = "node failed"
  ): Promise<Record<string, unknown>> {
    return this.request(
      "POST",
      `/admin/v1/dags/${encodeURIComponent(dagId)}/nodes/${encodeURIComponent(nodeId)}/fail`,
      { reason }
    );
  }

  // --- Versioned Agent Prompt Registry (v1.3.0) ---

  registerPrompt(opts: {
    name: string;
    template: string;
    model_hint?: string;
    alias?: string;
    metadata?: Record<string, unknown>;
    namespace?: string;
  }): Promise<Record<string, unknown>> {
    return this.request("POST", "/admin/v1/prompts", {
      namespace: opts.namespace ?? this.namespace,
      ...opts,
    });
  }

  listPrompts(namespace?: string): Promise<Record<string, unknown>> {
    const ns = encodeURIComponent(namespace ?? this.namespace);
    return this.request("GET", `/admin/v1/prompts?namespace=${ns}`);
  }

  resolvePrompt(
    name: string,
    ref = "latest",
    namespace?: string
  ): Promise<Record<string, unknown>> {
    const nm = encodeURIComponent(name);
    const ns = encodeURIComponent(namespace ?? this.namespace);
    const rf = encodeURIComponent(ref);
    return this.request("GET", `/admin/v1/prompts/${nm}?namespace=${ns}&ref=${rf}`);
  }

  setPromptAlias(
    name: string,
    alias: string,
    version: number,
    namespace?: string
  ): Promise<Record<string, unknown>> {
    const nm = encodeURIComponent(name);
    const al = encodeURIComponent(alias);
    return this.request("PUT", `/admin/v1/prompts/${nm}/aliases/${al}`, {
      namespace: namespace ?? this.namespace,
      version,
    });
  }

  renderPrompt(
    name: string,
    variables: Record<string, string>,
    opts?: { ref?: string; strict?: boolean; namespace?: string }
  ): Promise<Record<string, unknown>> {
    const nm = encodeURIComponent(name);
    return this.request("POST", `/admin/v1/prompts/${nm}/render`, {
      namespace: opts?.namespace ?? this.namespace,
      ref: opts?.ref ?? "latest",
      variables,
      strict: opts?.strict ?? true,
    });
  }

  // --- AsyncAPI 3.0 & LLMAPI Discovery (v1.3.0) ---

  exportAsyncApi(opts?: {
    namespace?: string;
    includeSystem?: boolean;
  }): Promise<Record<string, unknown>> {
    const ns = encodeURIComponent(opts?.namespace ?? this.namespace);
    const inc = opts?.includeSystem ? "true" : "false";
    return this.request("GET", `/asyncapi.json?namespace=${ns}&include_system=${inc}`);
  }

  importAsyncApi(
    spec: Record<string, unknown>,
    namespace?: string
  ): Promise<Record<string, unknown>> {
    const ns = encodeURIComponent(namespace ?? this.namespace);
    return this.request("POST", `/v1/asyncapi/import?namespace=${ns}`, spec);
  }

  getLlmApi(namespace?: string): Promise<Record<string, unknown>> {
    const ns = encodeURIComponent(namespace ?? this.namespace);
    return this.request("GET", `/llmapi.json?namespace=${ns}`);
  }

  async getLlmsTxt(opts?: { full?: boolean; namespace?: string }): Promise<string> {
    const ns = encodeURIComponent(opts?.namespace ?? this.namespace);
    const path = opts?.full ? "/llms-full.txt" : "/llms.txt";
    const res = await fetch(`${this.baseUrl}${path}?namespace=${ns}`, {
      headers: this.headers(),
    });
    if (!res.ok) {
      throw new Error(`Chaski HTTP ${res.status}: ${await res.text()}`);
    }
    return res.text();
  }

  // --- SSRF Egress Firewall & Data-Plane Guardrails (v1.3.0) ---

  getEgressPolicy(): Promise<Record<string, unknown>> {
    return this.request("GET", "/admin/v1/auth/egress");
  }

  setEgressPolicy(policy: Record<string, unknown>): Promise<Record<string, unknown>> {
    return this.request("PUT", "/admin/v1/auth/egress", policy);
  }

  checkEgressUrl(url: string): Promise<Record<string, unknown>> {
    return this.request("POST", "/admin/v1/auth/egress/check", { url });
  }

  getGuardrails(): Promise<Record<string, unknown>> {
    return this.request("GET", "/admin/v1/auth/guardrails");
  }

  setGuardrails(policy: Record<string, unknown>): Promise<Record<string, unknown>> {
    return this.request("PUT", "/admin/v1/auth/guardrails", policy);
  }

  scanGuardrails(text: string): Promise<Record<string, unknown>> {
    return this.request("POST", "/admin/v1/auth/guardrails/scan", { text });
  }
}
