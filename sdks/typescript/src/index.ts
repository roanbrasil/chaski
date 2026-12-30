/**
 * Zero-dependency TypeScript / Node 20+ SDK for the Chaski AI Agent Event Broker.
 */

export interface ChaskiClientOptions {
  /**
   * Address of the broker. For a cluster, pass the addresses of all members: the client goes to
   * another member when one fails, and to the leader when a member names it.
   */
  baseUrl?: string | string[];
  apiKey?: string;
  agentId?: string;
  namespace?: string;
  /**
   * How long reads and publications are tried again. Default 30000 with several addresses, 0 with
   * one. A publication keeps its event ID, so the broker stores it once. Other changes are tried
   * again only if they were never sent. After an error, the next call uses the other member.
   */
  retryMs?: number;
  /** Time limit of one attempt. Default 15000 with several addresses, none with one. */
  timeoutMs?: number;
}

export interface PublishOptions {
  namespace?: string;
  /** The broker stores an ID once per stream. The client makes a new one if it is missing. */
  id?: string;
  partitionKey?: string;
  taskId?: string;
  correlationId?: string;
  causationId?: string;
  source?: string;
}

export interface EventPage {
  events: Record<string, unknown>[];
  /** Pass it back as `cursor`. It stays valid after the last page, for events published later. */
  next_cursor: string;
  /** A page can be empty and still have more after it, when its events have expired. */
  has_more: boolean;
}

export class ChaskiError extends Error {
  constructor(
    public readonly status: number,
    public readonly body: string,
    /** Address of the leader, if the member that refused the call named it. */
    public readonly leader?: string
  ) {
    super(`HTTP ${status}: ${body}`);
    this.name = "ChaskiError";
  }
}

/** Answers after which the same publication can succeed, on this member or on another one. */
const BUSY = [429, 502, 503, 504];

function withoutSlash(url: string): string {
  while (url.endsWith("/")) url = url.slice(0, -1);
  return url;
}

/** Whether a failed `fetch` never reached the server. Browsers do not tell. */
function neverSent(error: unknown): boolean {
  const cause = (error as { cause?: { code?: string } } | undefined)?.cause;
  return ["ECONNREFUSED", "ENOTFOUND", "EAI_AGAIN"].includes(cause?.code ?? "");
}

/** A random UUID. `crypto.randomUUID` is missing in browsers on pages without HTTPS. */
function newId(): string {
  const b = crypto.getRandomValues(new Uint8Array(16));
  b[6] = (b[6] & 0x0f) | 0x40;
  b[8] = (b[8] & 0x3f) | 0x80;
  const hex = Array.from(b, (x) => x.toString(16).padStart(2, "0")).join("");
  return hex.replace(/^(.{8})(.{4})(.{4})(.{4})/, "$1-$2-$3-$4-");
}

/** `publish` failed. The event may be stored even so, for example if only the answer was lost. */
export type PublishError = Error & {
  /** To try again, publish the same event with this `id`. The broker then stores it once. */
  eventId: string;
};

export class ChaskiClient {
  private readonly addresses: string[];
  private current = 0;
  private readonly retryMs: number;
  private readonly timeoutMs?: number;
  private readonly apiKey?: string;
  private readonly agentId: string;
  private readonly namespace: string;

  constructor(opts: ChaskiClientOptions = {}) {
    this.addresses = [opts.baseUrl ?? "http://127.0.0.1:8080"].flat().map(withoutSlash);
    if (this.addresses.length === 0) throw new Error("at least one address is required");
    const several = this.addresses.length > 1;
    this.retryMs = opts.retryMs ?? (several ? 30_000 : 0);
    this.timeoutMs = opts.timeoutMs ?? (several ? 15_000 : undefined);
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

  /** The member that the next call goes to. */
  private get baseUrl(): string {
    return this.addresses[this.current];
  }

  /**
   * Leaves a member: goes to the leader if it is one of the addresses, else to the next one. Only
   * listed addresses are used, because every call carries the API key.
   */
  private move(used: number, leader?: string): void {
    const at = leader ? this.addresses.indexOf(withoutSlash(leader)) : -1;
    if (at >= 0) {
      this.current = at;
    } else if (this.current === used) {
      // Else a call at the same time has moved on already.
      this.current = (used + 1) % this.addresses.length;
    }
  }

  /** Sends a call. `repeatable` says that doing it twice changes nothing more. */
  private async request<T>(
    method: string,
    path: string,
    body?: unknown,
    extraHeaders?: Record<string, string>,
    repeatable = method === "GET"
  ): Promise<T> {
    const deadline = Date.now() + this.retryMs;
    let pause = 100;
    for (let tries = 1; ; tries++) {
      let again: boolean;
      let failure: unknown;
      const used = this.current;
      try {
        return await this.send<T>(method, this.addresses[used] + path, body, extraHeaders);
      } catch (error) {
        failure = error;
        if (error instanceof ChaskiError) {
          again = repeatable && BUSY.includes(error.status);
          if (error.status === 429) {
            tries = this.addresses.length; // Every member would pass it to this one.
          } else if (BUSY.includes(error.status)) {
            this.move(used, error.leader);
          }
        } else if (error instanceof SyntaxError) {
          throw error;
        } else {
          again = repeatable || neverSent(error);
          this.move(used);
        }
      }
      let wait = 0;
      if (tries % this.addresses.length === 0) {
        wait = pause * (0.5 + Math.random() / 2);
        pause = Math.min(pause * 2, 2000);
      }
      if (!again || Date.now() + wait >= deadline) throw failure;
      await new Promise((resolve) => setTimeout(resolve, wait));
    }
  }

  private async send<T>(
    method: string,
    url: string,
    body?: unknown,
    extraHeaders?: Record<string, string>
  ): Promise<T> {
    const headers: Record<string, string> = { Accept: "application/json" };
    if (this.apiKey) headers["Authorization"] = `Bearer ${this.apiKey}`;
    if (this.agentId) headers["X-Chaski-Agent-Id"] = this.agentId;
    if (this.namespace) headers["X-Chaski-Namespace"] = this.namespace;
    if (body !== undefined) headers["Content-Type"] = "application/json";
    if (extraHeaders) Object.assign(headers, extraHeaders);

    const res = await fetch(url, {
      method,
      headers,
      body: body !== undefined ? JSON.stringify(body) : undefined,
      signal: this.timeoutMs === undefined ? undefined : AbortSignal.timeout(this.timeoutMs),
    });
    const text = await res.text();
    if (!res.ok) {
      throw new ChaskiError(res.status, text, res.headers.get("chaski-leader") ?? undefined);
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

  /** Publishes one event. Every error is a `PublishError` and has the ID of the event. */
  async publish(
    stream: string,
    eventType: string,
    payload: unknown,
    opts: PublishOptions = {}
  ): Promise<{ message_id: string; partition: number; sequence: number; deduplicated: boolean }> {
    const ns = encodeURIComponent(opts.namespace ?? this.namespace);
    const st = encodeURIComponent(stream);
    const id = opts.id || newId();
    const event = {
      id,
      type: eventType,
      source: opts.source ?? `agent://${this.agentId || "ts-sdk"}`,
      partition_key: opts.partitionKey ?? "",
      task_id: opts.taskId ?? "",
      correlation_id: opts.correlationId ?? "",
      causation_id: opts.causationId ?? "",
      payload,
    };
    try {
      return await this.request("POST", `/v1/namespaces/${ns}/streams/${st}/events`, event, undefined, true);
    } catch (error) {
      throw Object.assign(error instanceof Error ? error : new Error(String(error)), { eventId: id });
    }
  }

  /** Returns one page of at most 500 events. Use `iterEvents` to read a whole stream. */
  readEvents(
    stream: string,
    opts: { namespace?: string; cursor?: string; fromSequence?: number; limit?: number } = {}
  ): Promise<EventPage> {
    const ns = encodeURIComponent(opts.namespace ?? this.namespace);
    const st = encodeURIComponent(stream);
    const query = new URLSearchParams({ limit: String(opts.limit ?? 100) });
    if (opts.cursor !== undefined) query.set("cursor", opts.cursor);
    if (opts.fromSequence !== undefined) query.set("from_sequence", String(opts.fromSequence));
    return this.request("GET", `/v1/namespaces/${ns}/streams/${st}/events?${query}`);
  }

  /** Yields every stored event of a stream once, those of a partition in log order. */
  async *iterEvents(
    stream: string,
    opts: { namespace?: string; cursor?: string; pageSize?: number } = {}
  ): AsyncGenerator<Record<string, unknown>> {
    let cursor = opts.cursor;
    for (;;) {
      const page = await this.readEvents(stream, {
        namespace: opts.namespace,
        cursor,
        limit: opts.pageSize ?? 500,
      });
      if (page.next_cursor === undefined) {
        throw new Error("this broker is too old to page through events; upgrade it");
      }
      yield* page.events;
      if (!page.has_more) return;
      cursor = page.next_cursor;
    }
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

  /** Sends a message to an agent and returns the task. */
  async a2aSendMessage(skill: string, text: string): Promise<Record<string, unknown>> {
    const sent = await this.request<Record<string, unknown>>("POST", "/a2a/v1/message:send", {
      skill,
      namespace: this.namespace,
      message: { role: "ROLE_USER", parts: [{ text }] },
    });
    // Brokers before A2A 1.0 return the task alone.
    return (sent.task as Record<string, unknown> | undefined) ?? sent;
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

  // --- DAG Workflow Orchestrator ---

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

  // --- Versioned Agent Prompt Registry ---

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

  // --- AsyncAPI 3.0 & LLMAPI Discovery ---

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

  // --- SSRF Egress Firewall & Data-Plane Guardrails ---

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

  // --- ChaskiDB (Embedded Hybrid Vector HNSW + BM25 + Temporal GraphRAG) ---

  dbUpsertNode(opts: {
    id: string;
    kind?: string;
    label?: string;
    content?: string;
    embedding?: number[];
    properties?: Record<string, unknown>;
    namespace?: string;
  }): Promise<Record<string, unknown>> {
    return this.request("POST", "/v1/db/nodes", {
      namespace: opts.namespace ?? this.namespace,
      kind: opts.kind ?? "Entity",
      label: opts.label ?? opts.id,
      content: opts.content ?? "",
      properties: opts.properties ?? {},
      ...opts,
    });
  }

  dbGetNode(nodeId: string, namespace?: string): Promise<Record<string, unknown>> {
    const nid = encodeURIComponent(nodeId);
    const ns = encodeURIComponent(namespace ?? this.namespace);
    return this.request("GET", `/v1/db/nodes/${nid}?namespace=${ns}`);
  }

  dbUpsertEdge(opts: {
    from_id: string;
    to_id: string;
    relation: string;
    weight?: number;
    properties?: Record<string, unknown>;
    namespace?: string;
  }): Promise<Record<string, unknown>> {
    return this.request("POST", "/v1/db/edges", {
      namespace: opts.namespace ?? this.namespace,
      weight: opts.weight ?? 1.0,
      properties: opts.properties ?? {},
      ...opts,
    });
  }

  dbIngestDocument(opts: {
    id?: string;
    title: string;
    text: string;
    chunk_size?: number;
    chunk_overlap?: number;
    properties?: Record<string, unknown>;
    namespace?: string;
  }): Promise<Record<string, unknown>> {
    return this.request("POST", "/v1/db/documents", {
      namespace: opts.namespace ?? this.namespace,
      ...opts,
    });
  }

  dbSearch(opts: {
    query: string;
    top_k?: number;
    kind?: string;
    filters?: Record<string, unknown>[];
    mmr_lambda?: number;
    namespace?: string;
  }): Promise<Record<string, unknown>> {
    return this.request("POST", "/v1/db/search", {
      namespace: opts.namespace ?? this.namespace,
      ...opts,
    });
  }

  dbRag(opts: {
    query: string;
    top_k?: number;
    max_hops?: number;
    use_ppr?: boolean;
    mmr_lambda?: number;
    max_tokens?: number;
    namespace?: string;
  }): Promise<Record<string, unknown>> {
    return this.request("POST", "/v1/db/rag", {
      namespace: opts.namespace ?? this.namespace,
      ...opts,
    });
  }

  dbStats(): Promise<Record<string, unknown>> {
    return this.request("GET", "/v1/db/stats");
  }

  // --- Chaski Connect, EIP Patterns & Agentic Patterns ---

  createConnector(config: Record<string, unknown>): Promise<Record<string, unknown>> {
    return this.request("POST", "/admin/v1/connectors", {
      namespace: this.namespace,
      ...config,
    });
  }

  listConnectors(): Promise<Record<string, unknown>> {
    return this.request("GET", "/admin/v1/connectors");
  }

  flushConnector(connectorId: string): Promise<Record<string, unknown>> {
    return this.request("POST", `/admin/v1/connectors/${encodeURIComponent(connectorId)}/flush`, {});
  }

  createWireTap(opts: {
    id?: string;
    source_stream: string;
    tap_stream: string;
    sample_rate?: number;
    namespace?: string;
  }): Promise<Record<string, unknown>> {
    return this.request("POST", "/admin/v1/wiretaps", {
      namespace: opts.namespace ?? this.namespace,
      ...opts,
    });
  }

  createSplitter(opts: {
    id?: string;
    source_stream: string;
    target_stream: string;
    array_field: string;
    namespace?: string;
  }): Promise<Record<string, unknown>> {
    return this.request("POST", "/admin/v1/splitters", {
      namespace: opts.namespace ?? this.namespace,
      ...opts,
    });
  }

  priorityEnqueue(
    queue: string,
    opts: { id?: string; priority?: number; aging_interval_secs?: number; payload: unknown }
  ): Promise<Record<string, unknown>> {
    return this.request("POST", `/v1/priority/${encodeURIComponent(queue)}/enqueue`, opts);
  }

  priorityDequeue(queue: string, limit = 1): Promise<Record<string, unknown>> {
    return this.request("POST", `/v1/priority/${encodeURIComponent(queue)}/dequeue`, { limit });
  }

  createGoal(opts: {
    id?: string;
    objective: string;
    target_id?: string;
    deadline_ms?: number;
    on_breach?: "emit_replan" | "escalate_hitl";
    namespace?: string;
  }): Promise<Record<string, unknown>> {
    return this.request("POST", "/admin/v1/goals", {
      namespace: opts.namespace ?? this.namespace,
      ...opts,
    });
  }

  sweepGoals(nowOverrideNs?: number): Promise<Record<string, unknown>> {
    return this.request(
      "POST",
      "/admin/v1/goals/sweep",
      nowOverrideNs !== undefined ? { now_override_ns: nowOverrideNs } : {}
    );
  }

  submitFeedback(opts: {
    rating: number;
    lesson: string;
    agent_id?: string;
    prompt_ref?: string;
    tags?: string[];
    store_in_chaskidb?: boolean;
    namespace?: string;
  }): Promise<Record<string, unknown>> {
    return this.request("POST", "/v1/feedback", {
      namespace: opts.namespace ?? this.namespace,
      ...opts,
    });
  }

  setReasoningPolicy(policy: Record<string, unknown>): Promise<Record<string, unknown>> {
    return this.request("PUT", "/admin/v1/ai/reasoning-policy", policy);
  }

  applyReasoningPolicy(opts: {
    messages: Record<string, unknown>[];
    candidate_output?: Record<string, unknown>;
  }): Promise<Record<string, unknown>> {
    return this.request("POST", "/admin/v1/ai/reasoning-policy/apply", opts);
  }

  // --- Advanced Security & Governance (AGENTS.md, AgBOM, Provenance, Privacy, Tool Sandbox) ---

  getAgBom(agentId?: string): Promise<Record<string, unknown>> {
    if (agentId) {
      return this.request("GET", `/admin/v1/agents/${encodeURIComponent(agentId)}/agbom`);
    }
    return this.request("GET", "/agbom.json");
  }

  registerProvenanceKey(agentId: string, publicKeyB64: string): Promise<Record<string, unknown>> {
    return this.request("POST", "/admin/v1/auth/provenance/keys", {
      agent_id: agentId,
      public_key_b64: publicKeyB64,
    });
  }

  setProvenancePolicy(requireSigned: boolean): Promise<Record<string, unknown>> {
    return this.request("PUT", "/admin/v1/auth/provenance/policy", {
      require_signed: requireSigned,
    });
  }

  encryptPii(
    subjectId: string,
    piiFields: string[],
    payload: Record<string, unknown>
  ): Promise<Record<string, unknown>> {
    return this.request("POST", "/v1/privacy/encrypt", {
      subject_id: subjectId,
      pii_fields: piiFields,
      payload,
    });
  }

  decryptPii(payload: Record<string, unknown>): Promise<Record<string, unknown>> {
    return this.request("POST", "/v1/privacy/decrypt", { payload });
  }

  shredSubjectKey(subjectId: string): Promise<Record<string, unknown>> {
    return this.request("DELETE", `/v1/privacy/subjects/${encodeURIComponent(subjectId)}/keys`);
  }

  upsertSandboxPolicy(policy: Record<string, unknown>): Promise<Record<string, unknown>> {
    return this.request("POST", "/admin/v1/auth/sandbox/policies", policy);
  }

  evaluateSandboxTool(req: Record<string, unknown>): Promise<Record<string, unknown>> {
    return this.request("POST", "/admin/v1/auth/sandbox/evaluate", req);
  }

  // --- Agentic Commerce Broker (Mandates, Co-Signed Agreements & Evidence Bundles) ---

  verifyCommerceMandate(mandate: Record<string, unknown>): Promise<Record<string, unknown>> {
    return this.request("POST", "/v1/commerce/mandates/verify", { mandate });
  }

  verifyCommerceAgreement(opts: {
    mandate: Record<string, unknown>;
    agreement: Record<string, unknown>;
    buyer_public_key_b64: string;
    seller_public_key_b64: string;
  }): Promise<Record<string, unknown>> {
    return this.request("POST", "/v1/commerce/agreements/verify", opts);
  }

  buildCommerceEvidence(opts: {
    mandate: Record<string, unknown>;
    agreement: Record<string, unknown>;
    buyer_public_key_b64: string;
    seller_public_key_b64: string;
    rail_receipt: Record<string, unknown>;
  }): Promise<Record<string, unknown>> {
    return this.request("POST", "/v1/commerce/evidence/build", opts);
  }

  verifyCommerceEvidence(opts: {
    bundle: Record<string, unknown>;
    buyer_public_key_b64: string;
    seller_public_key_b64: string;
  }): Promise<Record<string, unknown>> {
    return this.request("POST", "/v1/commerce/evidence/verify", opts);
  }

  // --- P2 AI-Native Governance (Semantic Cache Invalidation, Drift, Idempotency, Context, Storm) ---

  semanticCacheInsert(entry: Record<string, unknown>): Promise<Record<string, unknown>> {
    return this.request("POST", "/v1/ai/cache/entries", entry);
  }

  semanticCacheLookup(opts: {
    query: string;
    query_embedding: number[];
    namespace?: string;
    embedding_model?: string;
  }): Promise<Record<string, unknown>> {
    return this.request("POST", "/v1/ai/cache/lookup", {
      namespace: opts.namespace ?? this.namespace,
      query: opts.query,
      query_embedding: opts.query_embedding,
      embedding_model: opts.embedding_model,
    });
  }

  semanticCacheEvent(event: Record<string, unknown>): Promise<Record<string, unknown>> {
    return this.request("POST", "/v1/ai/cache/events", event);
  }

  semanticCacheStats(): Promise<Record<string, unknown>> {
    return this.request("GET", "/v1/ai/cache/stats");
  }

  semanticCacheDecisions(): Promise<Record<string, unknown>> {
    return this.request("GET", "/v1/ai/cache/decisions");
  }

  semanticDriftRegisterContract(contract: Record<string, unknown>): Promise<Record<string, unknown>> {
    return this.request("POST", "/v1/schemas/drift/contracts", contract);
  }

  semanticDriftListContracts(subject: string): Promise<Record<string, unknown>> {
    return this.request("GET", `/v1/schemas/drift/contracts/${encodeURIComponent(subject)}`);
  }

  semanticDriftObserve(subject: string, payload: Record<string, unknown>): Promise<Record<string, unknown>> {
    return this.request("POST", "/v1/schemas/drift/observe", { subject, payload });
  }

  semanticDriftStats(): Promise<Record<string, unknown>> {
    return this.request("GET", "/v1/schemas/drift/stats");
  }

  semanticIdempotencyEvaluate(candidate: Record<string, unknown>): Promise<Record<string, unknown>> {
    return this.request("POST", "/v1/events/idempotency/evaluate", candidate);
  }

  semanticIdempotencyRecords(namespace?: string): Promise<Record<string, unknown>> {
    const ns = encodeURIComponent(namespace ?? this.namespace);
    return this.request("GET", `/v1/events/idempotency/records?namespace=${ns}`);
  }

  semanticIdempotencyStats(): Promise<Record<string, unknown>> {
    return this.request("GET", "/v1/events/idempotency/stats");
  }

  selectMinimumContext(req: Record<string, unknown>): Promise<Record<string, unknown>> {
    return this.request("POST", "/v1/context/select", req);
  }

  contextSelectorStats(): Promise<Record<string, unknown>> {
    return this.request("GET", "/v1/context/selector/stats");
  }

  stormGuardCheck(step: Record<string, unknown>): Promise<Record<string, unknown>> {
    return this.request("POST", "/v1/events/storm/check", step);
  }

  stormGuardStats(): Promise<Record<string, unknown>> {
    return this.request("GET", "/v1/events/storm/stats");
  }

  guardedPublish(req: Record<string, unknown>): Promise<Record<string, unknown>> {
    return this.request("POST", "/v1/events/guarded-publish", req);
  }
}
