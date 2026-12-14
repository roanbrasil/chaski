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
}
