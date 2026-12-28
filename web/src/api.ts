export interface OverviewData {
  status: string;
  version: string;
  uptime_secs: number;
  total_streams: number;
  retention_max_age_ms?: number;
  retention_max_bytes?: number;
  compaction_enabled?: boolean;
  total_messages: number;
  total_bytes: number;
  total_subjects: number;
  namespaces: string[];
}

export interface StreamInfo {
  namespace: string;
  name: string;
  partitions: number;
  schemaless: boolean;
  total_messages: number;
  total_bytes: number;
  created_at_ns: number;
}

export interface StreamEvent {
  delivery_id: string;
  namespace: string;
  stream: string;
  partition: number;
  sequence: number;
  delivery_attempt: number;
  id: string;
  type: string;
  source: string;
  partition_key: string;
  schema_id: number;
  task_id: string;
  correlation_id: string;
  causation_id: string;
  capability: string;
  hop_count: number;
  time_ns: number;
  headers?: Record<string, string>;
  pii_fields?: string[];
  payload: unknown;
}

export interface ConsumerGroupInfo {
  namespace: string;
  stream: string;
  group: string;
  lag_by_partition: Record<string, number>;
  end_offsets: Record<string, number>;
  committed_offsets: Record<string, number>;
  in_flight_count: number;
}

export interface SchemaVersionDetail {
  subject: string;
  version: number;
  id: number;
  schemaType: "JSON" | "AVRO" | "PROTOBUF";
  schema: string;
  metadata?: {
    owner?: string;
    description?: string;
    deprecated?: boolean;
    tags?: string[];
    pii_fields?: string[];
  };
}

export interface AgentCard {
  agent_id: string;
  namespace: string;
  name: string;
  version: string;
  model: string;
  capabilities: { name: string; description: string }[];
  max_concurrency: number;
  in_flight: number;
  healthy?: boolean;
}

export interface TaskRecord {
  task_id: string;
  parent_task_id?: string | null;
  namespace: string;
  capability: string;
  assigned_agent_id?: string | null;
  state: string;
  input: unknown;
  result?: unknown;
  error?: string | null;
  children: string[];
  steering_signals: { signal_id: string; kind: string; payload: unknown; sender: string }[];
}

export interface ApprovalRequest {
  approval_id: string;
  task_id: string;
  namespace: string;
  action: string;
  args_sha256: string;
  reason: string;
  args: unknown;
  status: string;
  decided_by?: string | null;
  comment?: string | null;
  late_decisions: string[];
}

export interface ModelRates {
  input_per_1m_usd_micros: number;
  output_per_1m_usd_micros: number;
}

export interface AiGatewayStats {
  total_calls: number;
  cache_hits: number;
  total_tokens: number;
  total_cost_usd_micros: number;
  providers: { name: string; models: string[]; circuit: string; consecutive_failures: number }[];
  recent_audits: {
    call_id: string;
    agent_id: string;
    task_id: string;
    model: string;
    served_model: string;
    provider: string;
    latency_ms: number;
    usage: { prompt_tokens: number; completion_tokens: number; total_tokens: number };
    cost_usd_micros: number;
    cache_hit: boolean;
    guardrail_notes: string[];
  }[];
}

export interface VirtualKeyRecord {
  key_prefix: string;
  agent_id: string;
  namespace: string;
  max_cost_usd_micros: number;
  spent_cost_usd_micros: number;
  rpm_limit: number;
  active: boolean;
}

async function reqJson<T>(url: string, init?: RequestInit): Promise<T> {
  const res = await fetch(url, init);
  const data = await res.json().catch(() => ({}));
  if (!res.ok) {
    throw new Error(data.error || data.message || `HTTP ${res.status}`);
  }
  return data as T;
}

export const api = {
  overview: () => reqJson<OverviewData>("/admin/v1/overview"),
  listStreams: (ns = "") =>
    reqJson<StreamInfo[]>(`/admin/v1/streams${ns ? `?namespace=${encodeURIComponent(ns)}` : ""}`),
  createStream: (body: {
    namespace: string;
    name: string;
    partitions: number;
    schemaless: boolean;
    compaction_enabled: boolean;
    retention_max_age_ms?: number;
    retention_max_bytes?: number;
    sync_on_publish?: boolean;
  }) =>
    reqJson<StreamInfo>("/admin/v1/streams", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  deleteStream: (ns: string, name: string) =>
    reqJson<{ deleted: boolean }>(
      `/admin/v1/streams/${encodeURIComponent(ns)}/${encodeURIComponent(name)}`,
      { method: "DELETE" }
    ),
  compactStream: (ns: string, name: string) =>
    reqJson<{ records_removed: number; bytes_reclaimed: number }>(
      `/admin/v1/streams/${encodeURIComponent(ns)}/${encodeURIComponent(name)}/compact`,
      { method: "POST" }
    ),
  listConsumers: (ns: string, name: string) =>
    reqJson<{ groups: ConsumerGroupInfo[] }>(
      `/admin/v1/streams/${encodeURIComponent(ns)}/${encodeURIComponent(name)}/consumers`
    ),
  listEvents: (ns: string, stream: string, fromSeq = 1, limit = 150) =>
    reqJson<{ events: StreamEvent[] }>(
      `/v1/namespaces/${encodeURIComponent(ns)}/streams/${encodeURIComponent(stream)}/events?from_sequence=${fromSeq}&limit=${limit}`
    ),
  publishEvent: (
    ns: string,
    stream: string,
    body: {
      type: string;
      source: string;
      partition_key: string;
      task_id: string;
      correlation_id: string;
      payload: unknown;
    }
  ) =>
    reqJson<{ message_id: string; partition: number; sequence: number; deduplicated: boolean }>(
      `/v1/namespaces/${encodeURIComponent(ns)}/streams/${encodeURIComponent(stream)}/events`,
      {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      }
    ),
  listSubjects: () => reqJson<string[]>("/subjects"),
  listVersions: (subject: string) =>
    reqJson<number[]>(`/subjects/${encodeURIComponent(subject)}/versions`),
  getVersion: (subject: string, version: number | "latest") =>
    reqJson<SchemaVersionDetail>(
      `/subjects/${encodeURIComponent(subject)}/versions/${version}`
    ),
  registerSchema: (
    subject: string,
    body: {
      schemaType: string;
      schema: string;
      metadata?: { owner?: string; description?: string };
    }
  ) =>
    reqJson<{ id: number }>(`/subjects/${encodeURIComponent(subject)}/versions`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  getSubjectConfig: (subject: string) =>
    reqJson<{ compatibilityLevel: string }>(`/config/${encodeURIComponent(subject)}`),
  setSubjectConfig: (subject: string, compatibility: string) =>
    reqJson<{ compatibility: string }>(`/config/${encodeURIComponent(subject)}`, {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ compatibility }),
    }),
  checkCompat: (subject: string, schemaType: string, schema: string) =>
    reqJson<{ is_compatible: boolean; messages: string[] }>(
      `/compatibility/subjects/${encodeURIComponent(subject)}/versions/latest`,
      {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ schemaType, schema }),
      }
    ),
  listAgents: () => reqJson<{ agents: AgentCard[] }>("/admin/v1/agents"),
  registerAgent: (card: Partial<AgentCard>) =>
    reqJson<AgentCard>("/admin/v1/agents", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(card),
    }),
  listTasks: () => reqJson<{ tasks: TaskRecord[] }>("/admin/v1/tasks"),
  submitTask: (body: { namespace: string; capability: string; input: unknown }) =>
    reqJson<TaskRecord>("/admin/v1/tasks", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  cancelTask: (taskId: string, reason = "canceled from Web Console") =>
    reqJson<{ canceled_tasks: string[] }>(`/admin/v1/tasks/${encodeURIComponent(taskId)}/cancel`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ reason }),
    }),
  steerTask: (taskId: string, kind: string, payload: unknown) =>
    reqJson<unknown>(`/admin/v1/tasks/${encodeURIComponent(taskId)}/steer`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ kind, payload, sender: "web-console" }),
    }),
  listApprovals: () => reqJson<{ approvals: ApprovalRequest[] }>("/admin/v1/approvals"),
  resolveApproval: (
    approvalId: string,
    granted: boolean,
    expected_args_sha256: string,
    comment = ""
  ) =>
    reqJson<ApprovalRequest>(`/admin/v1/approvals/${encodeURIComponent(approvalId)}/resolve`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        granted,
        decided_by: "web-operator",
        comment,
        expected_args_sha256,
      }),
    }),
  aiPricing: () => reqJson<Record<string, ModelRates>>("/admin/v1/ai/pricing"),
  aiSetPricing: (model: string, pricing: ModelRates | null) =>
    reqJson<Record<string, ModelRates>>("/admin/v1/ai/pricing", {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ model, pricing }),
    }),
  aiStats: () => reqJson<AiGatewayStats>("/admin/v1/ai/stats"),
  aiListKeys: () => reqJson<{ keys: VirtualKeyRecord[] }>("/admin/v1/ai/keys"),
  aiCreateKey: (body: { agent_id: string; max_cost_usd_micros: number; rpm_limit: number }) =>
    reqJson<{ key: string; record: VirtualKeyRecord }>("/admin/v1/ai/keys", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  aiChat: (model: string, prompt: string, virtualKey?: string) => {
    const headers: Record<string, string> = {
      "Content-Type": "application/json",
      "X-Chaski-Agent-Id": "web-playground",
    };
    if (virtualKey) headers["Authorization"] = `Bearer ${virtualKey}`;
    return reqJson<{ choices: { message: { content: string } }[]; usage: { total_tokens: number } }>(
      "/ai/v1/chat/completions",
      {
        method: "POST",
        headers,
        body: JSON.stringify({
          model,
          temperature: 0.0,
          messages: [{ role: "user", content: prompt }],
        }),
      }
    );
  },
  causationGraph: (namespace = "", taskId = "") => {
    const params = new URLSearchParams();
    if (namespace) params.set("namespace", namespace);
    if (taskId) params.set("task_id", taskId);
    const qs = params.toString();
    return reqJson<CausationGraph>(`/admin/v1/causation${qs ? `?${qs}` : ""}`);
  },
  orphans: (namespace = "", staleMs = 60000) =>
    reqJson<OrphanReport>(
      `/admin/v1/orphans?namespace=${encodeURIComponent(namespace)}&stale_ms=${staleMs}`
    ),
  inspectDlq: (ns: string, stream: string) =>
    reqJson<{ count: number; entries: DlqEntry[] }>(
      `/admin/v1/dlq/${encodeURIComponent(ns)}/${encodeURIComponent(stream)}`
    ),
  redriveDlq: (ns: string, stream: string, group?: string) =>
    reqJson<{ redriven_count: number; target_stream: string }>(
      `/admin/v1/dlq/${encodeURIComponent(ns)}/${encodeURIComponent(stream)}/redrive`,
      {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ group: group || null }),
      }
    ),
  topology: () => reqJson<TopologyGraph>("/admin/v1/topology"),
  listSchedules: (ns = "") =>
    reqJson<{ schedules: ScheduleRecord[] }>(
      `/admin/v1/schedules${ns ? `?namespace=${encodeURIComponent(ns)}` : ""}`
    ),
  createSchedule: (body: {
    id?: string;
    namespace?: string;
    stream: string;
    event_type: string;
    cron?: string;
    interval_ms?: number;
    max_runs?: number;
    payload?: unknown;
  }) =>
    reqJson<ScheduleRecord>("/admin/v1/schedules", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  pauseSchedule: (id: string) =>
    reqJson<ScheduleRecord>(`/admin/v1/schedules/${encodeURIComponent(id)}/pause`, {
      method: "POST",
    }),
  resumeSchedule: (id: string) =>
    reqJson<ScheduleRecord>(`/admin/v1/schedules/${encodeURIComponent(id)}/resume`, {
      method: "POST",
    }),
  triggerSchedule: (id: string) =>
    reqJson<{ schedule_id: string; run_number: number; event_id: string; sequence: number }>(
      `/admin/v1/schedules/${encodeURIComponent(id)}/trigger`,
      { method: "POST" }
    ),
  deleteSchedule: (id: string) =>
    reqJson<{ deleted: boolean }>(`/admin/v1/schedules/${encodeURIComponent(id)}`, {
      method: "DELETE",
    }),
  clusterStatus: () => reqJson<ClusterStatus>("/admin/v1/cluster/status"),
  clusterElect: () => reqJson<ClusterStatus>("/admin/v1/cluster/elect", { method: "POST" }),
  aiBurstStatus: () => reqJson<BurstSnapshot>("/admin/v1/ai/burst"),
  routeSemantic: (intent: string, namespace = "default", min_similarity = 0.1) =>
    reqJson<SemanticRouteResult>("/admin/v1/agents/route/semantic", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ namespace, intent, min_similarity }),
    }),
  listContracts: () => reqJson<{ contracts: ConsumerContract[] }>("/contracts"),
  upsertMemory: (body: {
    id?: string;
    namespace?: string;
    agent_id: string;
    session_id?: string;
    content: string;
    tags?: string[];
    ttl_ms?: number;
  }) =>
    reqJson<MemoryEntry>("/admin/v1/memory", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  searchMemory: (body: {
    namespace?: string;
    agent_id?: string;
    session_id?: string;
    query: string;
    required_tags?: string[];
    top_k?: number;
    min_similarity?: number;
  }) =>
    reqJson<{ query: string; count: number; hits: MemorySearchHit[] }>("/admin/v1/memory/search", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  deleteMemory: (id: string) =>
    reqJson<{ deleted: boolean }>(`/admin/v1/memory/${encodeURIComponent(id)}`, {
      method: "DELETE",
    }),
  queryStream: (
    ns: string,
    stream: string,
    body: {
      event_type?: string;
      sender?: string;
      group_by?: string;
      limit?: number;
      filters?: { path: string; op: string; value: unknown }[];
    }
  ) =>
    reqJson<StreamQueryResult>(
      `/v1/namespaces/${encodeURIComponent(ns)}/streams/${encodeURIComponent(stream)}/query`,
      {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      }
    ),
  listPipes: () => reqJson<{ pipes: EventPipeRule[] }>("/admin/v1/pipes"),
  createPipe: (body: {
    source_stream: string;
    target_stream: string;
    event_type_filter?: string;
    override_event_type?: string;
  }) =>
    reqJson<EventPipeRule>("/admin/v1/pipes", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  deletePipe: (id: string) =>
    reqJson<{ deleted: boolean }>(`/admin/v1/pipes/${encodeURIComponent(id)}`, {
      method: "DELETE",
    }),
  listSagas: () => reqJson<{ sagas: SagaRecord[] }>("/admin/v1/sagas"),
  startSaga: (body: {
    name: string;
    steps: { name: string; action: string; compensation?: string }[];
  }) =>
    reqJson<SagaRecord>("/admin/v1/sagas", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  completeSagaStep: (id: string, step: string) =>
    reqJson<SagaRecord>(
      `/admin/v1/sagas/${encodeURIComponent(id)}/step/${encodeURIComponent(step)}/complete`,
      { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({}) }
    ),
  failSagaStep: (id: string, step: string, reason: string) =>
    reqJson<SagaRecord>(
      `/admin/v1/sagas/${encodeURIComponent(id)}/step/${encodeURIComponent(step)}/fail`,
      {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ reason }),
      }
    ),
  completeSagaCompensation: (id: string, step: string) =>
    reqJson<SagaRecord>(
      `/admin/v1/sagas/${encodeURIComponent(id)}/compensate/${encodeURIComponent(step)}/complete`,
      { method: "POST" }
    ),
  listWindows: () => reqJson<{ windows: CoalescingWindowRule[] }>("/admin/v1/windows"),
  createWindow: (body: {
    namespace?: string;
    source_stream: string;
    target_stream: string;
    max_events?: number;
    max_wait_ms?: number;
    debounce_ms?: number;
    event_type_filter?: string;
  }) =>
    reqJson<CoalescingWindowRule>("/admin/v1/windows", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  deleteWindow: (id: string) =>
    reqJson<{ deleted: boolean }>(`/admin/v1/windows/${encodeURIComponent(id)}`, {
      method: "DELETE",
    }),
  listGathers: () => reqJson<{ gathers: GatherBarrier[] }>("/admin/v1/gathers"),
  createGather: (body: {
    namespace?: string;
    correlation_id: string;
    target_stream: string;
    expected_sources: string[];
    timeout_ms?: number;
  }) =>
    reqJson<GatherBarrier>("/admin/v1/gathers", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  contributeGather: (id: string, contributor: string, payload: unknown) =>
    reqJson<GatherBarrier>(`/admin/v1/gathers/${encodeURIComponent(id)}/contribute`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ contributor, payload }),
    }),
  compileContext: (body: {
    namespace?: string;
    stream?: string;
    agent_id?: string;
    query?: string;
    max_tokens?: number;
    recent_limit?: number;
    memory_top_k?: number;
    include_tasks?: boolean;
    include_sagas?: boolean;
  }) =>
    reqJson<CompiledContextPack>("/admin/v1/context/compile", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  listReflectionPolicies: () =>
    reqJson<{ policies: ReflectionPolicy[] }>("/admin/v1/reflection/policies"),
  registerReflectionPolicy: (body: {
    namespace?: string;
    source_stream: string;
    repair_stream: string;
    max_repair_attempts?: number;
    dlq_stream?: string;
  }) =>
    reqJson<ReflectionPolicy>("/admin/v1/reflection/policies", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  deleteReflectionPolicy: (ns: string, stream: string) =>
    reqJson<{ deleted: boolean }>(
      `/admin/v1/reflection/policies/${encodeURIComponent(ns)}/${encodeURIComponent(stream)}`,
      { method: "DELETE" }
    ),
  runEvalCompare: (body: {
    namespace?: string;
    name?: string;
    baseline_stream: string;
    candidate_stream: string;
    event_type?: string;
    ignore_fields?: string[];
    min_pass_rate?: number;
  }) =>
    reqJson<EvalReport>("/admin/v1/evals/compare", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  listEvalHistory: (namespace = "default", limit = 30) =>
    reqJson<{ count: number; reports: EvalReport[] }>(
      `/admin/v1/evals/history?namespace=${encodeURIComponent(namespace)}&limit=${limit}`
    ),
  listBudgets: () => reqJson<{ budgets: BudgetSnapshot[] }>("/admin/v1/budgets"),
  upsertBudget: (body: {
    budget_id: string;
    namespace?: string;
    max_usd?: number;
    max_tokens?: number;
  }) =>
    reqJson<BudgetSnapshot>("/admin/v1/budgets", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  reserveBudget: (
    budgetId: string,
    body: {
      reservation_id?: string;
      estimated_usd?: number;
      estimated_tokens?: number;
      ttl_ms?: number;
    }
  ) =>
    reqJson<BudgetReservation>(`/admin/v1/budgets/${encodeURIComponent(budgetId)}/reserve`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  settleBudget: (
    budgetId: string,
    body: { reservation_id: string; actual_usd?: number; actual_tokens?: number }
  ) =>
    reqJson<BudgetSnapshot>(`/admin/v1/budgets/${encodeURIComponent(budgetId)}/settle`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  releaseBudget: (budgetId: string, reservation_id: string) =>
    reqJson<BudgetSnapshot>(`/admin/v1/budgets/${encodeURIComponent(budgetId)}/release`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ reservation_id }),
    }),
  listWebhooks: () => reqJson<{ webhooks: OutboundWebhookRule[] }>("/admin/v1/webhooks"),
  createWebhook: (body: {
    id?: string;
    namespace?: string;
    source_stream: string;
    target_url: string;
    event_type_filter?: string;
    signing_secret?: string;
    max_retries?: number;
  }) =>
    reqJson<OutboundWebhookRule>("/admin/v1/webhooks", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  deleteWebhook: (id: string) =>
    reqJson<{ deleted: boolean }>(`/admin/v1/webhooks/${encodeURIComponent(id)}`, {
      method: "DELETE",
    }),
  listCanaryPolicies: () => reqJson<{ policies: CanaryPolicy[] }>("/admin/v1/agents/canary"),
  setCanaryPolicy: (body: {
    namespace?: string;
    capability: string;
    version_weights: Record<string, number>;
  }) =>
    reqJson<CanaryPolicy>("/admin/v1/agents/canary", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    }),
  deleteCanaryPolicy: (ns: string, capability: string) =>
    reqJson<{ deleted: boolean }>(
      `/admin/v1/agents/canary/${encodeURIComponent(ns)}/${encodeURIComponent(capability)}`,
      { method: "DELETE" }
    ),
  exportSnapshot: async (ns: string, stream: string): Promise<string> => {
    const res = await fetch(
      `/admin/v1/streams/${encodeURIComponent(ns)}/${encodeURIComponent(stream)}/snapshot`
    );
    if (!res.ok) throw new Error(`HTTP ${res.status}: ${await res.text()}`);
    return res.text();
  },
  restoreSnapshot: (ns: string, stream: string, ndjson: string) =>
    reqJson<{ namespace: string; stream: string; restored: number; deduplicated: number; failed: number }>(
      `/admin/v1/streams/${encodeURIComponent(ns)}/${encodeURIComponent(stream)}/restore`,
      {
        method: "POST",
        headers: { "Content-Type": "application/x-ndjson" },
        body: ndjson,
      }
    ),
};

export interface OutboundWebhookRule {
  id: string;
  namespace: string;
  source_stream: string;
  target_url: string;
  event_type_filter?: string;
  signed: boolean;
  max_retries: number;
  timeout_ms: number;
  delivered_count: number;
  failed_count: number;
  missed_count: number;
  last_status?: number;
  last_error?: string;
}

export interface CanaryPolicy {
  namespace: string;
  capability: string;
  version_weights: Record<string, number>;
}

export interface EvalFieldDiff {
  field: string;
  baseline: unknown;
  candidate: unknown;
}

export interface EvalCaseDrift {
  case_key: string;
  kind: string;
  changed_fields: EvalFieldDiff[];
}

export interface EvalReport {
  eval_id: string;
  name: string;
  namespace: string;
  baseline_stream: string;
  candidate_stream: string;
  total_cases: number;
  matched_cases: number;
  drifted_cases: number;
  missing_in_candidate: number;
  extra_in_candidate: number;
  pass_rate: number;
  min_pass_rate: number;
  gate_passed: boolean;
  drifts: EvalCaseDrift[];
  evaluated_at_ns: number;
}

export interface BudgetSnapshot {
  budget_id: string;
  namespace: string;
  max_usd: number;
  max_tokens: number;
  spent_usd: number;
  spent_tokens: number;
  reserved_usd: number;
  reserved_tokens: number;
  available_usd: number;
  available_tokens: number;
  active_reservations: number;
}

export interface BudgetReservation {
  reservation_id: string;
  budget_id: string;
  estimated_usd: number;
  estimated_tokens: number;
  created_at_ns: number;
  expires_at_ns: number;
}

export interface CoalescingWindowRule {
  id: string;
  namespace: string;
  source_stream: string;
  target_stream: string;
  max_items: number;
  window_ms: number;
  debounce_ms: number;
  event_type_filter?: string;
  flushed_batches_count: number;
  accepted_count: number;
}

export interface GatherBarrier {
  id: string;
  namespace: string;
  correlation_id: string;
  target_stream: string;
  expected_sources: string[];
  expected_count: number;
  status: string;
  contributions: Record<string, unknown>;
  deadline_ns?: number;
}

export interface CompiledContextPack {
  namespace: string;
  max_tokens: number;
  estimated_tokens: number;
  truncated_items: number;
  sections: {
    kind: string;
    source: string;
    estimated_tokens: number;
    content: unknown;
  }[];
  rendered_prompt: string;
}

export interface ReflectionPolicy {
  namespace: string;
  source_stream: string;
  repair_stream: string;
  max_repair_attempts: number;
  dlq_stream: string;
}

export interface EventPipeRule {
  id: string;
  namespace: string;
  source_stream: string;
  target_stream: string;
  event_type_filter?: string;
  override_event_type?: string;
  max_hops: number;
  enabled: boolean;
  forwarded_count: number;
}

export interface SagaRecord {
  id: string;
  namespace: string;
  name: string;
  status: string;
  current_step_index: number;
  pending_compensations: string[];
  error?: string;
  steps: {
    name: string;
    action: string;
    compensation?: string;
    status: string;
    error?: string;
  }[];
}

export interface MemoryEntry {
  id: string;
  namespace: string;
  agent_id: string;
  session_id?: string;
  content: string;
  tags: string[];
  created_at_ns: number;
  expires_at_ns?: number;
}

export interface MemorySearchHit {
  entry: MemoryEntry;
  score: number;
}

export interface StreamQueryResult {
  scanned: number;
  matched: number;
  events: {
    partition: number;
    sequence: number;
    id: string;
    event_type: string;
    sender: string;
    task_id: string;
    correlation_id: string;
    time_ns: number;
    payload: unknown;
  }[];
  groups?: Record<string, number>;
}

export interface ScheduleRecord {
  id: string;
  namespace: string;
  stream: string;
  event_type: string;
  interval_ms: number;
  cron?: string;
  max_runs?: number;
  paused: boolean;
  run_count: number;
  next_fire_at_ns: number;
  last_fired_at_ns?: number;
}

export interface ClusterStatus {
  node_id: number;
  role: string;
  current_term: number;
  leader_id?: number;
  commit_index: number;
  last_log_index: number;
  peers: number[];
}

export interface BurstSnapshot {
  window_tokens: number;
  max_tokens_per_window: number;
  circuit_open: boolean;
  shed_count: number;
}

export interface SemanticRouteResult {
  intent: string;
  selected_agent_id?: string | null;
  min_similarity: number;
  matches: { agent_id: string; score: number; capabilities: string[] }[];
}

export interface ConsumerContract {
  consumer_id: string;
  subject: string;
  required_fields: string[];
  description?: string;
}

export interface TopologyGraph {
  nodes: { id: string; kind: string; label: string; status: string }[];
  edges: { from: string; to: string; label: string }[];
}

export interface CausationNode {
  event_id: string;
  namespace: string;
  stream: string;
  sequence: number;
  event_type: string;
  sender: string;
  task_id: string;
  causation_id: string;
  is_root: boolean;
  is_orphan: boolean;
}

export interface CausationGraph {
  nodes: CausationNode[];
  edges: { from_event_id: string; to_event_id: string; kind: string }[];
  root_ids: string[];
  orphan_ids: string[];
  max_depth: number;
}

export interface OrphanReport {
  orphan_events: CausationNode[];
  stale_tasks: TaskRecord[];
  total_orphans: number;
}

export interface DlqEntry {
  dlq_sequence: number;
  event_id: string;
  event_type: string;
  consumer_group: string;
  reason: string;
  source_stream: string;
  payload: unknown;
}
