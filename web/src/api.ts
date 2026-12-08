export interface OverviewData {
  status: string;
  version: string;
  uptime_secs: number;
  total_streams: number;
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
};
