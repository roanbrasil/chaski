import { Pricing } from "./Pricing";
import { useEffect, useMemo, useState } from "react";
import { openEventStream } from "./auth";
import {
  Activity,
  Brain,
  Clock,
  Database,
  FileCode2,
  GitBranch,
  GitMerge,
  Layers,
  Pause,
  Play,
  Plus,
  Radio,
  RefreshCw,
  Scale,
  Send,
  Server,
  ShieldAlert,
  ShieldCheck,
  Sparkles,
  Trash2,
  Users,
  Webhook,
} from "lucide-react";
import { ClusterAndOpsView, SchedulesView } from "./ControlPlaneV2";
import { MemoryAndQueryView } from "./MemoryAndQueryV3";
import { PipesAndSagasView } from "./PipesAndSagasV4";
import { AgentPatternsV5View } from "./AgentPatternsV5";
import { EvalAndBudgetsV6View } from "./EvalAndBudgetsV6";
import { WebhooksAndCanaryV7View } from "./WebhooksAndCanaryV7";
import { ChaskiDbStudioV8View } from "./ChaskiDbStudioV8";
import { DagsPromptsConnectV8View } from "./DagsPromptsConnectV8";
import { SecurityDiscoveryV8View } from "./SecurityDiscoveryV8";
import {
  api,
  AgentCard,
  AiGatewayStats,
  ApprovalRequest,
  CausationGraph,
  ConsumerGroupInfo,
  DlqEntry,
  OrphanReport,
  OverviewData,
  SchemaVersionDetail,
  StreamEvent,
  StreamInfo,
  TaskRecord,
  TopologyGraph,
  VirtualKeyRecord,
} from "./api";

type Page =
  | "overview"
  | "streams"
  | "schemas"
  | "agents"
  | "ai"
  | "obs"
  | "schedules"
  | "memory_query"
  | "pipes_sagas"
  | "patterns_v5"
  | "evals_budgets"
  | "webhooks_canary"
  | "chaskidb_v8"
  | "dags_prompts_v8"
  | "security_discovery_v8"
  | "ops";

function formatBytes(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KiB`;
  return `${(bytes / (1024 * 1024)).toFixed(2)} MiB`;
}

function formatNs(ns: number): string {
  if (!ns) return "—";
  const d = new Date(Math.floor(ns / 1_000_000));
  return d.toLocaleTimeString();
}

export default function App() {
  const [page, setPage] = useState<Page>("streams");
  const [overview, setOverview] = useState<OverviewData | null>(null);
  const [online, setOnline] = useState(true);
  const [streams, setStreams] = useState<StreamInfo[]>([]);
  const [subjects, setSubjects] = useState<string[]>([]);

  const refreshAll = async () => {
    try {
      const [ov, st, sub] = await Promise.all([
        api.overview(),
        api.listStreams(),
        api.listSubjects(),
      ]);
      setOverview(ov);
      setStreams(st);
      setSubjects(sub);
      setOnline(true);
    } catch {
      setOnline(false);
    }
  };

  useEffect(() => {
    void refreshAll();
    const timer = setInterval(() => void refreshAll(), 4000);
    return () => clearInterval(timer);
  }, []);

  return (
    <div className="layout">
      <aside className="sidebar">
        <div className="brand">
          <img src="/ui/logo.jpg" alt="Chaski" />
          <div>
            <h1>CHASKI</h1>
            <small>AI Agent Event Broker</small>
          </div>
        </div>

        <nav className="nav">
          <button
            className={page === "overview" ? "active" : ""}
            onClick={() => setPage("overview")}
          >
            <Activity size={16} /> Overview
          </button>
          <button
            className={page === "streams" ? "active" : ""}
            onClick={() => setPage("streams")}
          >
            <Radio size={16} /> Streams &amp; Live Tail
          </button>
          <button
            className={page === "schemas" ? "active" : ""}
            onClick={() => setPage("schemas")}
          >
            <FileCode2 size={16} /> Schema Registry
          </button>
          <button
            className={page === "agents" ? "active" : ""}
            onClick={() => setPage("agents")}
          >
            <Users size={16} /> Agents, Tasks &amp; HITL
          </button>
          <button
            className={page === "ai" ? "active" : ""}
            onClick={() => setPage("ai")}
          >
            <Sparkles size={16} /> AI Gateway &amp; Spend
          </button>
          <button
            className={page === "obs" ? "active" : ""}
            onClick={() => setPage("obs")}
          >
            <ShieldAlert size={16} /> Causation &amp; DLQ
          </button>
          <button
            className={page === "schedules" ? "active" : ""}
            onClick={() => setPage("schedules")}
          >
            <Clock size={16} /> Schedules &amp; Timers
          </button>
          <button
            className={page === "memory_query" ? "active" : ""}
            onClick={() => setPage("memory_query")}
          >
            <Brain size={16} /> Memory &amp; Query
          </button>
          <button
            className={page === "pipes_sagas" ? "active" : ""}
            onClick={() => setPage("pipes_sagas")}
          >
            <GitBranch size={16} /> Pipes &amp; Sagas
          </button>
          <button
            className={page === "patterns_v5" ? "active" : ""}
            onClick={() => setPage("patterns_v5")}
          >
            <Layers size={16} /> Patterns &amp; Context
          </button>
          <button
            className={page === "evals_budgets" ? "active" : ""}
            onClick={() => setPage("evals_budgets")}
          >
            <Scale size={16} /> Evals &amp; Budgets
          </button>
          <button
            className={page === "webhooks_canary" ? "active" : ""}
            onClick={() => setPage("webhooks_canary")}
          >
            <Webhook size={16} /> Webhooks &amp; Canary
          </button>
          <button
            className={page === "chaskidb_v8" ? "active" : ""}
            onClick={() => setPage("chaskidb_v8")}
          >
            <Database size={16} /> ChaskiDB &amp; GraphRAG
          </button>
          <button
            className={page === "dags_prompts_v8" ? "active" : ""}
            onClick={() => setPage("dags_prompts_v8")}
          >
            <GitMerge size={16} /> DAGs, Prompts &amp; Connect
          </button>
          <button
            className={page === "security_discovery_v8" ? "active" : ""}
            onClick={() => setPage("security_discovery_v8")}
          >
            <ShieldCheck size={16} /> Security &amp; Discovery
          </button>
          <button
            className={page === "ops" ? "active" : ""}
            onClick={() => setPage("ops")}
          >
            <Server size={16} /> Cluster, Burst &amp; CDC
          </button>
          <a
            href="/docs"
            target="_blank"
            rel="noreferrer"
            className="nav-link"
            style={{
              display: "flex",
              alignItems: "center",
              gap: 8,
              padding: "8px 12px",
              color: "inherit",
              textDecoration: "none",
              opacity: 0.85,
              fontSize: 13,
            }}
          >
            <FileCode2 size={16} /> OpenAPI Explorer ↗
          </a>
        </nav>

        <div className="status-pill">
          <span>
            <span className={`dot ${online ? "ok" : "err"}`} />
            {online ? "Broker Online" : "Disconnected"}
          </span>
          <span className="mono muted">v{overview?.version ?? "0.5.0"}</span>
        </div>
      </aside>

      <main className="main">
        {page === "overview" && (
          <OverviewView
            overview={overview}
            streams={streams}
            subjects={subjects}
            onOpenStream={() => setPage("streams")}
            onOpenSchemas={() => setPage("schemas")}
          />
        )}
        {page === "streams" && (
          <StreamsView streams={streams} onChanged={refreshAll} />
        )}
        {page === "schemas" && (
          <SchemasView subjects={subjects} onChanged={refreshAll} />
        )}
        {page === "agents" && <AgentsTasksView />}
        {page === "ai" && <AiGatewayView />}
        {page === "obs" && <ObservabilityView streams={streams} />}
        {page === "schedules" && <SchedulesView />}
        {page === "memory_query" && <MemoryAndQueryView streams={streams} />}
        {page === "pipes_sagas" && <PipesAndSagasView />}
        {page === "patterns_v5" && <AgentPatternsV5View />}
        {page === "evals_budgets" && <EvalAndBudgetsV6View />}
        {page === "webhooks_canary" && <WebhooksAndCanaryV7View />}
        {page === "chaskidb_v8" && <ChaskiDbStudioV8View />}
        {page === "dags_prompts_v8" && <DagsPromptsConnectV8View />}
        {page === "security_discovery_v8" && <SecurityDiscoveryV8View />}
        {page === "ops" && <ClusterAndOpsView />}
      </main>
    </div>
  );
}

function OverviewView({
  overview,
  streams,
  subjects,
  onOpenStream,
  onOpenSchemas,
}: {
  overview: OverviewData | null;
  streams: StreamInfo[];
  subjects: string[];
  onOpenStream: () => void;
  onOpenSchemas: () => void;
}) {
  return (
    <div>
      <div className="page-header">
        <div>
          <h2>Broker Overview</h2>
          <p>Real-time telemetry from your single-binary Chaski node</p>
        </div>
        <div className="row">
          <button className="btn btn-primary" onClick={onOpenStream}>
            <Radio size={14} /> Explore Streams
          </button>
          <button className="btn" onClick={onOpenSchemas}>
            <FileCode2 size={14} /> Browse Schemas
          </button>
        </div>
      </div>

      <div className="kpi-grid">
        <div className="card">
          <div className="kpi-label">
            <Database size={14} /> Active Streams
          </div>
          <div className="kpi-value">{overview?.total_streams ?? 0}</div>
        </div>
        <div className="card">
          <div className="kpi-label">
            <Radio size={14} /> Total Events
          </div>
          <div className="kpi-value">
            {(overview?.total_messages ?? 0).toLocaleString()}
          </div>
        </div>
        <div className="card">
          <div className="kpi-label">
            <Activity size={14} /> Log Storage
          </div>
          <div className="kpi-value">
            {formatBytes(overview?.total_bytes ?? 0)}
          </div>
        </div>
        <div className="card">
          <div className="kpi-label">
            <FileCode2 size={14} /> Schema Subjects
          </div>
          <div className="kpi-value">{subjects.length}</div>
        </div>
      </div>

      <div className="card">
        <div className="space-between" style={{ marginBottom: 12 }}>
          <strong>Streams Summary</strong>
          <span className="muted">
            Uptime: {overview?.uptime_secs ?? 0}s
          </span>
        </div>
        {streams.length === 0 ? (
          <p className="muted">
            No streams yet. Open <strong>Streams &amp; Live Tail</strong> to create your first stream.
          </p>
        ) : (
          <table>
            <thead>
              <tr>
                <th>Stream</th>
                <th>Partitions</th>
                <th>Contract</th>
                <th>Messages</th>
                <th>Size</th>
              </tr>
            </thead>
            <tbody>
              {streams.map((s) => (
                <tr key={`${s.namespace}/${s.name}`}>
                  <td className="mono">
                    {s.namespace}/{s.name}
                  </td>
                  <td>{s.partitions}</td>
                  <td>
                    {s.schemaless ? (
                      <span className="badge badge-muted">schemaless</span>
                    ) : (
                      <span className="badge badge-teal">contract-enforced</span>
                    )}
                  </td>
                  <td className="mono">{s.total_messages.toLocaleString()}</td>
                  <td className="mono">{formatBytes(s.total_bytes)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </div>
    </div>
  );
}

function StreamsView({
  streams,
  onChanged,
}: {
  streams: StreamInfo[];
  onChanged: () => Promise<void>;
}) {
  const [selected, setSelected] = useState<StreamInfo | null>(null);
  const [subTab, setSubTab] = useState<"events" | "publish" | "consumers">("events");
  const [events, setEvents] = useState<StreamEvent[]>([]);
  const [selectedEvent, setSelectedEvent] = useState<StreamEvent | null>(null);
  const [consumers, setConsumers] = useState<ConsumerGroupInfo[]>([]);
  const [live, setLive] = useState(true);
  const [filter, setFilter] = useState("");
  const [showCreate, setShowCreate] = useState(false);

  // Create stream form
  const [newNs, setNewNs] = useState("default");
  const [newName, setNewName] = useState("");
  const [days, setDays] = useState(0);
  const [sizeMiB, setSizeMiB] = useState(0);
  const [compact, setCompact] = useState(false);
  const [sync, setSync] = useState(false);
  const [newParts, setNewParts] = useState(1);
  const [newSchemaless, setNewSchemaless] = useState(true);
  const [statusMsg, setStatusMsg] = useState<{ kind: "ok" | "err"; text: string } | null>(null);

  // Publish form
  const [pubType, setPubType] = useState("agent.event");
  const [pubKey, setPubKey] = useState("task-1");
  const [pubTaskId, setPubTaskId] = useState("");
  const [pubPayload, setPubPayload] = useState('{\n  "message": "hello from Chaski Console"\n}');


  useEffect(() => {
    if (!selected && streams.length > 0) {
      setSelected(streams[0]);
    } else if (selected) {
      const updated = streams.find(
        (s) => s.namespace === selected.namespace && s.name === selected.name
      );
      if (updated) setSelected(updated);
    }
  }, [streams, selected]);

  // Load historical events + subscribe to live SSE tail when selected stream changes
  useEffect(() => {
    if (!selected) return;
    setEvents([]);
    setSelectedEvent(null);

    let cancelled = false;
    void api
      .listEvents(selected.namespace, selected.name, 1, 150)
      .then((res) => {
        if (!cancelled) setEvents(res.events);
      })
      .catch(() => {});

    return () => { cancelled = true; };
  }, [selected?.namespace, selected?.name]);

  useEffect(() => {
    setConsumers([]);
    if (!selected || subTab !== "consumers") return;
    let cancelled = false;
    let timer: ReturnType<typeof setTimeout>;
    const refresh = async () => {
      try {
        const result = await api.listConsumers(selected.namespace, selected.name);
        if (!cancelled) setConsumers(result.groups);
      } catch (err) {
        if (!cancelled) setStatusMsg({kind: "err", text: String(err)});
      } finally {
        if (!cancelled) timer = setTimeout(refresh, 5000);
      }
    };
    void refresh();
    return () => { cancelled = true; clearTimeout(timer); };
  }, [selected?.namespace, selected?.name, subTab]);

  useEffect(() => {
    if (!selected || !live) return;

    const url = `/v1/namespaces/${encodeURIComponent(selected.namespace)}/streams/${encodeURIComponent(selected.name)}/subscribe?from=latest`;
    const close = openEventStream(url, (data) => {
      try {
        const parsed = JSON.parse(data) as StreamEvent;
        setEvents((prev) => {
          if (
            prev.some(
              (e) => e.partition === parsed.partition && e.sequence === parsed.sequence
            )
          ) {
            return prev;
          }
          return [...prev.slice(-299), parsed];
        });
      } catch {
        // ignore malformed frame
      }
    }, (message) => {
      setStatusMsg({
        kind: "err",
        text: message === "HTTP 401" || message === "HTTP 403"
          ? "Live events need an API key that may read this stream."
          : `Live events stopped: ${message}`,
      });
    });
    return close;
  }, [selected?.namespace, selected?.name, live]);

  const filteredEvents = useMemo(() => {
    const q = filter.trim().toLowerCase();
    if (!q) return events;
    return events.filter(
      (e) =>
        e.type.toLowerCase().includes(q) ||
        e.task_id.toLowerCase().includes(q) ||
        e.partition_key.toLowerCase().includes(q) ||
        e.id.toLowerCase().includes(q) ||
        JSON.stringify(e.payload).toLowerCase().includes(q)
    );
  }, [events, filter]);

  const handleCreateStream = async (e: React.FormEvent) => {
    e.preventDefault();
    setStatusMsg(null);
    try {
      const created = await api.createStream({
        namespace: newNs || "default",
        name: newName.trim(),
        partitions: Math.max(1, Number(newParts) || 1),
        schemaless: newSchemaless,
        compaction_enabled: compact,
        retention_max_age_ms: days * 86400000,
        retention_max_bytes: sizeMiB * 1048576,
        sync_on_publish: sync,
      });
      setNewName("");
      setShowCreate(false);
      setSelected(created);
      await onChanged();
      setStatusMsg({ kind: "ok", text: `Stream '${created.namespace}/${created.name}' created.` });
    } catch (err) {
      setStatusMsg({ kind: "err", text: String((err as Error).message) });
    }
  };

  const handlePublish = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!selected) return;
    setStatusMsg(null);
    try {
      const payload = JSON.parse(pubPayload);
      const res = await api.publishEvent(selected.namespace, selected.name, {
        type: pubType,
        source: "chaski://web-console",
        partition_key: pubKey,
        task_id: pubTaskId,
        correlation_id: "",
        payload,
      });
      setStatusMsg({
        kind: "ok",
        text: `Published seq=${res.sequence} (p${res.partition}) id=${res.message_id}`,
      });
      await onChanged();
    } catch (err) {
      setStatusMsg({ kind: "err", text: String((err as Error).message) });
    }
  };

  return (
    <div>
      <div className="page-header">
        <div>
          <h2>Streams &amp; Live Event Visualizer</h2>
          <p>Inspect CloudEvents envelopes, watch live SSE streams, and test-publish events</p>
        </div>
        <button className="btn btn-primary" onClick={() => setShowCreate((v) => !v)}>
          <Plus size={14} /> New Stream
        </button>
      </div>

      {statusMsg && (
        <div className={statusMsg.kind === "ok" ? "alert-ok" : "alert-err"}>
          {statusMsg.text}
        </div>
      )}

      {showCreate && (
        <form className="card" style={{ marginBottom: 16 }} onSubmit={handleCreateStream}>
          <strong style={{ display: "block", marginBottom: 10 }}>Create Stream</strong>
          <div className="row" style={{ alignItems: "flex-end" }}>
            <div style={{ flex: 1, minWidth: 140 }}>
              <label className="muted">Namespace</label>
              <input value={newNs} onChange={(e) => setNewNs(e.target.value)} />
            </div>
            <div style={{ flex: 2, minWidth: 180 }}>
              <label className="muted">Stream Name</label>
              <input
                required
                placeholder="e.g. agent-tasks"
                value={newName}
                onChange={(e) => setNewName(e.target.value)}
              />
            </div>
            <div style={{ width: 100 }}>
              <label className="muted">Partitions</label>
              <input
                type="number"
                min={1}
                value={newParts}
                onChange={(e) => setNewParts(Number(e.target.value))}
              />
            </div>
            <label className="row" style={{ cursor: "pointer", padding: "8px 4px" }}>
              <input
                type="checkbox"
                style={{ width: "auto" }}
                checked={newSchemaless}
                onChange={(e) => setNewSchemaless(e.target.checked)}
              />
              Schemaless
            </label>
            <label className="muted">Days (0 unlimited)
              <input type="number" min={0} max={100000} value={days} onChange={e => setDays(Number(e.target.value))} />
            </label>
            <label className="muted">MiB per partition (0 unlimited)
              <input type="number" min={0} max={1000000000} value={sizeMiB} onChange={e => setSizeMiB(Number(e.target.value))} />
            </label>
            <label><input type="checkbox" style={{width:"auto"}} checked={sync} onChange={e => setSync(e.target.checked)} /> Sync to disk on publish</label>
            <label><input type="checkbox" style={{width:"auto"}} checked={compact} onChange={e => setCompact(e.target.checked)} /> Compact by key (empty values delete keys)</label>
            <button type="submit" className="btn btn-primary">
              Create
            </button>
          </div>
        </form>
      )}

      <div className="split">
        <div className="card" style={{ padding: 10 }}>
          <div className="space-between" style={{ padding: "4px 6px 10px" }}>
            <strong>Streams ({streams.length})</strong>
            <button className="btn" style={{ padding: "4px 8px" }} onClick={() => void onChanged()}>
              <RefreshCw size={13} />
            </button>
          </div>
          {streams.length === 0 ? (
            <p className="muted" style={{ padding: 8 }}>
              No streams created yet.
            </p>
          ) : (
            streams.map((s) => {
              const active =
                selected?.namespace === s.namespace && selected?.name === s.name;
              return (
                <button
                  key={`${s.namespace}/${s.name}`}
                  className={`list-item ${active ? "selected" : ""}`}
                  onClick={() => setSelected(s)}
                >
                  <div className="space-between">
                    <span className="mono" style={{ fontWeight: 600 }}>
                      {s.name}
                    </span>
                    <span className="badge badge-muted">{s.total_messages}</span>
                  </div>
                  <div className="row" style={{ fontSize: 11.5 }}>
                    <span className="muted">{s.namespace}</span>
                    <span className="muted">· {s.partitions}p</span>
                    {!s.schemaless && <span className="badge badge-teal">schema</span>}
                  </div>
                </button>
              );
            })
          )}
        </div>

        <div className="card">
          {!selected ? (
            <p className="muted">Select or create a stream to inspect its live events.</p>
          ) : (
            <>
              <div className="space-between" style={{ marginBottom: 12 }}>
                <div>
                  <h3 style={{ margin: 0 }} className="mono">
                    {selected.namespace}/{selected.name}
                  </h3>
                  <div className="row" style={{ marginTop: 4 }}>
                    <span className="badge badge-muted">{selected.partitions} partitions</span>
                    <span className="badge badge-muted">
                      {selected.total_messages} events · {formatBytes(selected.total_bytes)}
                    </span>
                    {selected.schemaless ? (
                      <span className="badge badge-muted">schemaless</span>
                    ) : (
                      <span className="badge badge-teal">contract-enforced</span>
                    )}
                  </div>
                </div>
                <div className="row">
                  <button
                    className={`btn ${live ? "btn-primary" : ""}`}
                    onClick={() => setLive((v) => !v)}
                  >
                    {live ? <Pause size={13} /> : <Play size={13} />}
                    {live ? "Live SSE" : "Paused"}
                  </button>
                  <button
                    className="btn"
                    onClick={async () => {
                      const res = await api.compactStream(selected.namespace, selected.name);
                      setStatusMsg({
                        kind: "ok",
                        text: `Compacted: removed ${res.records_removed} records (${formatBytes(res.bytes_reclaimed)} reclaimed).`,
                      });
                      await onChanged();
                    }}
                  >
                    Compact
                  </button>
                  <button
                    className="btn btn-danger"
                    onClick={async () => {
                      await api.deleteStream(selected.namespace, selected.name);
                      setSelected(null);
                      await onChanged();
                    }}
                  >
                    <Trash2 size={13} />
                  </button>
                </div>
              </div>

              <div className="tabs">
                <button
                  className={subTab === "events" ? "active" : ""}
                  onClick={() => setSubTab("events")}
                >
                  Events ({filteredEvents.length})
                </button>
                <button
                  className={subTab === "publish" ? "active" : ""}
                  onClick={() => setSubTab("publish")}
                >
                  Publish Event
                </button>
                <button
                  className={subTab === "consumers" ? "active" : ""}
                  onClick={() => setSubTab("consumers")}
                >
                  Consumer Groups ({consumers.length})
                </button>
              </div>

              {subTab === "events" && (
                <div>
                  <div className="row" style={{ marginBottom: 10 }}>
                    <input
                      placeholder="Filter by type, task_id, partition_key, or payload text..."
                      value={filter}
                      onChange={(e) => setFilter(e.target.value)}
                      style={{ flex: 1 }}
                    />
                    <button className="btn" onClick={() => setEvents([])}>
                      Clear
                    </button>
                  </div>

                  <div style={{ maxHeight: 340, overflow: "auto" }}>
                    <table>
                      <thead>
                        <tr>
                          <th>Seq</th>
                          <th>Time</th>
                          <th>Type / Key</th>
                          <th>Contract / PII</th>
                          <th>Payload Preview</th>
                        </tr>
                      </thead>
                      <tbody>
                        {filteredEvents.length === 0 ? (
                          <tr>
                            <td colSpan={5} className="muted" style={{ textAlign: "center", padding: 24 }}>
                              Waiting for events... publish one in the &ldquo;Publish Event&rdquo; tab!
                            </td>
                          </tr>
                        ) : (
                          filteredEvents
                            .slice()
                            .reverse()
                            .map((ev) => {
                              const isSel =
                                selectedEvent?.partition === ev.partition &&
                                selectedEvent?.sequence === ev.sequence;
                              return (
                                <tr
                                  key={`${ev.partition}-${ev.sequence}`}
                                  className={`clickable ${isSel ? "selected-row" : ""}`}
                                  onClick={() => setSelectedEvent(ev)}
                                >
                                  <td className="mono">
                                    p{ev.partition}:#{ev.sequence}
                                  </td>
                                  <td className="mono muted">{formatNs(ev.time_ns)}</td>
                                  <td>
                                    <div className="mono">{ev.type || "—"}</div>
                                    {ev.partition_key && (
                                      <small className="muted mono">key={ev.partition_key}</small>
                                    )}
                                  </td>
                                  <td>
                                    <div className="row">
                                      {ev.schema_id > 0 && (
                                        <span className="badge badge-teal">schema #{ev.schema_id}</span>
                                      )}
                                      {ev.pii_fields && ev.pii_fields.length > 0 && (
                                        <span className="badge badge-amber">
                                          <ShieldAlert size={11} /> PII: {ev.pii_fields.join(", ")}
                                        </span>
                                      )}
                                    </div>
                                  </td>
                                  <td className="mono muted" style={{ maxWidth: 280, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }}>
                                    {JSON.stringify(ev.payload)}
                                  </td>
                                </tr>
                              );
                            })
                        )}
                      </tbody>
                    </table>
                  </div>

                  {selectedEvent && (
                    <div style={{ marginTop: 14, borderTop: "1px solid var(--border)", paddingTop: 14 }}>
                      <div className="space-between" style={{ marginBottom: 8 }}>
                        <strong>
                          CloudEvents Inspector — p{selectedEvent.partition}:#{selectedEvent.sequence}
                        </strong>
                        <span className="mono muted">{selectedEvent.id}</span>
                      </div>
                      <pre className="json-view">
                        {JSON.stringify(selectedEvent, null, 2)}
                      </pre>
                    </div>
                  )}
                </div>
              )}

              {subTab === "publish" && (
                <form onSubmit={handlePublish} style={{ display: "grid", gap: 10 }}>
                  <div className="row">
                    <div style={{ flex: 1 }}>
                      <label className="muted">Event Type</label>
                      <input value={pubType} onChange={(e) => setPubType(e.target.value)} />
                    </div>
                    <div style={{ flex: 1 }}>
                      <label className="muted">Partition Key</label>
                      <input value={pubKey} onChange={(e) => setPubKey(e.target.value)} />
                    </div>
                    <div style={{ flex: 1 }}>
                      <label className="muted">Task ID (optional)</label>
                      <input value={pubTaskId} onChange={(e) => setPubTaskId(e.target.value)} />
                    </div>
                  </div>
                  <div>
                    <label className="muted">JSON Payload</label>
                    <textarea
                      className="code"
                      value={pubPayload}
                      onChange={(e) => setPubPayload(e.target.value)}
                    />
                  </div>
                  <div>
                    <button type="submit" className="btn btn-accent">
                      <Send size={14} /> Publish to {selected.namespace}/{selected.name}
                    </button>
                  </div>
                </form>
              )}

              {subTab === "consumers" && (
                <div>
                  {consumers.length === 0 ? (
                    <p className="muted">No durable consumer groups have subscribed to this stream yet.</p>
                  ) : (
                    <table>
                      <thead>
                        <tr>
                          <th>Group</th>
                          <th>In-Flight</th>
                          <th>Committed Offsets</th>
                          <th title="End offset minus committed offset, including gaps">Lag by partition</th>
                        </tr>
                      </thead>
                      <tbody>
                        {consumers.map((g) => (
                          <tr key={g.group}>
                            <td className="mono">{g.group}</td>
                            <td className="mono">{g.in_flight_count}</td>
                            <td className="mono">{JSON.stringify(g.committed_offsets)}</td>
                            <td className="mono">{Object.entries(g.lag_by_partition ?? {}).map(([p, lag]) =>
                              <div key={p}>P{p} · {lag.toLocaleString()} behind</div>
                            )}</td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  )}
                </div>
              )}
            </>
          )}
        </div>
      </div>
    </div>
  );
}

const DEFAULT_JSON_SCHEMA = `{
  "title": "AgentTask",
  "description": "Task event contract",
  "type": "object",
  "properties": {
    "task_id": { "type": "string" },
    "user_email": { "type": "string", "x-pii": true }
  },
  "required": ["task_id"]
}`;

function SchemasView({
  subjects,
  onChanged,
}: {
  subjects: string[];
  onChanged: () => Promise<void>;
}) {
  const [selectedSubject, setSelectedSubject] = useState<string>("");
  const [versions, setVersions] = useState<number[]>([]);
  const [detail, setDetail] = useState<SchemaVersionDetail | null>(null);
  const [compatMode, setCompatMode] = useState("BACKWARD");
  const [showRegister, setShowRegister] = useState(false);

  const [regSubject, setRegSubject] = useState("tasks-value");
  const [regType, setRegType] = useState("JSON");
  const [regOwner, setRegOwner] = useState("platform-agents");
  const [regSchema, setRegSchema] = useState(DEFAULT_JSON_SCHEMA);
  const [banner, setBanner] = useState<{ kind: "ok" | "err"; text: string } | null>(null);

  useEffect(() => {
    if (!selectedSubject && subjects.length > 0) {
      setSelectedSubject(subjects[0]);
    }
  }, [subjects, selectedSubject]);

  useEffect(() => {
    if (!selectedSubject) return;
    void Promise.all([
      api.listVersions(selectedSubject),
      api.getVersion(selectedSubject, "latest"),
      api.getSubjectConfig(selectedSubject),
    ])
      .then(([vs, latest, cfg]) => {
        setVersions(vs);
        setDetail(latest);
        setCompatMode(cfg.compatibilityLevel);
      })
      .catch(() => {});
  }, [selectedSubject]);

  const handleRegister = async (e: React.FormEvent) => {
    e.preventDefault();
    setBanner(null);
    try {
      const res = await api.registerSchema(regSubject.trim(), {
        schemaType: regType,
        schema: regSchema,
        metadata: { owner: regOwner },
      });
      setShowRegister(false);
      setSelectedSubject(regSubject.trim());
      await onChanged();
      setBanner({ kind: "ok", text: `Registered '${regSubject}' as global schema ID #${res.id}` });
    } catch (err) {
      setBanner({ kind: "err", text: String((err as Error).message) });
    }
  };

  const handleCheckCompat = async () => {
    setBanner(null);
    try {
      const res = await api.checkCompat(regSubject.trim(), regType, regSchema);
      if (res.is_compatible) {
        setBanner({ kind: "ok", text: `Compatible with '${regSubject}'!` });
      } else {
        setBanner({ kind: "err", text: `Incompatible: ${res.messages.join("; ")}` });
      }
    } catch (err) {
      setBanner({ kind: "err", text: String((err as Error).message) });
    }
  };

  return (
    <div>
      <div className="page-header">
        <div>
          <h2>Schema Registry Browser</h2>
          <p>Contract-first governance for JSON Schema, Apache Avro, and Protobuf</p>
        </div>
        <button className="btn btn-primary" onClick={() => setShowRegister((v) => !v)}>
          <Plus size={14} /> Register Schema
        </button>
      </div>

      {banner && (
        <div className={banner.kind === "ok" ? "alert-ok" : "alert-err"}>{banner.text}</div>
      )}

      {showRegister && (
        <form className="card" style={{ marginBottom: 16, display: "grid", gap: 10 }} onSubmit={handleRegister}>
          <strong>Register or Test Candidate Schema</strong>
          <div className="row">
            <div style={{ flex: 2 }}>
              <label className="muted">Subject (e.g. &lt;stream&gt;-value)</label>
              <input value={regSubject} onChange={(e) => setRegSubject(e.target.value)} required />
            </div>
            <div style={{ flex: 1 }}>
              <label className="muted">Format</label>
              <select value={regType} onChange={(e) => setRegType(e.target.value)}>
                <option value="JSON">JSON Schema</option>
                <option value="AVRO">Apache Avro</option>
                <option value="PROTOBUF">Protobuf</option>
              </select>
            </div>
            <div style={{ flex: 1 }}>
              <label className="muted">Owner</label>
              <input value={regOwner} onChange={(e) => setRegOwner(e.target.value)} />
            </div>
          </div>
          <textarea
            className="code"
            value={regSchema}
            onChange={(e) => setRegSchema(e.target.value)}
          />
          <div className="row">
            <button type="submit" className="btn btn-primary">
              Register Version
            </button>
            <button type="button" className="btn" onClick={() => void handleCheckCompat()}>
              Check Compatibility
            </button>
          </div>
        </form>
      )}

      <div className="split">
        <div className="card" style={{ padding: 10 }}>
          <strong style={{ display: "block", padding: "4px 6px 10px" }}>
            Subjects ({subjects.length})
          </strong>
          {subjects.length === 0 ? (
            <p className="muted" style={{ padding: 8 }}>
              No schemas registered yet.
            </p>
          ) : (
            subjects.map((subj) => (
              <button
                key={subj}
                className={`list-item ${selectedSubject === subj ? "selected" : ""}`}
                onClick={() => setSelectedSubject(subj)}
              >
                <span className="mono">{subj}</span>
              </button>
            ))
          )}
        </div>

        <div className="card">
          {!detail ? (
            <p className="muted">Select a subject or register a schema to inspect versions and PII contracts.</p>
          ) : (
            <div>
              <div className="space-between" style={{ marginBottom: 12 }}>
                <div>
                  <h3 style={{ margin: 0 }} className="mono">
                    {detail.subject}
                  </h3>
                  <div className="row" style={{ marginTop: 6 }}>
                    <span className="badge badge-teal">{detail.schemaType}</span>
                    <span className="badge badge-muted">ID #{detail.id}</span>
                    {detail.metadata?.owner && (
                      <span className="badge badge-muted">owner: {detail.metadata.owner}</span>
                    )}
                    {detail.metadata?.pii_fields?.map((f) => (
                      <span key={f} className="badge badge-amber">
                        <ShieldAlert size={11} /> PII: {f}
                      </span>
                    ))}
                  </div>
                </div>
                <div style={{ width: 210 }}>
                  <label className="muted" style={{ fontSize: 11 }}>
                    Compatibility Mode
                  </label>
                  <select
                    value={compatMode}
                    onChange={async (e) => {
                      const mode = e.target.value;
                      setCompatMode(mode);
                      await api.setSubjectConfig(detail.subject, mode);
                      setBanner({ kind: "ok", text: `Updated '${detail.subject}' compatibility to ${mode}` });
                    }}
                  >
                    {[
                      "NONE",
                      "BACKWARD",
                      "FORWARD",
                      "FULL",
                      "BACKWARD_TRANSITIVE",
                      "FORWARD_TRANSITIVE",
                      "FULL_TRANSITIVE",
                    ].map((m) => (
                      <option key={m} value={m}>
                        {m}
                      </option>
                    ))}
                  </select>
                </div>
              </div>

              <div className="row" style={{ marginBottom: 12 }}>
                <span className="muted">Versions:</span>
                {versions.map((v) => (
                  <button
                    key={v}
                    className={`btn ${detail.version === v ? "btn-primary" : ""}`}
                    style={{ padding: "4px 10px" }}
                    onClick={async () => {
                      const d = await api.getVersion(detail.subject, v);
                      setDetail(d);
                    }}
                  >
                    v{v}
                  </button>
                ))}
              </div>

              <pre className="json-view">{detail.schema}</pre>
            </div>
          )}
        </div>
      </div>
    </div>
  );
}

function AgentsTasksView() {
  const [agents, setAgents] = useState<AgentCard[]>([]);
  const [tasks, setTasks] = useState<TaskRecord[]>([]);
  const [approvals, setApprovals] = useState<ApprovalRequest[]>([]);
  const [banner, setBanner] = useState<{ kind: "ok" | "err"; text: string } | null>(null);
  const [subTab, setSubTab] = useState<"approvals" | "tasks" | "agents">("approvals");
  const [capInput, setCapInput] = useState("billing.refund");
  const [taskPayload, setTaskPayload] = useState('{"case_id":"c-demo","amount":480}');

  const load = async () => {
    try {
      const [a, t, ap] = await Promise.all([
        api.listAgents(),
        api.listTasks(),
        api.listApprovals(),
      ]);
      setAgents(a.agents);
      setTasks(t.tasks);
      setApprovals(ap.approvals);
    } catch {
      // ignore transient error
    }
  };

  useEffect(() => {
    void load();
    const timer = setInterval(() => void load(), 3000);
    return () => clearInterval(timer);
  }, []);

  const pendingCount = approvals.filter((a) => a.status === "PENDING").length;

  return (
    <div>
      <div className="page-header">
        <div>
          <h2>Agents, Task Lifecycle &amp; HITL Approvals</h2>
          <p>Capability-routed agents, A2A-aligned Task FSM, live steering, and action-bound approvals</p>
        </div>
        <button className="btn" onClick={() => void load()}>
          <RefreshCw size={14} /> Refresh
        </button>
      </div>

      {banner && (
        <div className={banner.kind === "ok" ? "alert-ok" : "alert-err"}>{banner.text}</div>
      )}

      <div className="tabs">
        <button
          className={subTab === "approvals" ? "active" : ""}
          onClick={() => setSubTab("approvals")}
        >
          HITL Approval Queue ({pendingCount} pending)
        </button>
        <button
          className={subTab === "tasks" ? "active" : ""}
          onClick={() => setSubTab("tasks")}
        >
          Tasks ({tasks.length})
        </button>
        <button
          className={subTab === "agents" ? "active" : ""}
          onClick={() => setSubTab("agents")}
        >
          Agent Registry ({agents.length})
        </button>
      </div>

      {subTab === "approvals" && (
        <div className="card">
          {approvals.length === 0 ? (
            <p className="muted">
              No approval requests yet. Run <code>./examples/seed_demo.sh</code> to seed a sample pending refund approval!
            </p>
          ) : (
            <table>
              <thead>
                <tr>
                  <th>Action / Task</th>
                  <th>Reason &amp; Args</th>
                  <th>Args SHA-256</th>
                  <th>Status</th>
                  <th>Decision</th>
                </tr>
              </thead>
              <tbody>
                {approvals.map((ap) => (
                  <tr key={ap.approval_id}>
                    <td>
                      <div className="mono" style={{ fontWeight: 600 }}>{ap.action}</div>
                      <small className="mono muted">{ap.task_id.slice(0, 12)}…</small>
                    </td>
                    <td>
                      <div>{ap.reason}</div>
                      <small className="mono muted">{JSON.stringify(ap.args)}</small>
                    </td>
                    <td className="mono muted">{ap.args_sha256.slice(0, 12)}…</td>
                    <td>
                      <span
                        className={`badge ${
                          ap.status === "PENDING"
                            ? "badge-amber"
                            : ap.status === "GRANTED"
                            ? "badge-teal"
                            : "badge-terra"
                        }`}
                      >
                        {ap.status}
                      </span>
                    </td>
                    <td>
                      {ap.status === "PENDING" ? (
                        <div className="row">
                          <button
                            className="btn btn-primary"
                            onClick={async () => {
                              await api.resolveApproval(ap.approval_id, true, ap.args_sha256, "Approved in UI");
                              setBanner({ kind: "ok", text: `Granted ${ap.action} for task ${ap.task_id}` });
                              await load();
                            }}
                          >
                            Approve
                          </button>
                          <button
                            className="btn btn-danger"
                            onClick={async () => {
                              await api.resolveApproval(ap.approval_id, false, ap.args_sha256, "Denied in UI");
                              setBanner({ kind: "ok", text: `Denied ${ap.action} for task ${ap.task_id}` });
                              await load();
                            }}
                          >
                            Deny
                          </button>
                        </div>
                      ) : (
                        <span className="muted mono">by {ap.decided_by ?? "—"}</span>
                      )}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </div>
      )}

      {subTab === "tasks" && (
        <div style={{ display: "grid", gap: 14 }}>
          <form
            className="card row"
            style={{ alignItems: "flex-end" }}
            onSubmit={async (e) => {
              e.preventDefault();
              try {
                const t = await api.submitTask({
                  namespace: "default",
                  capability: capInput,
                  input: JSON.parse(taskPayload),
                });
                setBanner({ kind: "ok", text: `Submitted task ${t.task_id} -> agent=${t.assigned_agent_id ?? "unassigned"}` });
                await load();
              } catch (err) {
                setBanner({ kind: "err", text: String((err as Error).message) });
              }
            }}
          >
            <div style={{ flex: 1 }}>
              <label className="muted">Target Capability</label>
              <input value={capInput} onChange={(e) => setCapInput(e.target.value)} />
            </div>
            <div style={{ flex: 2 }}>
              <label className="muted">Task Input JSON</label>
              <input value={taskPayload} onChange={(e) => setTaskPayload(e.target.value)} />
            </div>
            <button type="submit" className="btn btn-primary">
              <Send size={13} /> Submit Task
            </button>
          </form>

          <div className="card">
            {tasks.length === 0 ? (
              <p className="muted">No tasks submitted yet.</p>
            ) : (
              <table>
                <thead>
                  <tr>
                    <th>Task ID</th>
                    <th>Capability / Agent</th>
                    <th>State</th>
                    <th>Signals</th>
                    <th>Actions</th>
                  </tr>
                </thead>
                <tbody>
                  {tasks.map((t) => (
                    <tr key={t.task_id}>
                      <td className="mono">{t.task_id.slice(0, 14)}…</td>
                      <td>
                        <div className="mono">{t.capability}</div>
                        <small className="muted mono">{t.assigned_agent_id ?? "unassigned"}</small>
                      </td>
                      <td>
                        <span className="badge badge-teal">{t.state}</span>
                      </td>
                      <td className="mono muted">{t.steering_signals.length}</td>
                      <td>
                        <div className="row">
                          <button
                            className="btn"
                            onClick={async () => {
                              await api.steerTask(t.task_id, "hint", { note: "prioritize accuracy" });
                              setBanner({ kind: "ok", text: `Sent steering hint to ${t.task_id}` });
                              await load();
                            }}
                          >
                            Steer
                          </button>
                          <button
                            className="btn btn-danger"
                            onClick={async () => {
                              const r = await api.cancelTask(t.task_id);
                              setBanner({ kind: "ok", text: `Canceled ${r.canceled_tasks.length} task(s)` });
                              await load();
                            }}
                          >
                            Cancel
                          </button>
                        </div>
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            )}
          </div>
        </div>
      )}

      {subTab === "agents" && (
        <div className="card">
          {agents.length === 0 ? (
            <p className="muted">No agents registered yet.</p>
          ) : (
            <table>
              <thead>
                <tr>
                  <th>Agent</th>
                  <th>Model / Version</th>
                  <th>Capabilities</th>
                  <th>Concurrency</th>
                  <th>Health</th>
                </tr>
              </thead>
              <tbody>
                {agents.map((a) => (
                  <tr key={`${a.namespace}/${a.agent_id}`}>
                    <td>
                      <div className="mono" style={{ fontWeight: 600 }}>{a.agent_id}</div>
                      <small className="muted">{a.name}</small>
                    </td>
                    <td className="mono muted">{a.model || "—"} · v{a.version}</td>
                    <td>
                      <div className="row">
                        {a.capabilities.map((c) => (
                          <span key={c.name} className="badge badge-teal">{c.name}</span>
                        ))}
                      </div>
                    </td>
                    <td className="mono">
                      {a.in_flight} / {a.max_concurrency}
                    </td>
                    <td>
                      <span className={`dot ${a.healthy ? "ok" : "err"}`} />
                      {a.healthy ? "Healthy" : "Stale"}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </div>
      )}
    </div>
  );
}

function AiGatewayView() {
  const [stats, setStats] = useState<AiGatewayStats | null>(null);
  const [keys, setKeys] = useState<VirtualKeyRecord[]>([]);
  const [banner, setBanner] = useState<{ kind: "ok" | "err"; text: string } | null>(null);
  const [model, setModel] = useState("chaski-echo");
  const [prompt, setPrompt] = useState("Summarize invoice INV-1001 for alice@acme.com");
  const [reply, setReply] = useState<string>("");
  const [newAgentId, setNewAgentId] = useState("billing-agent");
  const [newBudgetUsd, setNewBudgetUsd] = useState("1.00");

  const load = async () => {
    try {
      const [s, k] = await Promise.all([api.aiStats(), api.aiListKeys()]);
      setStats(s);
      setKeys(k.keys);
    } catch {
      // ignore transient error
    }
  };

  useEffect(() => {
    void load();
    const timer = setInterval(() => void load(), 3000);
    return () => clearInterval(timer);
  }, []);

  const usd = ((stats?.total_cost_usd_micros ?? 0) / 1_000_000).toFixed(6);

  return (
    <div>
      <div className="page-header">
        <div>
          <h2>Built-in AI Gateway &amp; LLM Spend</h2>
          <p>OpenAI-compatible endpoint (/ai/v1/*), circuit breakers, guardrails, virtual keys &amp; _sys.audit.llm</p>
        </div>
        <button className="btn" onClick={() => void load()}>
          <RefreshCw size={14} /> Refresh
        </button>
      </div>

      {banner && (
        <div className={banner.kind === "ok" ? "alert-ok" : "alert-err"}>{banner.text}</div>
      )}

      <div className="kpi-grid">
        <div className="card">
          <div className="kpi-label">Total LLM Calls</div>
          <div className="kpi-value">{stats?.total_calls ?? 0}</div>
        </div>
        <div className="card">
          <div className="kpi-label">Total Tokens</div>
          <div className="kpi-value">{(stats?.total_tokens ?? 0).toLocaleString()}</div>
        </div>
        <div className="card">
          <div className="kpi-label">Estimated USD Spend</div>
          <div className="kpi-value">${usd}</div>
        </div>
        <div className="card">
          <div className="kpi-label">Exact/Semantic Cache Hits</div>
          <div className="kpi-value">{stats?.cache_hits ?? 0}</div>
        </div>
      </div>

      <Pricing model={model} />
      <div className="split" style={{ marginBottom: 16 }}>
        <div className="card">
          <strong style={{ display: "block", marginBottom: 10 }}>Providers &amp; Circuit Breakers</strong>
          {(stats?.providers ?? []).map((p) => (
            <div key={p.name} className="space-between" style={{ padding: "8px 0", borderBottom: "1px solid var(--border)" }}>
              <div>
                <div className="mono" style={{ fontWeight: 600 }}>{p.name}</div>
                <small className="muted mono">{p.models.join(", ")}</small>
              </div>
              <span className={`badge ${p.circuit === "closed" ? "badge-teal" : "badge-terra"}`}>
                {p.circuit}
              </span>
            </div>
          ))}

          <strong style={{ display: "block", margin: "16px 0 8px" }}>Issue Virtual Key</strong>
          <form
            style={{ display: "grid", gap: 8 }}
            onSubmit={async (e) => {
              e.preventDefault();
              try {
                const micros = Math.round(Number(newBudgetUsd) * 1_000_000);
                const res = await api.aiCreateKey({
                  agent_id: newAgentId,
                  max_cost_usd_micros: micros,
                  rpm_limit: 60,
                });
                setBanner({ kind: "ok", text: `Issued key for '${newAgentId}': ${res.key}` });
                await load();
              } catch (err) {
                setBanner({ kind: "err", text: String((err as Error).message) });
              }
            }}
          >
            <input value={newAgentId} onChange={(e) => setNewAgentId(e.target.value)} placeholder="agent_id" />
            <input value={newBudgetUsd} onChange={(e) => setNewBudgetUsd(e.target.value)} placeholder="Max USD (e.g. 1.00)" />
            <button type="submit" className="btn btn-primary">
              <Plus size={13} /> Create Virtual Key
            </button>
          </form>

          {keys.length > 0 && (
            <div style={{ marginTop: 12 }}>
              <small className="muted">Active Keys ({keys.length}):</small>
              {keys.map((k) => (
                <div key={k.key_prefix} className="space-between mono" style={{ fontSize: 12, paddingTop: 4 }}>
                  <span>{k.key_prefix}… ({k.agent_id})</span>
                  <span className="muted">${(k.spent_cost_usd_micros / 1_000_000).toFixed(4)}</span>
                </div>
              ))}
            </div>
          )}
        </div>

        <div className="card">
          <strong style={{ display: "block", marginBottom: 10 }}>
            OpenAI-Compatible Playground (PII Redaction + Injection Guardrail Active)
          </strong>
          <form
            style={{ display: "grid", gap: 10 }}
            onSubmit={async (e) => {
              e.preventDefault();
              setBanner(null);
              try {
                const res = await api.aiChat(model, prompt);
                setReply(res.choices[0]?.message.content ?? "");
                await load();
              } catch (err) {
                setBanner({ kind: "err", text: String((err as Error).message) });
              }
            }}
          >
            <div className="row">
              <select aria-label="Chat model" value={model} onChange={(e) => { setModel(e.target.value); setReply(""); }}>
                {Array.from(new Set([model, ...(stats?.providers.flatMap(p => p.models) ?? [])])).map(m => <option key={m}>{m}</option>)}
              </select>
              <button type="submit" className="btn btn-accent">
                <Send size={13} /> Send via /ai/v1/chat/completions
              </button>
            </div>
            <textarea className="code" style={{ minHeight: 80 }} value={prompt} onChange={(e) => setPrompt(e.target.value)} />
          </form>
          {reply && (
            <div style={{ marginTop: 10 }}>
              <small className="muted">Response (notice automatic email PII redaction!):</small>
              <pre className="json-view" style={{ marginTop: 4 }}>{reply}</pre>
            </div>
          )}

          <strong style={{ display: "block", margin: "18px 0 8px" }}>
            Recent _sys.audit.llm Calls ({stats?.recent_audits.length ?? 0})
          </strong>
          <table>
            <thead>
              <tr>
                <th>Model / Provider</th>
                <th>Agent</th>
                <th>Input / Output · USD</th>
                <th>Cache / Guardrails</th>
                <th>Latency</th>
              </tr>
            </thead>
            <tbody>
              {(stats?.recent_audits ?? []).map((a) => (
                <tr key={a.call_id}>
                  <td className="mono">
                    {a.served_model || a.model} {a.served_model && a.served_model !== a.model && `(requested ${a.model})`} <span className="muted">({a.provider})</span>
                  </td>
                  <td className="mono">{a.agent_id}</td>
                  <td className="mono">{a.usage.prompt_tokens} / {a.usage.completion_tokens} · ${(a.cost_usd_micros / 1e6).toFixed(6)}</td>
                  <td>
                    <div className="row">
                      {a.cache_hit && <span className="badge badge-teal">cache-hit</span>}
                      {a.guardrail_notes.map((n) => (
                        <span key={n} className="badge badge-amber">{n}</span>
                      ))}
                    </div>
                  </td>
                  <td className="mono muted">{a.latency_ms}ms</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  );
}

function ObservabilityView({ streams }: { streams: StreamInfo[] }) {
  const [graph, setGraph] = useState<CausationGraph | null>(null);
  const [orphans, setOrphans] = useState<OrphanReport | null>(null);
  const [topology, setTopology] = useState<TopologyGraph | null>(null);
  const [taskFilter, setTaskFilter] = useState("");
  const [dlqStream, setDlqStream] = useState("orders");
  const [dlqEntries, setDlqEntries] = useState<DlqEntry[]>([]);
  const [msg, setMsg] = useState<string | null>(null);

  const loadAll = async () => {
    try {
      const [g, o, t] = await Promise.all([
        api.causationGraph("", taskFilter),
        api.orphans("", 60_000),
        api.topology(),
      ]);
      setGraph(g);
      setOrphans(o);
      setTopology(t);
    } catch {
      // ignore transient errors
    }
  };

  const loadDlq = async () => {
    if (!dlqStream.trim()) return;
    try {
      const res = await api.inspectDlq("default", dlqStream.trim());
      setDlqEntries(res.entries);
    } catch {
      setDlqEntries([]);
    }
  };

  useEffect(() => {
    void loadAll();
  }, [taskFilter]);

  useEffect(() => {
    const firstNonSys = streams.find((s) => !s.name.startsWith("_sys.") && !s.name.endsWith(".dlq"));
    if (firstNonSys) setDlqStream(firstNonSys.name);
  }, [streams]);

  useEffect(() => {
    void loadDlq();
  }, [dlqStream]);

  const handleRedrive = async () => {
    try {
      const res = await api.redriveDlq("default", dlqStream.trim());
      setMsg(`Redriven ${res.redriven_count} event(s) back into '${res.target_stream}'.`);
      await loadDlq();
    } catch (e) {
      setMsg(`Redrive failed: ${String(e)}`);
    }
  };

  return (
    <div>
      <div className="page-header">
        <div>
          <h2>Causation Graph, Orphans &amp; DLQ Triage</h2>
          <p>
            Trace causal chains, detect broken or stalled agent workflows, and redrive DLQs ·{" "}
            <a href="/metrics" target="_blank" rel="noreferrer" className="mono">
              Prometheus /metrics
            </a>
          </p>
        </div>
        <div className="row">
          <input
            placeholder="Filter by task_id..."
            value={taskFilter}
            onChange={(e) => setTaskFilter(e.target.value)}
            style={{ width: 200 }}
          />
          <button className="btn" onClick={() => void loadAll()}>
            <RefreshCw size={14} /> Refresh
          </button>
        </div>
      </div>

      <div className="cards">
        <div className="card">
          <div className="card-label">Causation Nodes</div>
          <div className="card-value">{graph?.nodes.length ?? 0}</div>
        </div>
        <div className="card">
          <div className="card-label">Causal Edges / Depth</div>
          <div className="card-value">
            {graph?.edges.length ?? 0} / {graph?.max_depth ?? 0}
          </div>
        </div>
        <div className="card">
          <div className="card-label">Orphan Events</div>
          <div className="card-value">{orphans?.orphan_events.length ?? 0}</div>
        </div>
        <div className="card">
          <div className="card-label">Stale Non-Terminal Tasks</div>
          <div className="card-value">{orphans?.stale_tasks.length ?? 0}</div>
        </div>
      </div>

      <div className="panel" style={{ marginBottom: 16 }}>
        <div className="panel-header">
          <strong>Live Topology Map ({topology?.nodes.length ?? 0} nodes · {topology?.edges.length ?? 0} edges)</strong>
          <span className="muted mono">broker · streams · agents · mcp · a2a · llm</span>
        </div>
        <div className="panel-body">
          <div className="row" style={{ flexWrap: "wrap", gap: 8 }}>
            {(topology?.nodes ?? []).map((n) => (
              <div
                key={n.id}
                style={{
                  border: "1px solid var(--border)",
                  borderRadius: 8,
                  padding: "6px 10px",
                  background: "var(--bg-soft)",
                }}
              >
                <span className="badge badge-teal" style={{ marginRight: 6 }}>{n.kind}</span>
                <span className="mono">{n.label}</span>
                <span className="muted" style={{ marginLeft: 8, fontSize: 12 }}>({n.status})</span>
              </div>
            ))}
          </div>
        </div>
      </div>

      <div className="panel" style={{ marginBottom: 16 }}>
        <div className="panel-header">
          <strong>Causation Graph Nodes ({graph?.nodes.length ?? 0})</strong>
          <span className="muted mono">roots={graph?.root_ids.length ?? 0} orphans={graph?.orphan_ids.length ?? 0}</span>
        </div>
        <div className="panel-body">
          <table>
            <thead>
              <tr>
                <th>Event ID</th>
                <th>Stream</th>
                <th>Type</th>
                <th>Causation Parent</th>
                <th>Role</th>
              </tr>
            </thead>
            <tbody>
              {(graph?.nodes ?? []).map((n) => (
                <tr key={n.event_id}>
                  <td className="mono">{n.event_id.slice(0, 18)}</td>
                  <td className="mono">{n.namespace}/{n.stream}</td>
                  <td className="mono">{n.event_type}</td>
                  <td className="mono muted">{n.causation_id || "—"}</td>
                  <td>
                    {n.is_orphan ? (
                      <span className="badge badge-red">orphan</span>
                    ) : n.is_root ? (
                      <span className="badge badge-teal">root</span>
                    ) : (
                      <span className="badge badge-muted">child</span>
                    )}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>

      <div className="panel">
        <div className="panel-header">
          <strong>DLQ Triage &amp; Redrive ({dlqStream}.dlq)</strong>
          <div className="row">
            <input
              value={dlqStream}
              onChange={(e) => setDlqStream(e.target.value)}
              placeholder="stream name"
              style={{ width: 160 }}
            />
            <button className="btn" onClick={() => void loadDlq()}>
              Inspect
            </button>
            <button className="btn btn-primary" onClick={() => void handleRedrive()}>
              Redrive All
            </button>
          </div>
        </div>
        <div className="panel-body">
          {msg && <p className="muted" style={{ marginBottom: 10 }}>{msg}</p>}
          {dlqEntries.length === 0 ? (
            <p className="muted">No dead-lettered events in {dlqStream}.dlq.</p>
          ) : (
            <table>
              <thead>
                <tr>
                  <th>DLQ Seq</th>
                  <th>Type</th>
                  <th>Consumer Group</th>
                  <th>Reason</th>
                </tr>
              </thead>
              <tbody>
                {dlqEntries.map((e) => (
                  <tr key={e.dlq_sequence}>
                    <td className="mono">#{e.dlq_sequence}</td>
                    <td className="mono">{e.event_type}</td>
                    <td className="mono">{e.consumer_group || "—"}</td>
                    <td>{e.reason}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </div>
      </div>
    </div>
  );
}
