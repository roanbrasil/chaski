import { useEffect, useState } from "react";
import {
  Clock,
  Cpu,
  Download,
  Pause,
  Play,
  Plus,
  RefreshCw,
  Search,
  Server,
  Trash2,
  Zap,
} from "lucide-react";
import {
  api,
  BurstSnapshot,
  ClusterStatus,
  ConsumerContract,
  ScheduleRecord,
  SemanticRouteResult,
} from "./api";

export function SchedulesView() {
  const [schedules, setSchedules] = useState<ScheduleRecord[]>([]);
  const [stream, setStream] = useState("ops.ticks");
  const [eventType, setEventType] = useState("ops.watchdog.tick");
  const [cron, setCron] = useState("@every 30s");
  const [maxRuns, setMaxRuns] = useState("");
  const [statusMsg, setStatusMsg] = useState("");

  const load = async () => {
    try {
      const res = await api.listSchedules();
      setSchedules(res.schedules);
    } catch (e) {
      setStatusMsg(String(e));
    }
  };

  useEffect(() => {
    void load();
    const t = setInterval(() => void load(), 3000);
    return () => clearInterval(t);
  }, []);

  const handleCreate = async (e: React.FormEvent) => {
    e.preventDefault();
    setStatusMsg("");
    try {
      const parsedMax = maxRuns.trim() ? Number(maxRuns.trim()) : undefined;
      await api.createSchedule({
        stream,
        event_type: eventType,
        cron,
        max_runs: parsedMax,
        payload: { source: "web-console" },
      });
      setStatusMsg("Schedule created and audited to _sys.timers");
      await load();
    } catch (err) {
      setStatusMsg(String(err));
    }
  };

  return (
    <div className="stack">
      <div className="header-row">
        <div>
          <h2>
            <Clock size={18} /> Recurring Schedules &amp; Workflow Timers
          </h2>
          <p className="muted">
            Durable periodic CloudEvents audited to <code>_sys.timers</code> with missed-fire
            coalescing.
          </p>
        </div>
        <button className="btn" onClick={() => void load()}>
          <RefreshCw size={14} /> Refresh
        </button>
      </div>

      <form className="card form-grid" onSubmit={(e) => void handleCreate(e)}>
        <input
          value={stream}
          onChange={(e) => setStream(e.target.value)}
          placeholder="Target stream (e.g. ops.ticks)"
          required
        />
        <input
          value={eventType}
          onChange={(e) => setEventType(e.target.value)}
          placeholder="Event type (e.g. ops.watchdog.tick)"
          required
        />
        <input
          value={cron}
          onChange={(e) => setCron(e.target.value)}
          placeholder="@every 30s or */5 * * * *"
          required
        />
        <input
          value={maxRuns}
          onChange={(e) => setMaxRuns(e.target.value)}
          placeholder="Max runs (optional)"
        />
        <button className="btn primary" type="submit">
          <Plus size={14} /> Create Schedule
        </button>
      </form>

      {statusMsg && <div className="muted">{statusMsg}</div>}

      <div className="card">
        <table className="table">
          <thead>
            <tr>
              <th>ID</th>
              <th>Target Stream</th>
              <th>Event Type</th>
              <th>Cadence</th>
              <th>Runs</th>
              <th>Status</th>
              <th>Actions</th>
            </tr>
          </thead>
          <tbody>
            {schedules.length === 0 ? (
              <tr>
                <td colSpan={7} className="muted">
                  No recurring schedules registered yet.
                </td>
              </tr>
            ) : (
              schedules.map((s) => (
                <tr key={s.id}>
                  <td className="mono">{s.id}</td>
                  <td className="mono">
                    {s.namespace}/{s.stream}
                  </td>
                  <td className="mono">{s.event_type}</td>
                  <td className="mono">{s.cron ?? `${s.interval_ms}ms`}</td>
                  <td className="mono">
                    {s.run_count}
                    {s.max_runs ? ` / ${s.max_runs}` : ""}
                  </td>
                  <td>
                    <span className={`badge ${s.paused ? "warn" : "ok"}`}>
                      {s.paused ? "paused" : "active"}
                    </span>
                  </td>
                  <td className="row-actions">
                    {s.paused ? (
                      <button
                        className="btn sm"
                        onClick={() => void api.resumeSchedule(s.id).then(load)}
                      >
                        <Play size={12} /> Resume
                      </button>
                    ) : (
                      <button
                        className="btn sm"
                        onClick={() => void api.pauseSchedule(s.id).then(load)}
                      >
                        <Pause size={12} /> Pause
                      </button>
                    )}
                    <button
                      className="btn sm"
                      onClick={() => void api.triggerSchedule(s.id).then(load)}
                    >
                      <Zap size={12} /> Trigger
                    </button>
                    <button
                      className="btn sm danger"
                      onClick={() => void api.deleteSchedule(s.id).then(load)}
                    >
                      <Trash2 size={12} />
                    </button>
                  </td>
                </tr>
              ))
            )}
          </tbody>
        </table>
      </div>
    </div>
  );
}

export function ClusterAndOpsView() {
  const [cluster, setCluster] = useState<ClusterStatus | null>(null);
  const [burst, setBurst] = useState<BurstSnapshot | null>(null);
  const [contracts, setContracts] = useState<ConsumerContract[]>([]);
  const [intent, setIntent] = useState("Customer wants a refund for duplicate invoice charge");
  const [routeRes, setRouteRes] = useState<SemanticRouteResult | null>(null);
  const [auditStream, setAuditStream] = useState("_sys.audit.llm");

  const load = async () => {
    try {
      const [cl, br, ct] = await Promise.all([
        api.clusterStatus(),
        api.aiBurstStatus(),
        api.listContracts().catch(() => ({ contracts: [] })),
      ]);
      setCluster(cl);
      setBurst(br);
      setContracts(ct.contracts ?? []);
    } catch {
      // ignore transient errors
    }
  };

  useEffect(() => {
    void load();
    const t = setInterval(() => void load(), 4000);
    return () => clearInterval(t);
  }, []);

  const runSemantic = async (e: React.FormEvent) => {
    e.preventDefault();
    const res = await api.routeSemantic(intent);
    setRouteRes(res);
  };

  return (
    <div className="stack">
      <div className="header-row">
        <div>
          <h2>
            <Server size={18} /> Raft Cluster, AI Burst, Semantic Lab &amp; Exports
          </h2>
          <p className="muted">
            Control plane for Raft consensus, Token-Storm burst protection, CDC contracts, and
            OTLP/NDJSON exports.
          </p>
        </div>
        <button className="btn" onClick={() => void load()}>
          <RefreshCw size={14} /> Refresh
        </button>
      </div>

      <div className="grid-2">
        <div className="card">
          <h3>
            <Server size={15} /> Raft Consensus Node
          </h3>
          {cluster ? (
            <div className="kv-list">
              <div>
                <span className="muted">Node ID</span>
                <span className="mono">{cluster.node_id}</span>
              </div>
              <div>
                <span className="muted">Role</span>
                <span className="badge ok">{cluster.role}</span>
              </div>
              <div>
                <span className="muted">Term</span>
                <span className="mono">{cluster.current_term}</span>
              </div>
              <div>
                <span className="muted">Leader</span>
                <span className="mono">{cluster.leader_id ?? "none"}</span>
              </div>
              <div>
                <span className="muted">Commit / Last Index</span>
                <span className="mono">
                  {cluster.commit_index} / {cluster.last_log_index}
                </span>
              </div>
            </div>
          ) : (
            <p className="muted">Loading Raft status…</p>
          )}
          <div style={{ marginTop: 12 }}>
            <button
              className="btn sm"
              onClick={() => void api.clusterElect().then(setCluster)}
            >
              <Zap size={12} /> Trigger Election
            </button>
          </div>
        </div>

        <div className="card">
          <h3>
            <Cpu size={15} /> AI Token-Storm Burst Circuit Breaker
          </h3>
          {burst ? (
            <div className="kv-list">
              <div>
                <span className="muted">Circuit State</span>
                <span className={`badge ${burst.circuit_open ? "err" : "ok"}`}>
                  {burst.circuit_open ? "OPEN (shedding Batch)" : "CLOSED"}
                </span>
              </div>
              <div>
                <span className="muted">Window Tokens</span>
                <span className="mono">
                  {burst.window_tokens} / {burst.max_tokens_per_window}
                </span>
              </div>
              <div>
                <span className="muted">Requests Shed</span>
                <span className="mono">{burst.shed_count}</span>
              </div>
            </div>
          ) : (
            <p className="muted">Loading burst telemetry…</p>
          )}
          <div style={{ marginTop: 14, display: "flex", gap: 8, flexWrap: "wrap" }}>
            <a
              className="btn sm"
              href="/admin/v1/traces/otlp?namespace=default"
              target="_blank"
              rel="noreferrer"
            >
              <Download size={12} /> Export OTLP JSON
            </a>
            <input
              value={auditStream}
              onChange={(e) => setAuditStream(e.target.value)}
              style={{ width: 150 }}
            />
            <a
              className="btn sm"
              href={`/admin/v1/audit/export?namespace=default&stream=${encodeURIComponent(auditStream)}`}
              target="_blank"
              rel="noreferrer"
            >
              <Download size={12} /> Export NDJSON
            </a>
          </div>
        </div>
      </div>

      <div className="card">
        <h3>
          <Search size={15} /> Semantic Intent Router Lab
        </h3>
        <form
          onSubmit={(e) => void runSemantic(e)}
          style={{ display: "flex", gap: 8, marginBottom: 12 }}
        >
          <input
            style={{ flex: 1 }}
            value={intent}
            onChange={(e) => setIntent(e.target.value)}
            placeholder="Describe a natural-language task intent..."
          />
          <button className="btn primary" type="submit">
            Route Intent
          </button>
        </form>
        {routeRes && (
          <div>
            <div style={{ marginBottom: 8 }}>
              Selected Agent:{" "}
              <strong className="mono">{routeRes.selected_agent_id ?? "none (below threshold)"}</strong>
            </div>
            <table className="table">
              <thead>
                <tr>
                  <th>Agent ID</th>
                  <th>Cosine Score</th>
                  <th>Capabilities</th>
                </tr>
              </thead>
              <tbody>
                {routeRes.matches.map((m) => (
                  <tr key={m.agent_id}>
                    <td className="mono">{m.agent_id}</td>
                    <td className="mono">{m.score.toFixed(4)}</td>
                    <td className="mono">{m.capabilities.join(", ") || "—"}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </div>

      <div className="card">
        <h3>Consumer-Driven Contracts (CDC)</h3>
        {contracts.length === 0 ? (
          <p className="muted">
            No consumer contracts registered yet. POST to <code>/contracts</code> to protect
            downstream agents from breaking schema changes.
          </p>
        ) : (
          <table className="table">
            <thead>
              <tr>
                <th>Consumer</th>
                <th>Subject</th>
                <th>Required Fields</th>
              </tr>
            </thead>
            <tbody>
              {contracts.map((c) => (
                <tr key={`${c.consumer_id}-${c.subject}`}>
                  <td className="mono">{c.consumer_id}</td>
                  <td className="mono">{c.subject}</td>
                  <td className="mono">{c.required_fields.join(", ")}</td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </div>
    </div>
  );
}
