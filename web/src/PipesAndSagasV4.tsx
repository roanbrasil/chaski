import { useEffect, useState } from "react";
import { CheckCircle2, GitBranch, Play, Plus, RefreshCw, RotateCcw, Trash2, XCircle } from "lucide-react";
import { api, EventPipeRule, SagaRecord } from "./api";

export function PipesAndSagasView() {
  const [pipes, setPipes] = useState<EventPipeRule[]>([]);
  const [sagas, setSagas] = useState<SagaRecord[]>([]);
  const [srcStream, setSrcStream] = useState("orders.all");
  const [dstStream, setDstStream] = useState("orders.vip");
  const [etFilter, setEtFilter] = useState("order.*");
  const [overrideEt, setOverrideEt] = useState("");
  const [sagaName, setSagaName] = useState("refund_saga");
  const [msg, setMsg] = useState("");

  const load = async () => {
    try {
      const [p, s] = await Promise.all([api.listPipes(), api.listSagas()]);
      setPipes(p.pipes);
      setSagas(s.sagas);
    } catch (err) {
      setMsg(String(err));
    }
  };

  useEffect(() => {
    void load();
    const t = setInterval(() => void load(), 3000);
    return () => clearInterval(t);
  }, []);

  const handleCreatePipe = async (e: React.FormEvent) => {
    e.preventDefault();
    setMsg("");
    try {
      await api.createPipe({
        source_stream: srcStream,
        target_stream: dstStream,
        event_type_filter: etFilter.trim() || undefined,
        override_event_type: overrideEt.trim() || undefined,
      });
      setMsg("Declarative Event Pipe created.");
      await load();
    } catch (err) {
      setMsg(String(err));
    }
  };

  const handleStartRefundSaga = async () => {
    setMsg("");
    try {
      await api.startSaga({
        name: sagaName || "refund_saga",
        steps: [
          { name: "lookup_invoice", action: "billing.lookup_invoice" },
          {
            name: "issue_refund",
            action: "billing.issue_refund",
            compensation: "billing.reverse_refund",
          },
          { name: "send_reply", action: "comms.send_reply" },
        ],
      });
      setMsg("Event-sourced Saga started (persisted to _sys.sagas).");
      await load();
    } catch (err) {
      setMsg(String(err));
    }
  };

  return (
    <div className="stack">
      <div className="header-row">
        <div>
          <h2>
            <GitBranch size={18} /> Declarative Event Pipes &amp; Saga Orchestrator
          </h2>
          <p className="muted">
            Route events declaratively between streams with anti-loop protection, and orchestrate
            event-sourced Sagas with automatic reverse compensation on <code>_sys.sagas</code>.
          </p>
        </div>
        <button className="btn" onClick={() => void load()}>
          <RefreshCw size={14} /> Refresh
        </button>
      </div>

      {msg && <div className="muted">{msg}</div>}

      {/* Declarative Event Pipes */}
      <div className="card">
        <h3>
          <GitBranch size={15} /> Declarative Event Pipes
        </h3>
        <form className="form-grid" onSubmit={(e) => void handleCreatePipe(e)}>
          <input
            value={srcStream}
            onChange={(e) => setSrcStream(e.target.value)}
            placeholder="Source stream"
            required
          />
          <input
            value={dstStream}
            onChange={(e) => setDstStream(e.target.value)}
            placeholder="Target stream"
            required
          />
          <input
            value={etFilter}
            onChange={(e) => setEtFilter(e.target.value)}
            placeholder="event_type filter (e.g. billing.*)"
          />
          <input
            value={overrideEt}
            onChange={(e) => setOverrideEt(e.target.value)}
            placeholder="Override event_type (optional)"
          />
          <button className="btn primary" type="submit">
            <Plus size={14} /> Create Pipe
          </button>
        </form>

        <table className="table" style={{ marginTop: 12 }}>
          <thead>
            <tr>
              <th>ID</th>
              <th>Route</th>
              <th>Filter</th>
              <th>Max Hops</th>
              <th>Forwarded</th>
              <th />
            </tr>
          </thead>
          <tbody>
            {pipes.length === 0 ? (
              <tr>
                <td colSpan={6} className="muted">
                  No event pipes configured.
                </td>
              </tr>
            ) : (
              pipes.map((p) => (
                <tr key={p.id}>
                  <td className="mono">{p.id}</td>
                  <td className="mono">
                    {p.source_stream} &rarr; {p.target_stream}
                  </td>
                  <td className="mono">{p.event_type_filter ?? "*"}</td>
                  <td className="mono">{p.max_hops}</td>
                  <td className="mono">{p.forwarded_count}</td>
                  <td>
                    <button
                      className="btn sm danger"
                      onClick={() => void api.deletePipe(p.id).then(load)}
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

      {/* Event-Sourced Saga Orchestrator */}
      <div className="card">
        <div className="header-row" style={{ marginBottom: 12 }}>
          <h3>
            <RotateCcw size={15} /> Event-Sourced Sagas (<code>_sys.sagas</code>)
          </h3>
          <div style={{ display: "flex", gap: 8 }}>
            <input
              value={sagaName}
              onChange={(e) => setSagaName(e.target.value)}
              placeholder="Saga name"
              style={{ width: 160 }}
            />
            <button className="btn primary sm" onClick={() => void handleStartRefundSaga()}>
              <Play size={12} /> Start Demo Refund Saga
            </button>
          </div>
        </div>

        {sagas.length === 0 ? (
          <p className="muted">No active or completed sagas yet.</p>
        ) : (
          <div className="stack">
            {sagas.map((saga) => (
              <div key={saga.id} className="card" style={{ padding: 12 }}>
                <div className="header-row" style={{ marginBottom: 8 }}>
                  <div>
                    <strong className="mono">{saga.id}</strong> &middot; {saga.name}
                  </div>
                  <span
                    className={`badge ${
                      saga.status === "completed"
                        ? "ok"
                        : saga.status === "escalated"
                          ? "err"
                          : "warn"
                    }`}
                  >
                    {saga.status}
                  </span>
                </div>
                <table className="table">
                  <thead>
                    <tr>
                      <th>Step</th>
                      <th>Action</th>
                      <th>Compensation</th>
                      <th>Status</th>
                      <th>Actions</th>
                    </tr>
                  </thead>
                  <tbody>
                    {saga.steps.map((st) => (
                      <tr key={st.name}>
                        <td className="mono">{st.name}</td>
                        <td className="mono">{st.action}</td>
                        <td className="mono">{st.compensation ?? "—"}</td>
                        <td>
                          <span className="badge">{st.status}</span>
                        </td>
                        <td className="row-actions">
                          {saga.status === "running" && st.status === "in_progress" && (
                            <>
                              <button
                                className="btn sm"
                                onClick={() =>
                                  void api.completeSagaStep(saga.id, st.name).then(load)
                                }
                              >
                                <CheckCircle2 size={12} /> Complete
                              </button>
                              <button
                                className="btn sm danger"
                                onClick={() =>
                                  void api
                                    .failSagaStep(saga.id, st.name, "simulated failure")
                                    .then(load)
                                }
                              >
                                <XCircle size={12} /> Fail
                              </button>
                            </>
                          )}
                          {saga.status === "compensating" && st.status === "compensating" && (
                            <button
                              className="btn sm"
                              onClick={() =>
                                void api.completeSagaCompensation(saga.id, st.name).then(load)
                              }
                            >
                              <RotateCcw size={12} /> Mark Compensated
                            </button>
                          )}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            ))}
          </div>
        )}
      </div>
    </div>
  );
}
