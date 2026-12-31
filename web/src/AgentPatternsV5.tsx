import { useEffect, useState } from "react";
import {
  Filter,
  Layers,
  Plus,
  RefreshCw,
  ShieldCheck,
  Sparkles,
  Trash2,
} from "lucide-react";
import {
  api,
  CoalescingWindowRule,
  CompiledContextPack,
  GatherBarrier,
  ReflectionPolicy,
} from "./api";

export function AgentPatternsV5View() {
  const [windows, setWindows] = useState<CoalescingWindowRule[]>([]);
  const [gathers, setGathers] = useState<GatherBarrier[]>([]);
  const [policies, setPolicies] = useState<ReflectionPolicy[]>([]);
  const [msg, setMsg] = useState("");

  // Coalescing Window form
  const [winSrc, setWinSrc] = useState("raw.clicks");
  const [winDst, setWinDst] = useState("batches.clicks");
  const [winMaxEvts, setWinMaxEvts] = useState("10");
  const [winDebounce, setWinDebounce] = useState("500");

  // Scatter-Gather form
  const [gatherTarget, setGatherTarget] = useState("gather.results");
  const [gatherContribs, setGatherContribs] = useState("pricing,fraud,inventory");

  // Context Compiler form
  const [ctxStream, setCtxStream] = useState("orders");
  const [ctxQuery, setCtxQuery] = useState("refund policy");
  const [ctxBudget, setCtxBudget] = useState("1200");
  const [compiled, setCompiled] = useState<CompiledContextPack | null>(null);

  // Reflection Policy form
  const [refSrc, setRefSrc] = useState("orders-strict");
  const [refRepair, setRefRepair] = useState("orders-repair");
  const [refMax, setRefMax] = useState("3");

  const load = async () => {
    try {
      const [w, g, r] = await Promise.all([
        api.listWindows(),
        api.listGathers(),
        api.listReflectionPolicies(),
      ]);
      setWindows(w.windows);
      setGathers(g.gathers);
      setPolicies(r.policies);
    } catch (err) {
      setMsg(String(err));
    }
  };

  useEffect(() => {
    void load();
    const t = setInterval(() => void load(), 3500);
    return () => clearInterval(t);
  }, []);

  const handleCreateWindow = async (e: React.FormEvent) => {
    e.preventDefault();
    setMsg("");
    try {
      await api.createWindow({
        source_stream: winSrc,
        target_stream: winDst,
        max_events: Number(winMaxEvts) || 10,
        debounce_ms: Number(winDebounce) || 500,
      });
      setMsg("Coalescing Window rule created.");
      await load();
    } catch (err) {
      setMsg(String(err));
    }
  };

  const handleCreateGather = async (e: React.FormEvent) => {
    e.preventDefault();
    setMsg("");
    try {
      const expected = gatherContribs
        .split(",")
        .map((s) => s.trim())
        .filter(Boolean);
      await api.createGather({
        correlation_id: `gather-${Date.now()}`,
        target_stream: gatherTarget,
        expected_sources: expected,
        timeout_ms: 30_000,
      });
      setMsg("Scatter-Gather barrier opened.");
      await load();
    } catch (err) {
      setMsg(String(err));
    }
  };

  const handleCompileContext = async (e: React.FormEvent) => {
    e.preventDefault();
    setMsg("");
    try {
      const res = await api.compileContext({
        stream: ctxStream.trim() || undefined,
        query: ctxQuery.trim() || undefined,
        max_tokens: Number(ctxBudget) || 1200,
        include_tasks: true,
        include_sagas: true,
      });
      setCompiled(res);
    } catch (err) {
      setMsg(String(err));
    }
  };

  const handleRegisterReflection = async (e: React.FormEvent) => {
    e.preventDefault();
    setMsg("");
    try {
      await api.registerReflectionPolicy({
        source_stream: refSrc,
        repair_stream: refRepair,
        max_repair_attempts: Number(refMax) || 3,
      });
      setMsg("Schema Reflection Policy registered.");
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
            <Layers size={18} /> Agent Patterns v5 &amp; Context Compiler
          </h2>
          <p className="muted">
            Manage Event Coalescing Windows, Scatter-Gather Barriers, Schema Reflection Loops, and
            test Token-Budgeted Context Compilation directly from the broker.
          </p>
        </div>
        <button className="btn" onClick={() => void load()}>
          <RefreshCw size={14} /> Refresh
        </button>
      </div>

      {msg && <div className="muted">{msg}</div>}

      {/* 1. Event Coalescing Windows */}
      <div className="card">
        <h3>
          <Filter size={15} /> Event Coalescing &amp; Debounce Windows
        </h3>
        <form className="form-grid" onSubmit={(e) => void handleCreateWindow(e)}>
          <input
            value={winSrc}
            onChange={(e) => setWinSrc(e.target.value)}
            placeholder="Source stream"
            required
          />
          <input
            value={winDst}
            onChange={(e) => setWinDst(e.target.value)}
            placeholder="Target batch stream"
            required
          />
          <input
            value={winMaxEvts}
            onChange={(e) => setWinMaxEvts(e.target.value)}
            placeholder="Max events"
          />
          <input
            value={winDebounce}
            onChange={(e) => setWinDebounce(e.target.value)}
            placeholder="Debounce ms"
          />
          <button className="btn primary" type="submit">
            <Plus size={14} /> Create Window
          </button>
        </form>
        <table>
          <thead>
            <tr>
              <th>Rule ID</th>
              <th>Source → Target</th>
              <th>Config</th>
              <th>Batches / Events</th>
              <th>Action</th>
            </tr>
          </thead>
          <tbody>
            {windows.length === 0 ? (
              <tr>
                <td colSpan={5} className="muted">
                  No coalescing windows configured.
                </td>
              </tr>
            ) : (
              windows.map((w) => (
                <tr key={w.id}>
                  <td className="mono">{w.id.slice(0, 12)}</td>
                  <td className="mono">
                    {w.source_stream} → {w.target_stream}
                  </td>
                  <td className="mono">
                    max={w.max_items}, debounce={w.debounce_ms}ms
                  </td>
                  <td className="mono">
                    {w.flushed_batches_count} / {w.accepted_count}
                  </td>
                  <td>
                    <button
                      className="btn danger"
                      onClick={() => void api.deleteWindow(w.id).then(load)}
                    >
                      <Trash2 size={13} />
                    </button>
                  </td>
                </tr>
              ))
            )}
          </tbody>
        </table>
      </div>

      {/* 2. Scatter-Gather Barriers */}
      <div className="card">
        <h3>
          <Layers size={15} /> Scatter-Gather / Fan-In Barriers
        </h3>
        <form className="form-grid" onSubmit={(e) => void handleCreateGather(e)}>
          <input
            value={gatherTarget}
            onChange={(e) => setGatherTarget(e.target.value)}
            placeholder="Target output stream"
            required
          />
          <input
            value={gatherContribs}
            onChange={(e) => setGatherContribs(e.target.value)}
            placeholder="Expected contributors (comma-separated)"
            required
          />
          <button className="btn primary" type="submit">
            <Plus size={14} /> Open Barrier
          </button>
        </form>
        <table>
          <thead>
            <tr>
              <th>Barrier ID</th>
              <th>Target Stream</th>
              <th>Contributors</th>
              <th>Status</th>
            </tr>
          </thead>
          <tbody>
            {gathers.length === 0 ? (
              <tr>
                <td colSpan={4} className="muted">
                  No active or recent scatter-gather barriers.
                </td>
              </tr>
            ) : (
              gathers.map((g) => (
                <tr key={g.id}>
                  <td className="mono">{g.id.slice(0, 12)}</td>
                  <td className="mono">{g.target_stream}</td>
                  <td className="mono">
                    {Object.keys(g.contributions ?? {}).length} / {(g.expected_sources ?? []).length}{" "}
                    ({(g.expected_sources ?? []).join(", ")})
                  </td>
                  <td>
                    <span className="badge">{g.status}</span>
                  </td>
                </tr>
              ))
            )}
          </tbody>
        </table>
      </div>

      {/* 3. Schema Reflection Guard Policies */}
      <div className="card">
        <h3>
          <ShieldCheck size={15} /> Schema-Guided Self-Correction / Reflection Policies
        </h3>
        <form className="form-grid" onSubmit={(e) => void handleRegisterReflection(e)}>
          <input
            value={refSrc}
            onChange={(e) => setRefSrc(e.target.value)}
            placeholder="Schema-enforced source stream"
            required
          />
          <input
            value={refRepair}
            onChange={(e) => setRefRepair(e.target.value)}
            placeholder="Repair stream"
            required
          />
          <input
            value={refMax}
            onChange={(e) => setRefMax(e.target.value)}
            placeholder="Max repair attempts"
          />
          <button className="btn primary" type="submit">
            <Plus size={14} /> Register Policy
          </button>
        </form>
        <table>
          <thead>
            <tr>
              <th>Namespace / Source</th>
              <th>Repair Stream</th>
              <th>DLQ Stream</th>
              <th>Max Attempts</th>
              <th>Action</th>
            </tr>
          </thead>
          <tbody>
            {policies.length === 0 ? (
              <tr>
                <td colSpan={5} className="muted">
                  No schema reflection policies configured.
                </td>
              </tr>
            ) : (
              policies.map((p) => (
                <tr key={`${p.namespace}/${p.source_stream}`}>
                  <td className="mono">
                    {p.namespace}/{p.source_stream}
                  </td>
                  <td className="mono">{p.repair_stream}</td>
                  <td className="mono">{p.dlq_stream}</td>
                  <td className="mono">{p.max_repair_attempts}</td>
                  <td>
                    <button
                      className="btn danger"
                      onClick={() =>
                        void api.deleteReflectionPolicy(p.namespace, p.source_stream).then(load)
                      }
                    >
                      <Trash2 size={13} />
                    </button>
                  </td>
                </tr>
              ))
            )}
          </tbody>
        </table>
      </div>

      {/* 4. Context Engineering Compiler Playground */}
      <div className="card">
        <h3>
          <Sparkles size={15} /> Context Engineering Compiler Playground
        </h3>
        <form className="form-grid" onSubmit={(e) => void handleCompileContext(e)}>
          <input
            value={ctxStream}
            onChange={(e) => setCtxStream(e.target.value)}
            placeholder="Stream (optional)"
          />
          <input
            value={ctxQuery}
            onChange={(e) => setCtxQuery(e.target.value)}
            placeholder="Semantic memory query (optional)"
          />
          <input
            value={ctxBudget}
            onChange={(e) => setCtxBudget(e.target.value)}
            placeholder="Max tokens"
          />
          <button className="btn primary" type="submit">
            <Sparkles size={14} /> Compile Context Pack
          </button>
        </form>
        {compiled && (
          <div className="stack" style={{ marginTop: 12 }}>
            <div className="mono muted">
              Budget: {compiled.estimated_tokens} / {compiled.max_tokens} tokens • Sections:{" "}
              {compiled.sections.length} • Truncated: {compiled.truncated_items}
            </div>
            <pre className="code-block" style={{ maxHeight: 260, overflow: "auto" }}>
              {compiled.rendered_prompt || "(empty context pack)"}
            </pre>
          </div>
        )}
      </div>
    </div>
  );
}
