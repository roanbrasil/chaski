import { useEffect, useState } from "react";
import { CheckCircle2, DollarSign, Play, Plus, RefreshCw, Scale, XCircle } from "lucide-react";
import { api, BudgetSnapshot, EvalReport } from "./api";

export function EvalAndBudgetsV6View() {
  const [history, setHistory] = useState<EvalReport[]>([]);
  const [budgets, setBudgets] = useState<BudgetSnapshot[]>([]);
  const [latestEval, setLatestEval] = useState<EvalReport | null>(null);
  const [msg, setMsg] = useState("");

  // Eval form
  const [evalName, setEvalName] = useState("release-gate");
  const [baseline, setBaseline] = useState("triage.baseline");
  const [candidate, setCandidate] = useState("triage.candidate");
  const [minPass, setMinPass] = useState("0.95");
  const [ignoreFields, setIgnoreFields] = useState("latency_ms");

  // Budget form
  const [budgetId, setBudgetId] = useState("tenant-acme");
  const [maxUsd, setMaxUsd] = useState("10.0");
  const [maxTokens, setMaxTokens] = useState("100000");

  // Reserve/Settle quick test
  const [resBudgetId, setResBudgetId] = useState("tenant-acme");
  const [resId, setResId] = useState("call-1");
  const [estUsd, setEstUsd] = useState("0.50");
  const [estTok, setEstTok] = useState("500");

  const load = async () => {
    try {
      const [h, b] = await Promise.all([api.listEvalHistory(), api.listBudgets()]);
      setHistory(h.reports);
      setBudgets(b.budgets);
    } catch (err) {
      setMsg(String(err));
    }
  };

  useEffect(() => {
    void load();
    const t = setInterval(() => void load(), 3500);
    return () => clearInterval(t);
  }, []);

  const handleRunEval = async (e: React.FormEvent) => {
    e.preventDefault();
    setMsg("");
    try {
      const ignore = ignoreFields
        .split(",")
        .map((s) => s.trim())
        .filter(Boolean);
      const rep = await api.runEvalCompare({
        name: evalName || "release-gate",
        baseline_stream: baseline,
        candidate_stream: candidate,
        ignore_fields: ignore,
        min_pass_rate: Number(minPass) || 0.95,
      });
      setLatestEval(rep);
      setMsg(
        rep.gate_passed
          ? `Eval gate PASSED (${(rep.pass_rate * 100).toFixed(1)}%).`
          : `Eval gate FAILED (${(rep.pass_rate * 100).toFixed(1)}% < ${(rep.min_pass_rate * 100).toFixed(1)}%).`
      );
      await load();
    } catch (err) {
      setMsg(String(err));
    }
  };

  const handleUpsertBudget = async (e: React.FormEvent) => {
    e.preventDefault();
    setMsg("");
    try {
      await api.upsertBudget({
        budget_id: budgetId,
        max_usd: Number(maxUsd) || 0,
        max_tokens: Number(maxTokens) || 0,
      });
      setMsg(`Budget '${budgetId}' saved.`);
      await load();
    } catch (err) {
      setMsg(String(err));
    }
  };

  const handleReserve = async () => {
    setMsg("");
    try {
      await api.reserveBudget(resBudgetId, {
        reservation_id: resId,
        estimated_usd: Number(estUsd) || 0,
        estimated_tokens: Number(estTok) || 0,
      });
      setMsg(`Reserved '${resId}' against '${resBudgetId}'.`);
      await load();
    } catch (err) {
      setMsg(String(err));
    }
  };

  const handleSettle = async () => {
    setMsg("");
    try {
      await api.settleBudget(resBudgetId, {
        reservation_id: resId,
        actual_usd: Number(estUsd) || 0,
        actual_tokens: Number(estTok) || 0,
      });
      setMsg(`Settled '${resId}' against '${resBudgetId}'.`);
      await load();
    } catch (err) {
      setMsg(String(err));
    }
  };

  const handleRelease = async () => {
    setMsg("");
    try {
      await api.releaseBudget(resBudgetId, resId);
      setMsg(`Released '${resId}' from '${resBudgetId}'.`);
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
            <Scale size={18} /> Eval Drift Gate &amp; Two-Phase Budget Guard
          </h2>
          <p className="muted">
            Run baseline-vs-candidate semantic drift evaluations (persisted to{" "}
            <code>_sys.evals</code>) and manage two-phase USD/token budget reservations (
            <code>_sys.budgets</code>) for parallel fan-out agents.
          </p>
        </div>
        <button className="btn" onClick={() => void load()}>
          <RefreshCw size={14} /> Refresh
        </button>
      </div>

      {msg && <div className="muted">{msg}</div>}

      {/* 1. Eval Drift Gate */}
      <div className="card">
        <h3>
          <Scale size={15} /> Baseline vs Candidate Eval Drift Gate
        </h3>
        <form className="form-grid" onSubmit={(e) => void handleRunEval(e)}>
          <input
            value={evalName}
            onChange={(e) => setEvalName(e.target.value)}
            placeholder="Eval name"
          />
          <input
            value={baseline}
            onChange={(e) => setBaseline(e.target.value)}
            placeholder="Baseline stream"
            required
          />
          <input
            value={candidate}
            onChange={(e) => setCandidate(e.target.value)}
            placeholder="Candidate stream"
            required
          />
          <input
            value={ignoreFields}
            onChange={(e) => setIgnoreFields(e.target.value)}
            placeholder="Ignore fields (comma-sep)"
          />
          <input
            value={minPass}
            onChange={(e) => setMinPass(e.target.value)}
            placeholder="Min pass rate (0..1)"
          />
          <button className="btn primary" type="submit">
            <Play size={14} /> Run Eval Gate
          </button>
        </form>

        {latestEval && (
          <div className="stack" style={{ marginTop: 12 }}>
            <div className="mono">
              {latestEval.gate_passed ? (
                <span className="badge ok">
                  <CheckCircle2 size={12} /> PASS ({(latestEval.pass_rate * 100).toFixed(1)}%)
                </span>
              ) : (
                <span className="badge err">
                  <XCircle size={12} /> FAIL ({(latestEval.pass_rate * 100).toFixed(1)}%)
                </span>
              )}{" "}
              • matched {latestEval.matched_cases}/{latestEval.total_cases} • drifted{" "}
              {latestEval.drifted_cases} • missing {latestEval.missing_in_candidate}
            </div>
            {latestEval.drifts.length > 0 && (
              <table>
                <thead>
                  <tr>
                    <th>Case Key</th>
                    <th>Kind</th>
                    <th>Changed Fields</th>
                  </tr>
                </thead>
                <tbody>
                  {latestEval.drifts.map((d) => (
                    <tr key={`${d.case_key}-${d.kind}`}>
                      <td className="mono">{d.case_key}</td>
                      <td className="mono">{d.kind}</td>
                      <td className="mono">
                        {d.changed_fields
                          .map(
                            (f) =>
                              `${f.field}: ${JSON.stringify(f.baseline)} → ${JSON.stringify(f.candidate)}`
                          )
                          .join("; ") || "—"}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            )}
          </div>
        )}

        <h4 style={{ marginTop: 16 }}>Evaluation History (_sys.evals)</h4>
        <table>
          <thead>
            <tr>
              <th>Name</th>
              <th>Baseline → Candidate</th>
              <th>Pass Rate</th>
              <th>Gate</th>
            </tr>
          </thead>
          <tbody>
            {history.length === 0 ? (
              <tr>
                <td colSpan={4} className="muted">
                  No evaluation runs recorded yet.
                </td>
              </tr>
            ) : (
              history.map((r) => (
                <tr key={r.eval_id}>
                  <td className="mono">{r.name}</td>
                  <td className="mono">
                    {r.baseline_stream} → {r.candidate_stream}
                  </td>
                  <td className="mono">
                    {(r.pass_rate * 100).toFixed(1)}% ({r.matched_cases}/{r.total_cases})
                  </td>
                  <td>
                    <span className={`badge ${r.gate_passed ? "ok" : "err"}`}>
                      {r.gate_passed ? "PASS" : "FAIL"}
                    </span>
                  </td>
                </tr>
              ))
            )}
          </tbody>
        </table>
      </div>

      {/* 2. Two-Phase Budget Guard */}
      <div className="card">
        <h3>
          <DollarSign size={15} /> Two-Phase Budget Reservation &amp; Settlement Guard
        </h3>
        <form className="form-grid" onSubmit={(e) => void handleUpsertBudget(e)}>
          <input
            value={budgetId}
            onChange={(e) => setBudgetId(e.target.value)}
            placeholder="Budget ID (e.g. tenant-acme)"
            required
          />
          <input
            value={maxUsd}
            onChange={(e) => setMaxUsd(e.target.value)}
            placeholder="Max USD"
          />
          <input
            value={maxTokens}
            onChange={(e) => setMaxTokens(e.target.value)}
            placeholder="Max Tokens"
          />
          <button className="btn primary" type="submit">
            <Plus size={14} /> Save Budget
          </button>
        </form>

        <div className="form-grid" style={{ marginTop: 10 }}>
          <input
            value={resBudgetId}
            onChange={(e) => setResBudgetId(e.target.value)}
            placeholder="Budget ID"
          />
          <input
            value={resId}
            onChange={(e) => setResId(e.target.value)}
            placeholder="Reservation ID"
          />
          <input value={estUsd} onChange={(e) => setEstUsd(e.target.value)} placeholder="USD" />
          <input value={estTok} onChange={(e) => setEstTok(e.target.value)} placeholder="Tokens" />
          <div style={{ display: "flex", gap: 6 }}>
            <button className="btn" type="button" onClick={() => void handleReserve()}>
              Reserve
            </button>
            <button className="btn primary" type="button" onClick={() => void handleSettle()}>
              Settle
            </button>
            <button className="btn danger" type="button" onClick={() => void handleRelease()}>
              Release
            </button>
          </div>
        </div>

        <table>
          <thead>
            <tr>
              <th>Budget ID</th>
              <th>USD (Spent / Reserved / Cap)</th>
              <th>Tokens (Spent / Reserved / Cap)</th>
              <th>Active Res.</th>
            </tr>
          </thead>
          <tbody>
            {budgets.length === 0 ? (
              <tr>
                <td colSpan={4} className="muted">
                  No budgets configured.
                </td>
              </tr>
            ) : (
              budgets.map((b) => (
                <tr key={b.budget_id}>
                  <td className="mono">{b.budget_id}</td>
                  <td className="mono">
                    ${b.spent_usd.toFixed(3)} / ${b.reserved_usd.toFixed(3)} / $
                    {b.max_usd.toFixed(2)}
                  </td>
                  <td className="mono">
                    {b.spent_tokens} / {b.reserved_tokens} / {b.max_tokens}
                  </td>
                  <td className="mono">{b.active_reservations}</td>
                </tr>
              ))
            )}
          </tbody>
        </table>
      </div>
    </div>
  );
}
