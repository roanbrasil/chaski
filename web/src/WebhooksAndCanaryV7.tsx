import { useEffect, useState } from "react";
import { Download, Plus, RefreshCw, Split, Trash2, Upload, Webhook } from "lucide-react";
import { api, CanaryPolicy, OutboundWebhookRule } from "./api";

export function WebhooksAndCanaryV7View() {
  const [webhooks, setWebhooks] = useState<OutboundWebhookRule[]>([]);
  const [canaries, setCanaries] = useState<CanaryPolicy[]>([]);
  const [msg, setMsg] = useState("");

  // Webhook form
  const [whStream, setWhStream] = useState("orders");
  const [whUrl, setWhUrl] = useState("https://example.com/webhook");
  const [whFilter, setWhFilter] = useState("order.*");
  const [whSecret, setWhSecret] = useState("");

  // Canary form
  const [canCap, setCanCap] = useState("support.triage");
  const [canWeights, setCanWeights] = useState('{"1.0.0": 80, "2.0.0-canary": 20}');

  // Snapshot form
  const [snapNs, setSnapNs] = useState("default");
  const [snapStream, setSnapStream] = useState("orders");
  const [snapNdjson, setSnapNdjson] = useState("");
  const [restoreTarget, setRestoreTarget] = useState("orders.restored");

  const load = async () => {
    try {
      const [w, c] = await Promise.all([api.listWebhooks(), api.listCanaryPolicies()]);
      setWebhooks(w.webhooks);
      setCanaries(c.policies);
    } catch (err) {
      setMsg(String(err));
    }
  };

  useEffect(() => {
    void load();
    const t = setInterval(() => void load(), 3500);
    return () => clearInterval(t);
  }, []);

  const handleCreateWebhook = async (e: React.FormEvent) => {
    e.preventDefault();
    setMsg("");
    try {
      await api.createWebhook({
        source_stream: whStream,
        target_url: whUrl,
        event_type_filter: whFilter.trim() || undefined,
        signing_secret: whSecret,
      });
      setMsg("Outbound Webhook subscription created.");
      await load();
    } catch (err) {
      setMsg(String(err));
    }
  };

  const handleSetCanary = async (e: React.FormEvent) => {
    e.preventDefault();
    setMsg("");
    try {
      const parsed = JSON.parse(canWeights) as Record<string, number>;
      await api.setCanaryPolicy({
        capability: canCap,
        version_weights: parsed,
      });
      setMsg(`Canary split saved for '${canCap}'.`);
      await load();
    } catch (err) {
      setMsg(String(err));
    }
  };

  const handleExportSnapshot = async () => {
    setMsg("");
    try {
      const data = await api.exportSnapshot(snapNs, snapStream);
      setSnapNdjson(data);
      const count = data.trim() ? data.trim().split("\n").length : 0;
      setMsg(`Exported ${count} events from ${snapNs}/${snapStream}.`);
    } catch (err) {
      setMsg(String(err));
    }
  };

  const handleRestoreSnapshot = async () => {
    setMsg("");
    try {
      const res = await api.restoreSnapshot(snapNs, restoreTarget, snapNdjson);
      setMsg(
        `Restore complete → restored=${res.restored}, deduplicated=${res.deduplicated}, failed=${res.failed}.`
      );
    } catch (err) {
      setMsg(String(err));
    }
  };

  return (
    <div className="stack">
      <div className="header-row">
        <div>
          <h2>
            <Webhook size={18} /> Outbound Webhooks, Canary Splits &amp; Snapshots
          </h2>
          <p className="muted">
            Push stream events to serverless HTTP endpoints with HMAC-SHA256 signing, split agent
            capability traffic across versions, and export/restore portable NDJSON stream archives.
          </p>
        </div>
        <button className="btn" onClick={() => void load()}>
          <RefreshCw size={14} /> Refresh
        </button>
      </div>

      {msg && <div className="muted">{msg}</div>}

      {/* 1. Outbound Webhooks */}
      <div className="card">
        <h3>
          <Webhook size={15} /> Outbound HTTP Push Subscriptions
        </h3>
        <form className="form-grid" onSubmit={(e) => void handleCreateWebhook(e)}>
          <input
            value={whStream}
            onChange={(e) => setWhStream(e.target.value)}
            placeholder="Source stream"
            required
          />
          <input
            value={whUrl}
            onChange={(e) => setWhUrl(e.target.value)}
            placeholder="Target https://..."
            required
          />
          <input
            value={whFilter}
            onChange={(e) => setWhFilter(e.target.value)}
            placeholder="event_type filter (e.g. order.*)"
          />
          <input
            value={whSecret}
            onChange={(e) => setWhSecret(e.target.value)}
            placeholder="HMAC signing secret (optional)"
          />
          <button className="btn primary" type="submit">
            <Plus size={14} /> Create Webhook
          </button>
        </form>
        <table>
          <thead>
            <tr>
              <th>ID</th>
              <th>Source → Target</th>
              <th>Filter / Signed</th>
              <th>Delivered / Failed</th>
              <th>Last Status</th>
              <th>Action</th>
            </tr>
          </thead>
          <tbody>
            {webhooks.length === 0 ? (
              <tr>
                <td colSpan={6} className="muted">
                  No outbound webhooks configured.
                </td>
              </tr>
            ) : (
              webhooks.map((w) => (
                <tr key={w.id}>
                  <td className="mono">{w.id}</td>
                  <td className="mono">
                    {w.source_stream} → {w.target_url}
                  </td>
                  <td className="mono">
                    {w.event_type_filter ?? "*"} • {w.signed ? "HMAC-256" : "unsigned"}
                  </td>
                  <td className="mono">
                    {w.delivered_count} / {w.failed_count}
                  </td>
                  <td className="mono" title={w.last_error ?? undefined}>
                    {w.last_status ?? "—"}
                    {w.last_error ? " • waiting" : ""}
                  </td>
                  <td>
                    <button
                      className="btn danger"
                      onClick={() => void api.deleteWebhook(w.id).then(load)}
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

      {/* 2. Canary & A/B Splits */}
      <div className="card">
        <h3>
          <Split size={15} /> Canary &amp; A/B Traffic Splitting by Agent Version
        </h3>
        <form className="form-grid" onSubmit={(e) => void handleSetCanary(e)}>
          <input
            value={canCap}
            onChange={(e) => setCanCap(e.target.value)}
            placeholder="Capability (e.g. support.triage)"
            required
          />
          <input
            value={canWeights}
            onChange={(e) => setCanWeights(e.target.value)}
            placeholder='{"1.0.0": 80, "2.0.0-canary": 20}'
            required
          />
          <button className="btn primary" type="submit">
            <Plus size={14} /> Save Canary Split
          </button>
        </form>
        <table>
          <thead>
            <tr>
              <th>Namespace / Capability</th>
              <th>Version Weights</th>
              <th>Action</th>
            </tr>
          </thead>
          <tbody>
            {canaries.length === 0 ? (
              <tr>
                <td colSpan={3} className="muted">
                  No canary traffic-splitting policies configured.
                </td>
              </tr>
            ) : (
              canaries.map((c) => (
                <tr key={`${c.namespace}/${c.capability}`}>
                  <td className="mono">
                    {c.namespace}/{c.capability}
                  </td>
                  <td className="mono">{JSON.stringify(c.version_weights)}</td>
                  <td>
                    <button
                      className="btn danger"
                      onClick={() =>
                        void api.deleteCanaryPolicy(c.namespace, c.capability).then(load)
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

      {/* 3. Stream Snapshots & Portable Restore */}
      <div className="card">
        <h3>
          <Download size={15} /> Stream Snapshots &amp; Portable NDJSON Restore
        </h3>
        <div className="form-grid">
          <input
            value={snapNs}
            onChange={(e) => setSnapNs(e.target.value)}
            placeholder="Namespace"
          />
          <input
            value={snapStream}
            onChange={(e) => setSnapStream(e.target.value)}
            placeholder="Source stream to export"
          />
          <button className="btn" type="button" onClick={() => void handleExportSnapshot()}>
            <Download size={14} /> Export NDJSON
          </button>
          <input
            value={restoreTarget}
            onChange={(e) => setRestoreTarget(e.target.value)}
            placeholder="Target stream to restore"
          />
          <button
            className="btn primary"
            type="button"
            onClick={() => void handleRestoreSnapshot()}
          >
            <Upload size={14} /> Restore Snapshot
          </button>
        </div>
        <textarea
          className="mono"
          rows={6}
          style={{ width: "100%", marginTop: 10 }}
          value={snapNdjson}
          onChange={(e) => setSnapNdjson(e.target.value)}
          placeholder="NDJSON snapshot lines appear here (or paste an exported snapshot to restore)..."
        />
      </div>
    </div>
  );
}
