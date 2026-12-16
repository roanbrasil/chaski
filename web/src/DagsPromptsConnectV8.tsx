import { useEffect, useState } from "react";
import { FileText, GitMerge, Play, Plug, Plus, RefreshCw, Trash2 } from "lucide-react";

interface DagNode {
  id: string;
  action: string;
  status: string;
  depends_on: string[];
}

interface DagRecord {
  id: string;
  name: string;
  status: string;
  ready_nodes: string[];
  nodes: DagNode[];
}

interface PromptSummary {
  name: string;
  latest_version: number;
  versions_count: number;
  aliases: Record<string, number>;
}

interface ConnectorRecord {
  id: string;
  source_stream: string;
  config: { kind: string; [k: string]: unknown };
  processed_events: number;
  error_count: number;
  buffered_events: number;
  flushed_batches: number;
  last_manifest_path?: string | null;
}

export function DagsPromptsConnectV8View() {
  const [dags, setDags] = useState<DagRecord[]>([]);
  const [prompts, setPrompts] = useState<PromptSummary[]>([]);
  const [connectors, setConnectors] = useState<ConnectorRecord[]>([]);
  const [msg, setMsg] = useState("");

  // Prompt form
  const [pName, setPName] = useState("support.triage");
  const [pTemplate, setPTemplate] = useState("Classify ticket {{ticket_id}} for {{customer}}.");
  const [pAlias, setPAlias] = useState("production");
  const [renderVars, setRenderVars] = useState('{"ticket_id":"T-101","customer":"Acme"}');
  const [renderedOut, setRenderedOut] = useState("");

  // Connector form
  const [connStream, setConnStream] = useState("orders");
  const [connKind, setConnKind] = useState<"chaski_db_sink" | "lakehouse_sink">("chaski_db_sink");
  const [connTable, setConnTable] = useState("orders_iceberg");

  const refresh = async () => {
    try {
      const [dRes, pRes, cRes] = await Promise.all([
        fetch("/admin/v1/dags").then((r) => r.json()),
        fetch("/admin/v1/prompts").then((r) => r.json()),
        fetch("/admin/v1/connectors").then((r) => r.json()),
      ]);
      setDags((dRes.dags as DagRecord[]) ?? []);
      setPrompts((pRes.prompts as PromptSummary[]) ?? []);
      setConnectors((cRes.connectors as ConnectorRecord[]) ?? []);
    } catch (e) {
      setMsg(`Load error: ${String(e)}`);
    }
  };

  useEffect(() => {
    void refresh();
  }, []);

  const launchSampleDag = async () => {
    const res = await fetch("/admin/v1/dags", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        name: "due-diligence-diamond",
        nodes: [
          { id: "ingest", action: "doc.ingest", depends_on: [] },
          { id: "web_research", action: "agent.web", depends_on: ["ingest"] },
          { id: "sec_filings", action: "agent.sec", depends_on: ["ingest"] },
          { id: "synthesize", action: "agent.report", depends_on: ["web_research", "sec_filings"] },
        ],
      }),
    });
    if (res.ok) {
      setMsg("Started diamond DAG workflow (parallel fan-out/fan-in).");
      void refresh();
    }
  };

  const completeNode = async (dagId: string, nodeId: string) => {
    const res = await fetch(`/admin/v1/dags/${encodeURIComponent(dagId)}/nodes/${encodeURIComponent(nodeId)}/complete`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ output: { ok: true } }),
    });
    if (res.ok) {
      setMsg(`Completed node '${nodeId}' in DAG '${dagId}'.`);
      void refresh();
    }
  };

  const publishPrompt = async () => {
    const res = await fetch("/admin/v1/prompts", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        name: pName,
        template: pTemplate,
        alias: pAlias || undefined,
      }),
    });
    const data = await res.json();
    if (res.ok) {
      setMsg(`Published ${data.name} v${data.version} (sha256:${String(data.sha256).slice(0, 12)})`);
      void refresh();
    } else {
      setMsg(`Prompt error: ${data.error}`);
    }
  };

  const renderPrompt = async (name: string) => {
    try {
      const vars = JSON.parse(renderVars) as Record<string, string>;
      const res = await fetch(`/admin/v1/prompts/${encodeURIComponent(name)}/render`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ ref: "latest", variables: vars, strict: false }),
      });
      const data = await res.json();
      setRenderedOut(res.ok ? `v${data.version} -> ${data.rendered}` : `Error: ${data.error}`);
    } catch (e) {
      setRenderedOut(`Invalid JSON vars: ${String(e)}`);
    }
  };

  const createConnector = async () => {
    const payload =
      connKind === "chaski_db_sink"
        ? { source_stream: connStream, kind: "chaski_db_sink", entity_kind: "StreamEntity" }
        : { source_stream: connStream, kind: "lakehouse_sink", table_name: connTable, format: "iceberg", batch_size: 50 };
    const res = await fetch("/admin/v1/connectors", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    const data = await res.json();
    if (res.ok) {
      setMsg(`Created connector '${data.id}' (${connKind}).`);
      void refresh();
    } else {
      setMsg(`Connector error: ${data.error}`);
    }
  };

  const flushConnector = async (id: string) => {
    const res = await fetch(`/admin/v1/connectors/${encodeURIComponent(id)}/flush`, { method: "POST" });
    const data = await res.json();
    if (res.ok) {
      setMsg(`Flushed ${data.records_written} records -> ${data.manifest_file ?? data.data_file}`);
      void refresh();
    }
  };

  const deleteConnector = async (id: string) => {
    await fetch(`/admin/v1/connectors/${encodeURIComponent(id)}`, { method: "DELETE" });
    void refresh();
  };

  return (
    <div style={{ display: "flex", flexDirection: "column", gap: 18 }}>
      <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center" }}>
        <div>
          <h2 style={{ margin: 0, display: "flex", alignItems: "center", gap: 8 }}>
            <GitMerge size={20} /> DAG Workflows, Prompt Registry &amp; Chaski Connect
          </h2>
          <p className="muted" style={{ margin: "4px 0 0" }}>
            Parallel Fan-Out/Fan-In DAGs (_sys.dags), SHA-256 Pinned Prompts (_sys.prompts) &amp; Streaming RAG / Iceberg Connectors
          </p>
        </div>
        <button className="btn" onClick={() => void refresh()}>
          <RefreshCw size={14} /> Refresh
        </button>
      </div>

      {msg && (
        <div className="card" style={{ padding: "10px 14px", borderColor: "#38bdf8" }}>
          {msg}
        </div>
      )}

      {/* DAG Workflows */}
      <div className="card" style={{ display: "flex", flexDirection: "column", gap: 10 }}>
        <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center" }}>
          <h3 style={{ margin: 0 }}>Event-Driven DAG Workflows ({dags.length})</h3>
          <button className="btn btn-primary" onClick={() => void launchSampleDag()}>
            <Plus size={14} /> Launch Sample Diamond DAG
          </button>
        </div>
        {dags.length === 0 ? (
          <div className="muted">No DAG workflows yet. Launch a sample diamond DAG to test fan-out / fan-in.</div>
        ) : (
          dags.map((dag) => (
            <div key={dag.id} style={{ padding: 10, background: "#090d16", borderRadius: 8 }}>
              <div style={{ display: "flex", justifyContent: "space-between", marginBottom: 8 }}>
                <strong>{dag.name} ({dag.id})</strong>
                <span className="badge">{dag.status}</span>
              </div>
              <div style={{ display: "flex", gap: 8, flexWrap: "wrap" }}>
                {dag.nodes.map((n) => (
                  <div
                    key={n.id}
                    style={{
                      padding: "6px 10px",
                      borderRadius: 6,
                      border: "1px solid #334155",
                      fontSize: 12,
                      display: "flex",
                      alignItems: "center",
                      gap: 6,
                    }}
                  >
                    <span>{n.id}</span>
                    <span className="muted">[{n.status}]</span>
                    {n.status === "ready" && (
                      <button className="btn" style={{ padding: "2px 6px", fontSize: 11 }} onClick={() => void completeNode(dag.id, n.id)}>
                        <Play size={10} /> Complete
                      </button>
                    )}
                  </div>
                ))}
              </div>
            </div>
          ))
        )}
      </div>

      {/* Prompt Registry + Chaski Connect */}
      <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: 16 }}>
        <div className="card" style={{ display: "flex", flexDirection: "column", gap: 8 }}>
          <h3 style={{ margin: 0, display: "flex", alignItems: "center", gap: 6 }}>
            <FileText size={16} /> Versioned Prompt Registry ({prompts.length})
          </h3>
          <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: 8 }}>
            <input value={pName} onChange={(e) => setPName(e.target.value)} placeholder="Prompt name" />
            <input value={pAlias} onChange={(e) => setPAlias(e.target.value)} placeholder="Alias (e.g. production)" />
          </div>
          <textarea rows={2} value={pTemplate} onChange={(e) => setPTemplate(e.target.value)} placeholder="Template with {{var}}" />
          <div style={{ display: "flex", gap: 8 }}>
            <button className="btn btn-primary" onClick={() => void publishPrompt()}>Publish Version</button>
            <input value={renderVars} onChange={(e) => setRenderVars(e.target.value)} style={{ flex: 1 }} />
          </div>
          {renderedOut && (
            <div style={{ padding: 8, background: "#090d16", borderRadius: 6, fontSize: 12 }}>{renderedOut}</div>
          )}
          {prompts.map((p) => (
            <div key={p.name} style={{ display: "flex", justifyContent: "space-between", alignItems: "center", padding: "6px 8px", background: "#090d16", borderRadius: 6, fontSize: 12 }}>
              <div>
                <strong>{p.name}</strong> (v{p.latest_version}) · aliases: {JSON.stringify(p.aliases)}
              </div>
              <button className="btn" style={{ padding: "2px 8px" }} onClick={() => void renderPrompt(p.name)}>
                Render
              </button>
            </div>
          ))}
        </div>

        <div className="card" style={{ display: "flex", flexDirection: "column", gap: 8 }}>
          <h3 style={{ margin: 0, display: "flex", alignItems: "center", gap: 6 }}>
            <Plug size={16} /> Chaski Connect ({connectors.length})
          </h3>
          <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: 8 }}>
            <input value={connStream} onChange={(e) => setConnStream(e.target.value)} placeholder="Source stream" />
            <select value={connKind} onChange={(e) => setConnKind(e.target.value as "chaski_db_sink" | "lakehouse_sink")}>
              <option value="chaski_db_sink">ChaskiDB Sink (Streaming RAG)</option>
              <option value="lakehouse_sink">Iceberg Lakehouse Sink</option>
            </select>
          </div>
          {connKind === "lakehouse_sink" && (
            <input value={connTable} onChange={(e) => setConnTable(e.target.value)} placeholder="Iceberg table name" />
          )}
          <button className="btn btn-primary" onClick={() => void createConnector()}>Create Connector</button>
          {connectors.map((c) => (
            <div key={c.id} style={{ display: "flex", justifyContent: "space-between", alignItems: "center", padding: "6px 8px", background: "#090d16", borderRadius: 6, fontSize: 12 }}>
              <div>
                <strong>{c.id}</strong> ({c.config.kind}) · {c.source_stream} · processed={c.processed_events}
                {c.config.kind === "lakehouse_sink" ? ` · buffered=${c.buffered_events}` : ""}
              </div>
              <div style={{ display: "flex", gap: 6 }}>
                {c.config.kind === "lakehouse_sink" && (
                  <button className="btn" style={{ padding: "2px 8px" }} onClick={() => void flushConnector(c.id)}>
                    Flush
                  </button>
                )}
                <button className="btn" style={{ padding: "2px 6px" }} onClick={() => void deleteConnector(c.id)}>
                  <Trash2 size={12} />
                </button>
              </div>
            </div>
          ))}
        </div>
      </div>
    </div>
  );
}
