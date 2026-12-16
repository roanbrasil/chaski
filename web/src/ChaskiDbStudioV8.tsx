import { useEffect, useState } from "react";
import { Database, GitFork, RefreshCw, Search, Sparkles, Upload } from "lucide-react";

interface DbNode {
  id: string;
  namespace: string;
  kind: string;
  label: string;
  content: string;
}

interface DbEdge {
  id: string;
  from_id: string;
  to_id: string;
  relation: string;
  weight: number;
}

interface DbStats {
  total_nodes: number;
  total_edges: number;
  hnsw_vectors: number;
  search_queries: number;
  graphrag_queries: number;
  documents_ingested: number;
  facts_superseded: number;
  rag_tokens_served: number;
  avg_query_latency_ms: number;
}

interface GraphRagResult {
  context_text: string;
  estimated_tokens: number;
  ppr_scores: Record<string, number>;
  subgraph: { nodes: DbNode[]; edges: DbEdge[] };
  trace: {
    latency_ms: number;
    seed_hits_count: number;
    ppr_enabled: boolean;
    expanded_nodes: number;
    expanded_edges: number;
    estimated_tokens: number;
  };
}

interface Community {
  community_id: string;
  member_ids: string[];
}

const KIND_COLORS: Record<string, string> = {
  Customer: "#38bdf8",
  Policy: "#f59e0b",
  Contract: "#a78bfa",
  Document: "#34d399",
  Chunk: "#60a5fa",
  Fact: "#f472b6",
};

function colorForKind(kind: string): string {
  return KIND_COLORS[kind] ?? "#94a3b8";
}

export function ChaskiDbStudioV8View() {
  const [stats, setStats] = useState<DbStats | null>(null);
  const [nodes, setNodes] = useState<DbNode[]>([]);
  const [communities, setCommunities] = useState<Community[]>([]);
  const [statusMsg, setStatusMsg] = useState<string>("");

  // GraphRAG Studio state
  const [ragQuery, setRagQuery] = useState("refund policy enterprise SLA");
  const [topK, setTopK] = useState(3);
  const [maxHops, setMaxHops] = useState(2);
  const [mmrLambda, setMmrLambda] = useState(0.7);
  const [usePpr, setUsePpr] = useState(true);
  const [ragResult, setRagResult] = useState<GraphRagResult | null>(null);

  // Quick Ingest state
  const [docTitle, setDocTitle] = useState("Enterprise SLA Handbook");
  const [docText, setDocText] = useState(
    "Enterprise customers receive 15-minute P1 response time and instant refunds under 500 USD without HITL escalation."
  );

  // Quick Node + Edge state
  const [nodeId, setNodeId] = useState("");
  const [nodeKind, setNodeKind] = useState("Entity");
  const [nodeLabel, setNodeLabel] = useState("");
  const [nodeContent, setNodeContent] = useState("");

  const refresh = async () => {
    try {
      const [sRes, nRes, cRes] = await Promise.all([
        fetch("/v1/db/stats").then((r) => r.json()),
        fetch("/v1/db/nodes?namespace=default").then((r) => r.json()),
        fetch("/v1/db/communities?namespace=default").then((r) => r.json()),
      ]);
      setStats(sRes as DbStats);
      setNodes((nRes.nodes as DbNode[]) ?? []);
      setCommunities((cRes.communities as Community[]) ?? []);
    } catch (e) {
      setStatusMsg(`Refresh error: ${String(e)}`);
    }
  };

  useEffect(() => {
    void refresh();
  }, []);

  const runGraphRag = async () => {
    setStatusMsg("");
    try {
      const res = await fetch("/v1/db/rag", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          namespace: "default",
          query: ragQuery,
          top_k: topK,
          max_hops: maxHops,
          use_ppr: usePpr,
          mmr_lambda: mmrLambda,
          max_tokens: 800,
        }),
      });
      const data = (await res.json()) as GraphRagResult;
      setRagResult(data);
      void refresh();
    } catch (e) {
      setStatusMsg(`GraphRAG failed: ${String(e)}`);
    }
  };

  const ingestDoc = async () => {
    setStatusMsg("");
    const res = await fetch("/v1/db/ingest", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        namespace: "default",
        title: docTitle,
        text: docText,
        chunk_size: 240,
        chunk_overlap: 40,
      }),
    });
    const data = await res.json();
    if (res.ok) {
      setStatusMsg(`Ingested '${data.document_id}' (${data.chunk_ids?.length ?? 0} chunks, ${data.edges_created ?? 0} edges)`);
      void refresh();
    } else {
      setStatusMsg(`Ingest error: ${data.error ?? res.status}`);
    }
  };

  const upsertNode = async () => {
    if (!nodeLabel.trim() && !nodeContent.trim()) return;
    const res = await fetch("/v1/db/nodes", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        id: nodeId.trim(),
        namespace: "default",
        kind: nodeKind,
        label: nodeLabel,
        content: nodeContent,
      }),
    });
    if (res.ok) {
      setNodeId("");
      setNodeLabel("");
      setNodeContent("");
      setStatusMsg("Node upserted into HNSW + redb.");
      void refresh();
    }
  };

  const subNodes = ragResult?.subgraph.nodes ?? nodes.slice(0, 14);
  const subEdges = ragResult?.subgraph.edges ?? [];

  // Radial SVG layout for interactive subgraph preview
  const svgW = 540;
  const svgH = 290;
  const cx = svgW / 2;
  const cy = svgH / 2;
  const radius = Math.min(svgW, svgH) * 0.36;
  const posMap = new Map<string, { x: number; y: number }>();
  subNodes.forEach((n, idx) => {
    const angle = (2 * Math.PI * idx) / Math.max(subNodes.length, 1) - Math.PI / 2;
    posMap.set(n.id, {
      x: cx + radius * Math.cos(angle),
      y: cy + radius * Math.sin(angle),
    });
  });

  return (
    <div style={{ display: "flex", flexDirection: "column", gap: 18 }}>
      <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center" }}>
        <div>
          <h2 style={{ margin: 0, display: "flex", alignItems: "center", gap: 8 }}>
            <Database size={20} /> ChaskiDB &amp; GraphRAG Studio
          </h2>
          <p className="muted" style={{ margin: "4px 0 0" }}>
            Embedded redb + Pure-Rust HNSW v2 (Alg-4 + SQ8 + MMR) + Bi-Temporal Knowledge Graph + HippoRAG PPR
          </p>
        </div>
        <div style={{ display: "flex", gap: 8 }}>
          <a className="btn" href="/v1/db/snapshot?namespace=default" target="_blank" rel="noreferrer">
            Export NDJSON
          </a>
          <a className="btn" href="/v1/db/metrics" target="_blank" rel="noreferrer">
            Prometheus
          </a>
          <button className="btn" onClick={() => void refresh()}>
            <RefreshCw size={14} /> Refresh
          </button>
        </div>
      </div>

      {statusMsg && (
        <div className="card" style={{ padding: "10px 14px", borderColor: "#38bdf8" }}>
          {statusMsg}
        </div>
      )}

      {/* KPI Row */}
      <div style={{ display: "grid", gridTemplateColumns: "repeat(auto-fit, minmax(150px, 1fr))", gap: 12 }}>
        <div className="card">
          <div className="muted">Nodes</div>
          <div style={{ fontSize: 22, fontWeight: 700 }}>{stats?.total_nodes ?? 0}</div>
        </div>
        <div className="card">
          <div className="muted">Edges</div>
          <div style={{ fontSize: 22, fontWeight: 700 }}>{stats?.total_edges ?? 0}</div>
        </div>
        <div className="card">
          <div className="muted">HNSW Vectors</div>
          <div style={{ fontSize: 22, fontWeight: 700 }}>{stats?.hnsw_vectors ?? 0}</div>
        </div>
        <div className="card">
          <div className="muted">GraphRAG Queries</div>
          <div style={{ fontSize: 22, fontWeight: 700 }}>{stats?.graphrag_queries ?? 0}</div>
        </div>
        <div className="card">
          <div className="muted">Avg Latency</div>
          <div style={{ fontSize: 22, fontWeight: 700 }}>
            {(stats?.avg_query_latency_ms ?? 0).toFixed(2)} ms
          </div>
        </div>
        <div className="card">
          <div className="muted">Communities</div>
          <div style={{ fontSize: 22, fontWeight: 700 }}>{communities.length}</div>
        </div>
      </div>

      {/* Hybrid GraphRAG Playground + SVG Graph */}
      <div style={{ display: "grid", gridTemplateColumns: "1.1fr 1fr", gap: 16 }}>
        <div className="card" style={{ display: "flex", flexDirection: "column", gap: 10 }}>
          <h3 style={{ margin: 0, display: "flex", alignItems: "center", gap: 6 }}>
            <Sparkles size={16} /> Hybrid GraphRAG Playground
          </h3>
          <div style={{ display: "flex", gap: 8 }}>
            <input
              value={ragQuery}
              onChange={(e) => setRagQuery(e.target.value)}
              placeholder="Ask the knowledge graph..."
              style={{ flex: 1 }}
            />
            <button className="btn btn-primary" onClick={() => void runGraphRag()}>
              <Search size={14} /> Run GraphRAG
            </button>
          </div>
          <div style={{ display: "flex", gap: 12, flexWrap: "wrap", fontSize: 12 }}>
            <label>
              Top-K:{" "}
              <input
                type="number"
                min={1}
                max={20}
                value={topK}
                onChange={(e) => setTopK(Number(e.target.value))}
                style={{ width: 52 }}
              />
            </label>
            <label>
              Hops:{" "}
              <input
                type="number"
                min={0}
                max={5}
                value={maxHops}
                onChange={(e) => setMaxHops(Number(e.target.value))}
                style={{ width: 52 }}
              />
            </label>
            <label>
              MMR λ:{" "}
              <input
                type="number"
                step={0.1}
                min={0}
                max={1}
                value={mmrLambda}
                onChange={(e) => setMmrLambda(Number(e.target.value))}
                style={{ width: 60 }}
              />
            </label>
            <label style={{ display: "flex", alignItems: "center", gap: 4 }}>
              <input
                type="checkbox"
                checked={usePpr}
                onChange={(e) => setUsePpr(e.target.checked)}
              />
              HippoRAG PPR
            </label>
          </div>

          {ragResult && (
            <>
              <div style={{ display: "flex", gap: 12, fontSize: 12 }} className="muted">
                <span>Latency: {ragResult.trace.latency_ms.toFixed(2)} ms</span>
                <span>Seeds: {ragResult.trace.seed_hits_count}</span>
                <span>Nodes: {ragResult.trace.expanded_nodes}</span>
                <span>Edges: {ragResult.trace.expanded_edges}</span>
                <span>~{ragResult.estimated_tokens} tokens</span>
              </div>
              <pre
                style={{
                  margin: 0,
                  padding: 10,
                  background: "#090d16",
                  borderRadius: 8,
                  fontSize: 12,
                  maxHeight: 220,
                  overflow: "auto",
                  whiteSpace: "pre-wrap",
                }}
              >
                {ragResult.context_text}
              </pre>
            </>
          )}
        </div>

        {/* SVG Knowledge Graph Visualizer */}
        <div className="card" style={{ display: "flex", flexDirection: "column", gap: 8 }}>
          <h3 style={{ margin: 0, display: "flex", alignItems: "center", gap: 6 }}>
            <GitFork size={16} /> Knowledge Subgraph ({subNodes.length} nodes, {subEdges.length} edges)
          </h3>
          <svg
            viewBox={`0 0 ${svgW} ${svgH}`}
            style={{ width: "100%", height: 290, background: "#090d16", borderRadius: 8 }}
          >
            {subEdges.map((edge) => {
              const p1 = posMap.get(edge.from_id);
              const p2 = posMap.get(edge.to_id);
              if (!p1 || !p2) return null;
              const mx = (p1.x + p2.x) / 2;
              const my = (p1.y + p2.y) / 2;
              return (
                <g key={edge.id}>
                  <line x1={p1.x} y1={p1.y} x2={p2.x} y2={p2.y} stroke="#475569" strokeWidth={1.5} />
                  <text x={mx} y={my - 4} fill="#94a3b8" fontSize={9} textAnchor="middle">
                    {edge.relation}
                  </text>
                </g>
              );
            })}
            {subNodes.map((node) => {
              const p = posMap.get(node.id);
              if (!p) return null;
              const ppr = ragResult?.ppr_scores?.[node.id] ?? 0;
              const r = 14 + Math.min(ppr * 24, 12);
              return (
                <g key={node.id}>
                  <circle cx={p.x} cy={p.y} r={r} fill={colorForKind(node.kind)} fillOpacity={0.22} stroke={colorForKind(node.kind)} strokeWidth={2} />
                  <text x={p.x} y={p.y + 3} fill="#e2e8f0" fontSize={9} textAnchor="middle" fontWeight={600}>
                    {node.label.slice(0, 14)}
                  </text>
                  <text x={p.x} y={p.y + r + 11} fill="#94a3b8" fontSize={8} textAnchor="middle">
                    {node.kind}{ppr > 0 ? ` (${ppr.toFixed(2)})` : ""}
                  </text>
                </g>
              );
            })}
          </svg>
        </div>
      </div>

      {/* Document Auto-Chunking Ingest + Quick Node Upsert */}
      <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: 16 }}>
        <div className="card" style={{ display: "flex", flexDirection: "column", gap: 8 }}>
          <h3 style={{ margin: 0, display: "flex", alignItems: "center", gap: 6 }}>
            <Upload size={16} /> Document Auto-Chunking Ingest
          </h3>
          <input value={docTitle} onChange={(e) => setDocTitle(e.target.value)} placeholder="Document title" />
          <textarea
            rows={3}
            value={docText}
            onChange={(e) => setDocText(e.target.value)}
            placeholder="Paste document text to auto-chunk & link..."
          />
          <button className="btn btn-primary" onClick={() => void ingestDoc()}>
            Ingest &amp; Chunk Document
          </button>
        </div>

        <div className="card" style={{ display: "flex", flexDirection: "column", gap: 8 }}>
          <h3 style={{ margin: 0 }}>Quick Entity Node Upsert</h3>
          <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: 8 }}>
            <input value={nodeId} onChange={(e) => setNodeId(e.target.value)} placeholder="Node ID (optional)" />
            <input value={nodeKind} onChange={(e) => setNodeKind(e.target.value)} placeholder="Kind (Customer, Policy...)" />
          </div>
          <input value={nodeLabel} onChange={(e) => setNodeLabel(e.target.value)} placeholder="Label" />
          <input value={nodeContent} onChange={(e) => setNodeContent(e.target.value)} placeholder="Content (indexed in HNSW + BM25)" />
          <button className="btn" onClick={() => void upsertNode()}>
            Upsert Node
          </button>
        </div>
      </div>
    </div>
  );
}
