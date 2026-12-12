import { useState } from "react";
import { Brain, Filter, Plus, Search, Trash2 } from "lucide-react";
import { api, MemorySearchHit, StreamInfo, StreamQueryResult } from "./api";

export function MemoryAndQueryView({ streams }: { streams: StreamInfo[] }) {
  // Vector Memory Explorer state
  const [agentId, setAgentId] = useState("triage-agent");
  const [sessionId, setSessionId] = useState("sess-1");
  const [tags, setTags] = useState("policy, billing");
  const [content, setContent] = useState(
    "Enterprise customers receive automatic Stripe refunds under $100"
  );
  const [memQuery, setMemQuery] = useState("How should we handle enterprise refunds?");
  const [hits, setHits] = useState<MemorySearchHit[]>([]);
  const [memMsg, setMemMsg] = useState("");

  // Stream Query Playground state
  const [selectedStream, setSelectedStream] = useState(
    streams[0] ? `${streams[0].namespace}/${streams[0].name}` : "default/_sys.audit.llm"
  );
  const [eventType, setEventType] = useState("");
  const [filterPath, setFilterPath] = useState("");
  const [filterOp, setFilterOp] = useState("eq");
  const [filterValue, setFilterValue] = useState("");
  const [groupBy, setGroupBy] = useState("event_type");
  const [queryResult, setQueryResult] = useState<StreamQueryResult | null>(null);
  const [queryErr, setQueryErr] = useState("");

  const handleUpsertMemory = async (e: React.FormEvent) => {
    e.preventDefault();
    setMemMsg("");
    try {
      const saved = await api.upsertMemory({
        agent_id: agentId,
        session_id: sessionId || undefined,
        content,
        tags: tags
          .split(",")
          .map((t) => t.trim())
          .filter(Boolean),
      });
      setMemMsg(`Saved memory ${saved.id} (audited to _sys.memory)`);
    } catch (err) {
      setMemMsg(String(err));
    }
  };

  const handleSearchMemory = async (e: React.FormEvent) => {
    e.preventDefault();
    setMemMsg("");
    try {
      const res = await api.searchMemory({
        agent_id: agentId || undefined,
        query: memQuery,
        top_k: 8,
        min_similarity: 0.01,
      });
      setHits(res.hits);
      setMemMsg(`Found ${res.count} semantic hit(s)`);
    } catch (err) {
      setMemMsg(String(err));
    }
  };

  const handleDeleteMemory = async (id: string) => {
    await api.deleteMemory(id);
    setHits((prev) => prev.filter((h) => h.entry.id !== id));
  };

  const handleRunQuery = async (e: React.FormEvent) => {
    e.preventDefault();
    setQueryErr("");
    try {
      const [ns, ...rest] = selectedStream.split("/");
      const streamName = rest.length > 0 ? rest.join("/") : ns;
      const namespace = rest.length > 0 ? ns : "default";

      let parsedVal: unknown = filterValue;
      if (filterValue.trim() !== "") {
        try {
          parsedVal = JSON.parse(filterValue);
        } catch {
          parsedVal = filterValue;
        }
      }

      const filters = filterPath.trim()
        ? [{ path: filterPath.trim(), op: filterOp, value: parsedVal }]
        : [];

      const res = await api.queryStream(namespace, streamName, {
        event_type: eventType.trim() || undefined,
        group_by: groupBy.trim() || undefined,
        limit: 50,
        filters,
      });
      setQueryResult(res);
    } catch (err) {
      setQueryErr(String(err));
    }
  };

  return (
    <div className="stack">
      <div className="header-row">
        <div>
          <h2>
            <Brain size={18} /> Vector Memory Explorer &amp; Stream Query Playground
          </h2>
          <p className="muted">
            Store and recall long-term agent memories via cosine similarity, and run structured
            JSON predicate queries + <code>group_by</code> aggregations over any stream.
          </p>
        </div>
      </div>

      {/* Vector Memory Explorer */}
      <div className="card">
        <h3>
          <Brain size={15} /> Agent Long-Term Vector Memory (<code>_sys.memory</code>)
        </h3>
        <form className="form-grid" onSubmit={(e) => void handleUpsertMemory(e)}>
          <input
            value={agentId}
            onChange={(e) => setAgentId(e.target.value)}
            placeholder="Agent ID"
            required
          />
          <input
            value={sessionId}
            onChange={(e) => setSessionId(e.target.value)}
            placeholder="Session ID (optional)"
          />
          <input
            value={tags}
            onChange={(e) => setTags(e.target.value)}
            placeholder="Tags (comma-separated)"
          />
          <input
            value={content}
            onChange={(e) => setContent(e.target.value)}
            placeholder="Memory text..."
            required
          />
          <button className="btn primary" type="submit">
            <Plus size={14} /> Upsert Memory
          </button>
        </form>

        <form
          onSubmit={(e) => void handleSearchMemory(e)}
          style={{ display: "flex", gap: 8, marginTop: 12, marginBottom: 12 }}
        >
          <input
            style={{ flex: 1 }}
            value={memQuery}
            onChange={(e) => setMemQuery(e.target.value)}
            placeholder="Semantic recall query..."
          />
          <button className="btn" type="submit">
            <Search size={14} /> Semantic Search
          </button>
        </form>

        {memMsg && <div className="muted" style={{ marginBottom: 8 }}>{memMsg}</div>}

        {hits.length > 0 && (
          <table className="table">
            <thead>
              <tr>
                <th>ID</th>
                <th>Score</th>
                <th>Agent / Session</th>
                <th>Tags</th>
                <th>Content</th>
                <th />
              </tr>
            </thead>
            <tbody>
              {hits.map((h) => (
                <tr key={h.entry.id}>
                  <td className="mono">{h.entry.id}</td>
                  <td className="mono">{h.score.toFixed(4)}</td>
                  <td className="mono">
                    {h.entry.agent_id}
                    {h.entry.session_id ? ` / ${h.entry.session_id}` : ""}
                  </td>
                  <td className="mono">{h.entry.tags.join(", ") || "—"}</td>
                  <td>{h.entry.content}</td>
                  <td>
                    <button
                      className="btn sm danger"
                      onClick={() => void handleDeleteMemory(h.entry.id)}
                    >
                      <Trash2 size={12} />
                    </button>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </div>

      {/* Stream Query Playground */}
      <div className="card">
        <h3>
          <Filter size={15} /> Stream Query &amp; Aggregation Playground
        </h3>
        <form className="form-grid" onSubmit={(e) => void handleRunQuery(e)}>
          <input
            list="stream-options"
            value={selectedStream}
            onChange={(e) => setSelectedStream(e.target.value)}
            placeholder="namespace/stream"
            required
          />
          <datalist id="stream-options">
            {streams.map((s) => (
              <option key={`${s.namespace}/${s.name}`} value={`${s.namespace}/${s.name}`} />
            ))}
          </datalist>
          <input
            value={eventType}
            onChange={(e) => setEventType(e.target.value)}
            placeholder="event_type (optional)"
          />
          <input
            value={filterPath}
            onChange={(e) => setFilterPath(e.target.value)}
            placeholder="JSON path (e.g. amount)"
          />
          <select value={filterOp} onChange={(e) => setFilterOp(e.target.value)}>
            <option value="eq">eq</option>
            <option value="neq">neq</option>
            <option value="gt">gt</option>
            <option value="gte">gte</option>
            <option value="lt">lt</option>
            <option value="lte">lte</option>
            <option value="contains">contains</option>
            <option value="exists">exists</option>
          </select>
          <input
            value={filterValue}
            onChange={(e) => setFilterValue(e.target.value)}
            placeholder='Value (e.g. 100 or "eu")'
          />
          <input
            value={groupBy}
            onChange={(e) => setGroupBy(e.target.value)}
            placeholder="group_by (e.g. event_type)"
          />
          <button className="btn primary" type="submit">
            <Search size={14} /> Run Query
          </button>
        </form>

        {queryErr && <div className="muted" style={{ marginTop: 8 }}>{queryErr}</div>}

        {queryResult && (
          <div style={{ marginTop: 12 }}>
            <div className="muted" style={{ marginBottom: 8 }}>
              Scanned <strong>{queryResult.scanned}</strong> events &middot; Matched{" "}
              <strong>{queryResult.matched}</strong>
            </div>

            {queryResult.groups && Object.keys(queryResult.groups).length > 0 && (
              <div style={{ display: "flex", gap: 8, flexWrap: "wrap", marginBottom: 12 }}>
                {Object.entries(queryResult.groups).map(([bucket, count]) => (
                  <span key={bucket} className="badge ok">
                    {bucket}: {count}
                  </span>
                ))}
              </div>
            )}

            <table className="table">
              <thead>
                <tr>
                  <th>Seq</th>
                  <th>Event ID</th>
                  <th>Type</th>
                  <th>Sender</th>
                  <th>Payload</th>
                </tr>
              </thead>
              <tbody>
                {queryResult.events.map((ev) => (
                  <tr key={`${ev.partition}-${ev.sequence}`}>
                    <td className="mono">{ev.sequence}</td>
                    <td className="mono">{ev.id}</td>
                    <td className="mono">{ev.event_type}</td>
                    <td className="mono">{ev.sender || "—"}</td>
                    <td className="mono" style={{ maxWidth: 420, overflow: "hidden", textOverflow: "ellipsis" }}>
                      {JSON.stringify(ev.payload)}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </div>
    </div>
  );
}
