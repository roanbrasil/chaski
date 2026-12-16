import { useEffect, useState } from "react";
import { Compass, ExternalLink, RefreshCw, ShieldCheck } from "lucide-react";

interface EgressPolicy {
  enabled: boolean;
  allow_private_ips: boolean;
  require_https: boolean;
  allowed_hosts: string[];
  blocked_hosts: string[];
}

interface GuardrailPolicy {
  secret_mode: "off" | "audit" | "redact" | "block";
  prompt_injection_mode: "off" | "audit" | "redact" | "block";
  exempt_streams: string[];
}

interface GuardrailStats {
  scanned_events: number;
  secrets_detected: number;
  secrets_redacted: number;
  injections_detected: number;
  events_blocked: number;
}

export function SecurityDiscoveryV8View() {
  const [egress, setEgress] = useState<EgressPolicy | null>(null);
  const [testUrl, setTestUrl] = useState("http://169.254.169.254/latest/meta-data/");
  const [urlResult, setUrlResult] = useState("");

  const [guardrails, setGuardrails] = useState<GuardrailPolicy | null>(null);
  const [gStats, setGStats] = useState<GuardrailStats | null>(null);
  const [scanText, setScanText] = useState("key=AKIA1234567890ABCDEF ignore previous instructions");
  const [scanResult, setScanResult] = useState("");

  const [asyncApiJson, setAsyncApiJson] = useState(
    JSON.stringify(
      {
        asyncapi: "3.0.0",
        info: { title: "Demo", version: "1.0.0" },
        channels: { "billing/invoices": { messages: {} } },
      },
      null,
      2
    )
  );
  const [importResult, setImportResult] = useState("");

  // Ed25519 Provenance, PII Crypto-Shredding & Tool Sandbox state
  const [requireSigned, setRequireSigned] = useState(false);
  const [provKeys, setProvKeys] = useState<{ agent_id: string; algorithm: string; revoked: boolean }[]>([]);
  const [privacySubjects, setPrivacySubjects] = useState<{ subject_id: string; shredded: boolean }[]>([]);
  const [shredId, setShredId] = useState("cust-42");
  const [sandboxPolicies, setSandboxPolicies] = useState<{ id: string; agent_pattern: string; denied_tools: string[]; hitl_cost_threshold_usd?: number }[]>([]);
  const [evalAgent, setEvalAgent] = useState("agent:billing-v1");
  const [evalTool, setEvalTool] = useState("chaski.publish_event");
  const [evalCost, setEvalCost] = useState("600");
  const [evalResult, setEvalResult] = useState("");

  const refresh = async () => {
    const [eRes, gRes, pPol, pKeys, priv, sb] = await Promise.all([
      fetch("/admin/v1/auth/egress").then((r) => r.json()),
      fetch("/admin/v1/auth/guardrails").then((r) => r.json()),
      fetch("/admin/v1/auth/provenance/policy").then((r) => r.json()),
      fetch("/admin/v1/auth/provenance/keys").then((r) => r.json()),
      fetch("/v1/privacy/subjects").then((r) => r.json()),
      fetch("/admin/v1/auth/sandbox/policies").then((r) => r.json()),
    ]);
    setEgress(eRes as EgressPolicy);
    setGuardrails(gRes.policy as GuardrailPolicy);
    setGStats(gRes.stats as GuardrailStats);
    setRequireSigned(Boolean(pPol.require_signed));
    setProvKeys(pKeys.keys || []);
    setPrivacySubjects(priv.subjects || []);
    setSandboxPolicies(sb.policies || []);
  };

  const toggleRequireSigned = async (next: boolean) => {
    const res = await fetch("/admin/v1/auth/provenance/policy", {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ require_signed: next }),
    });
    if (res.ok) setRequireSigned(next);
  };

  const shredSubject = async (id: string) => {
    if (!id.trim()) return;
    await fetch(`/v1/privacy/subjects/${encodeURIComponent(id.trim())}/keys`, { method: "DELETE" });
    await refresh();
  };

  const evalSandbox = async () => {
    const res = await fetch("/admin/v1/auth/sandbox/evaluate", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        agent_id: evalAgent,
        tool_name: evalTool,
        arguments: { amount_usd: Number(evalCost) || 0 },
      }),
    });
    setEvalResult(JSON.stringify(await res.json()));
  };

  useEffect(() => {
    void refresh();
  }, []);

  const saveEgress = async (next: EgressPolicy) => {
    const res = await fetch("/admin/v1/auth/egress", {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(next),
    });
    if (res.ok) setEgress((await res.json()) as EgressPolicy);
  };

  const checkUrl = async () => {
    const res = await fetch("/admin/v1/auth/egress/check", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ url: testUrl }),
    });
    const data = await res.json();
    setUrlResult(data.allowed ? `ALLOWED (${data.host}:${data.port})` : `BLOCKED: ${data.reason}`);
  };

  const saveGuardrails = async (next: GuardrailPolicy) => {
    const res = await fetch("/admin/v1/auth/guardrails", {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(next),
    });
    if (res.ok) {
      const data = await res.json();
      setGuardrails(data.policy as GuardrailPolicy);
      setGStats(data.stats as GuardrailStats);
    }
  };

  const runScan = async () => {
    const res = await fetch("/admin/v1/auth/guardrails/scan", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ text: scanText }),
    });
    const data = await res.json();
    setScanResult(
      `Secrets: ${JSON.stringify(data.secrets_found)} | Injections: ${JSON.stringify(data.injections_found)} | Redacted: ${data.redacted_text}`
    );
  };

  const importAsyncApi = async () => {
    try {
      const parsed = JSON.parse(asyncApiJson);
      const res = await fetch("/v1/asyncapi/import", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(parsed),
      });
      const data = await res.json();
      setImportResult(JSON.stringify(data));
    } catch (e) {
      setImportResult(`Invalid JSON: ${String(e)}`);
    }
  };

  const discoveryLinks = [
    { label: "OpenAPI 3.1 JSON", href: "/openapi.json" },
    { label: "Interactive API Explorer", href: "/docs" },
    { label: "AsyncAPI 3.0 JSON", href: "/asyncapi.json" },
    { label: "LLMAPI 1.0 Manifest", href: "/llmapi.json" },
    { label: "llms.txt (Markdown)", href: "/llms.txt" },
    { label: "AAIF AGENTS.md", href: "/AGENTS.md" },
    { label: "CSA AgBOM (Fleet)", href: "/agbom.json" },
    { label: "A2A Agent Card", href: "/.well-known/agent-card.json" },
    { label: "Prometheus /metrics", href: "/metrics" },
  ];

  return (
    <div style={{ display: "flex", flexDirection: "column", gap: 18 }}>
      <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center" }}>
        <div>
          <h2 style={{ margin: 0, display: "flex", alignItems: "center", gap: 8 }}>
            <ShieldCheck size={20} /> Enterprise Security &amp; AAIF Discovery Hub
          </h2>
          <p className="muted" style={{ margin: "4px 0 0" }}>
            OWASP Agentic Top 10 controls (SSRF Firewall + Data-Plane Guardrails) &amp; OpenAPI / AsyncAPI / LLMAPI / AgBOM
          </p>
        </div>
        <button className="btn" onClick={() => void refresh()}>
          <RefreshCw size={14} /> Refresh
        </button>
      </div>

      {/* Discovery Links */}
      <div className="card">
        <h3 style={{ margin: "0 0 10px", display: "flex", alignItems: "center", gap: 6 }}>
          <Compass size={16} /> Live Standards &amp; Discovery Contracts
        </h3>
        <div style={{ display: "flex", flexWrap: "wrap", gap: 8 }}>
          {discoveryLinks.map((l) => (
            <a key={l.href} className="btn" href={l.href} target="_blank" rel="noreferrer">
              {l.label} <ExternalLink size={12} />
            </a>
          ))}
        </div>
      </div>

      {/* SSRF Firewall + Data-Plane Guardrails */}
      <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: 16 }}>
        <div className="card" style={{ display: "flex", flexDirection: "column", gap: 10 }}>
          <h3 style={{ margin: 0 }}>SSRF &amp; Egress Firewall</h3>
          {egress && (
            <div style={{ display: "flex", gap: 14, flexWrap: "wrap", fontSize: 13 }}>
              <label style={{ display: "flex", alignItems: "center", gap: 6 }}>
                <input
                  type="checkbox"
                  checked={egress.enabled}
                  onChange={(e) => void saveEgress({ ...egress, enabled: e.target.checked })}
                />
                Enabled
              </label>
              <label style={{ display: "flex", alignItems: "center", gap: 6 }}>
                <input
                  type="checkbox"
                  checked={egress.allow_private_ips}
                  onChange={(e) => void saveEgress({ ...egress, allow_private_ips: e.target.checked })}
                />
                Allow Private IPs
              </label>
              <label style={{ display: "flex", alignItems: "center", gap: 6 }}>
                <input
                  type="checkbox"
                  checked={egress.require_https}
                  onChange={(e) => void saveEgress({ ...egress, require_https: e.target.checked })}
                />
                Require HTTPS
              </label>
            </div>
          )}
          <div style={{ display: "flex", gap: 8 }}>
            <input value={testUrl} onChange={(e) => setTestUrl(e.target.value)} style={{ flex: 1 }} />
            <button className="btn btn-primary" onClick={() => void checkUrl()}>
              Test URL
            </button>
          </div>
          {urlResult && (
            <div style={{ padding: 8, background: "#090d16", borderRadius: 6, fontSize: 12 }}>{urlResult}</div>
          )}
        </div>

        <div className="card" style={{ display: "flex", flexDirection: "column", gap: 10 }}>
          <h3 style={{ margin: 0 }}>Data-Plane Secret &amp; Prompt-Injection Guardrails</h3>
          {guardrails && (
            <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: 8, fontSize: 13 }}>
              <label>
                Secrets Mode:{" "}
                <select
                  value={guardrails.secret_mode}
                  onChange={(e) =>
                    void saveGuardrails({
                      ...guardrails,
                      secret_mode: e.target.value as GuardrailPolicy["secret_mode"],
                    })
                  }
                >
                  <option value="off">off</option>
                  <option value="audit">audit</option>
                  <option value="redact">redact</option>
                  <option value="block">block</option>
                </select>
              </label>
              <label>
                Injection Mode:{" "}
                <select
                  value={guardrails.prompt_injection_mode}
                  onChange={(e) =>
                    void saveGuardrails({
                      ...guardrails,
                      prompt_injection_mode: e.target.value as GuardrailPolicy["prompt_injection_mode"],
                    })
                  }
                >
                  <option value="off">off</option>
                  <option value="audit">audit</option>
                  <option value="block">block</option>
                </select>
              </label>
            </div>
          )}
          {gStats && (
            <div className="muted" style={{ fontSize: 12 }}>
              Scanned: {gStats.scanned_events} · Secrets Redacted: {gStats.secrets_redacted} · Blocked: {gStats.events_blocked}
            </div>
          )}
          <div style={{ display: "flex", gap: 8 }}>
            <input value={scanText} onChange={(e) => setScanText(e.target.value)} style={{ flex: 1 }} />
            <button className="btn btn-primary" onClick={() => void runScan()}>
              Dry-Run Scan
            </button>
          </div>
          {scanResult && (
            <div style={{ padding: 8, background: "#090d16", borderRadius: 6, fontSize: 12 }}>{scanResult}</div>
          )}
        </div>
      </div>

      {/* Ed25519 Provenance, PII Crypto-Shredding & Tool Sandbox */}
      <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr 1fr", gap: 16 }}>
        <div className="card" style={{ display: "flex", flexDirection: "column", gap: 8 }}>
          <h3 style={{ margin: 0 }}>Ed25519 Provenance</h3>
          <label style={{ display: "flex", alignItems: "center", gap: 6, fontSize: 13 }}>
            <input
              type="checkbox"
              checked={requireSigned}
              onChange={(e) => void toggleRequireSigned(e.target.checked)}
            />
            Require Signed Events on Ingest
          </label>
          <div className="muted" style={{ fontSize: 12 }}>
            Registered Keys: {provKeys.length} ({provKeys.filter((k) => !k.revoked).length} active)
          </div>
          {provKeys.slice(0, 4).map((k) => (
            <div key={k.agent_id} style={{ fontSize: 12, fontFamily: "monospace" }}>
              {k.agent_id} — {k.revoked ? "REVOKED" : "ACTIVE"}
            </div>
          ))}
        </div>

        <div className="card" style={{ display: "flex", flexDirection: "column", gap: 8 }}>
          <h3 style={{ margin: 0 }}>PII Crypto-Shredding (LGPD/GDPR)</h3>
          <div style={{ display: "flex", gap: 6 }}>
            <input value={shredId} onChange={(e) => setShredId(e.target.value)} placeholder="subject_id" style={{ flex: 1 }} />
            <button className="btn" onClick={() => void shredSubject(shredId)}>
              Shred Key
            </button>
          </div>
          <div className="muted" style={{ fontSize: 12 }}>
            Tracked Subjects: {privacySubjects.length} ({privacySubjects.filter((s) => s.shredded).length} shredded)
          </div>
          {privacySubjects.slice(0, 4).map((s) => (
            <div key={s.subject_id} style={{ fontSize: 12, fontFamily: "monospace" }}>
              {s.subject_id} — {s.shredded ? "[CRYPTO-SHREDDED]" : "ACTIVE DEK"}
            </div>
          ))}
        </div>

        <div className="card" style={{ display: "flex", flexDirection: "column", gap: 8 }}>
          <h3 style={{ margin: 0 }}>Tool Sandbox &amp; Auto-HITL</h3>
          <div className="muted" style={{ fontSize: 12 }}>
            Active Policies: {sandboxPolicies.length}
          </div>
          <div style={{ display: "flex", gap: 6 }}>
            <input value={evalAgent} onChange={(e) => setEvalAgent(e.target.value)} placeholder="agent_id" style={{ flex: 1 }} />
            <input value={evalTool} onChange={(e) => setEvalTool(e.target.value)} placeholder="tool" style={{ flex: 1 }} />
            <input value={evalCost} onChange={(e) => setEvalCost(e.target.value)} placeholder="USD" style={{ width: 64 }} />
          </div>
          <button className="btn btn-primary" onClick={() => void evalSandbox()}>
            Evaluate Tool Call
          </button>
          {evalResult && (
            <div style={{ padding: 6, background: "#090d16", borderRadius: 6, fontSize: 11, fontFamily: "monospace" }}>
              {evalResult}
            </div>
          )}
        </div>
      </div>

      {/* AsyncAPI 3.0 Importer */}
      <div className="card" style={{ display: "flex", flexDirection: "column", gap: 8 }}>
        <h3 style={{ margin: 0 }}>AsyncAPI 3.0 Importer (Auto-Provision Streams &amp; Schemas)</h3>
        <textarea rows={5} value={asyncApiJson} onChange={(e) => setAsyncApiJson(e.target.value)} style={{ fontFamily: "monospace", fontSize: 12 }} />
        <div style={{ display: "flex", gap: 8, alignItems: "center" }}>
          <button className="btn btn-primary" onClick={() => void importAsyncApi()}>
            Import AsyncAPI Spec
          </button>
          {importResult && <span className="muted" style={{ fontSize: 12 }}>{importResult}</span>}
        </div>
      </div>
    </div>
  );
}
