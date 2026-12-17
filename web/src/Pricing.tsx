import { useEffect, useState } from "react";
import { api, ModelRates } from "./api";

export function Pricing({ model }: { model: string }) {
  const [rates, setRates] = useState<Record<string, ModelRates>>({});
  const [global, setGlobal] = useState(false);
  const [message, setMessage] = useState("");
  const target = global ? "*" : model;
  const rate = rates[target] ?? rates["*"];

  useEffect(() => {
    api.aiPricing().then(setRates).catch(err => setMessage(String(err)));
  }, []);

  async function save(pricing: ModelRates | null) {
    try {
      setRates(await api.aiSetPricing(target, pricing));
      setMessage("Saved for future requests.");
    } catch (err) {
      setMessage(String(err));
    }
  }

  return <div className="card" style={{ marginBottom: 16 }}>
    <strong>Estimated cost · USD per million tokens</strong>
    <p className="muted">Model: {model} · {rates[model] ? "Custom rates" : "Default rates"} · Local echo simulates usage.</p>
    <label><input type="checkbox" checked={global} onChange={e => { setGlobal(e.target.checked); setMessage(""); }} /> Edit default for all models without custom rates</label>
    {rate && <form className="row" style={{ marginTop: 12, flexWrap: "wrap" }}
      key={JSON.stringify([target, rate])}
      onSubmit={e => {
        e.preventDefault();
        const data = new FormData(e.currentTarget);
        void save({
          input_per_1m_usd_micros: Math.round(Number(data.get("input")) * 1e6),
          output_per_1m_usd_micros: Math.round(Number(data.get("output")) * 1e6),
        });
      }}>
      <label>Encoding · input <input name="input" type="number" required min="0" step="0.000001" defaultValue={rate.input_per_1m_usd_micros / 1e6} /></label>
      <label>Decoding · output <input name="output" type="number" required min="0" step="0.000001" defaultValue={rate.output_per_1m_usd_micros / 1e6} /></label>
      <button className="btn btn-accent" type="submit">Save {global ? "default" : model}</button>
      <button className="btn" type="button" onClick={() => void save(null)}>{global ? "Restore $1 / $3" : "Use default"}</button>
    </form>}
    <small role="status">{message}</small>
  </div>;
}
