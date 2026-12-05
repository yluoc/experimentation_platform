import { useState } from "react";
import { api } from "../api";
import { Banner } from "../components/Banner";
import { CIChart } from "../components/CIChart";
import { Health } from "../components/Health";
import { Scorecard } from "../components/Scorecard";
import { Timeseries } from "../components/Timeseries";
import { date } from "../format";
import { useAsync } from "../useAsync";

export type Tab = "scorecard" | "timeseries" | "health";

export function ExperimentDetail({ id, tab }: { id: number; tab: Tab }) {
  const [asOf, setAsOf] = useState<string | undefined>(undefined);
  const [cuped, setCuped] = useState(true);
  const res = useAsync(() => api.results(id, asOf), [id, asOf]);
  if (res.error) return <p className="error">Could not load experiment {id}: {res.error}</p>;
  if (!res.data) return <p>Loading…</p>;
  const { experiment: e, rows } = res.data;
  return (
    <div>
      <p>
        <a href="#/">← all experiments</a>
      </p>
      <h2>
        {e.key} <span className={`status status-${e.status}`}>{e.status}</span>
      </h2>
      <p className="meta">
        #{e.id} · owner {e.owner || "–"} · layer {e.layer || "–"} · {date(e.started_at)} → {date(e.stopped_at)} ·{" "}
        {e.days_running} days · primary metric <b>{e.primary_metric || "–"}</b>
        {e.guardrails.length > 0 && <> · guardrails {e.guardrails.join(", ")}</>}
      </p>
      {e.hypothesis && <p className="meta">Hypothesis: {e.hypothesis}</p>}
      <Banner trust={res.data.trust} freshness={e.freshness} />
      <nav className="tabs">
        {(["scorecard", "timeseries", "health"] as const).map((t) => (
          <a key={t} href={`#/experiments/${id}/${t}`} className={t === tab ? "active" : undefined}>
            {t === "timeseries" ? "Time series" : t[0].toUpperCase() + t.slice(1)}
          </a>
        ))}
      </nav>
      {tab === "scorecard" && (
        <>
          <p>
            Results as of{" "}
            <select value={res.data.as_of ?? ""} onChange={(ev) => setAsOf(ev.target.value)} aria-label="as of">
              {res.data.as_of_dates.map((d) => (
                <option key={d}>{d}</option>
              ))}
            </select>{" "}
            <span className="muted">(cumulative from the start; the decision is the planned end, the last date)</span>
          </p>
          {rows.length === 0 ? (
            <p className="muted">No results yet.</p>
          ) : (
            <>
              <Scorecard rows={rows} cuped={cuped} onCupedChange={setCuped} />
              <CIChart rows={rows} cuped={cuped} />
            </>
          )}
        </>
      )}
      {tab === "timeseries" && <TimeseriesTab id={id} cuped={cuped} onCupedChange={setCuped} />}
      {tab === "health" && <HealthTab id={id} />}
    </div>
  );
}

function TimeseriesTab({ id, cuped, onCupedChange }: { id: number; cuped: boolean; onCupedChange: (b: boolean) => void }) {
  const [metric, setMetric] = useState<string | undefined>(undefined);
  const [variant, setVariant] = useState<string | undefined>(undefined);
  const ts = useAsync(() => api.timeseries(id, metric), [id, metric]);
  if (ts.error) return <p className="error">{ts.error}</p>;
  if (!ts.data) return <p>Loading…</p>;
  const variants = [...new Set(ts.data.points.map((p) => p.variant))];
  const v = variant && variants.includes(variant) ? variant : variants[0];
  return (
    <div>
      <p>
        Metric{" "}
        <select value={ts.data.metric} onChange={(e) => setMetric(e.target.value)} aria-label="metric">
          {ts.data.metrics.map((m) => (
            <option key={m}>{m}</option>
          ))}
        </select>{" "}
        {variants.length > 1 && (
          <>
            variant{" "}
            <select value={v} onChange={(e) => setVariant(e.target.value)} aria-label="variant">
              {variants.map((x) => (
                <option key={x}>{x}</option>
              ))}
            </select>{" "}
          </>
        )}
        <label className="toggle">
          <input type="checkbox" checked={cuped} onChange={(e) => onCupedChange(e.target.checked)} /> CUPED
        </label>
      </p>
      {v ? <Timeseries points={ts.data.points} alpha={ts.data.alpha} cuped={cuped} variant={v} /> : <p>No data.</p>}
    </div>
  );
}

function HealthTab({ id }: { id: number }) {
  const h = useAsync(() => api.health(id), [id]);
  if (h.error) return <p className="error">{h.error}</p>;
  if (!h.data) return <p>Loading…</p>;
  return <Health h={h.data} />;
}
