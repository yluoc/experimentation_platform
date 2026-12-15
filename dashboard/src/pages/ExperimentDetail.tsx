import { useEffect, useState } from "react";
import { api } from "../api";
import { Banner } from "../components/Banner";
import { CIChart } from "../components/CIChart";
import { Health } from "../components/Health";
import { LiveHealth } from "../components/LiveHealth";
import { Provenance } from "../components/Provenance";
import { Scorecard } from "../components/Scorecard";
import { Timeseries } from "../components/Timeseries";
import { date, metricLabel } from "../format";
import { useAsync } from "../useAsync";

export type Tab = "scorecard" | "timeseries" | "health" | "live";

export function ExperimentDetail({ id, tab }: { id: number; tab: Tab }) {
  const [asOf, setAsOf] = useState<string | undefined>(undefined);
  const [cuped, setCuped] = useState(true);
  const res = useAsync(() => api.results(id, asOf), [id, asOf]);
  if (res.error)
    return (
      <p className="error">
        Could not load experiment {id}: {res.error}
      </p>
    );
  if (!res.data) return <p>Loading…</p>;
  const { experiment: e, rows } = res.data;
  return (
    <div>
      <p>
        <a href="#/">← all experiments</a>
      </p>
      <h2>
        {e.key} <span className={`status status-${e.status}`}>{e.status}</span>{" "}
        {e.source === "imported" && (
          <span className="status status-imported" title="real dataset replayed into the platform; read-only">
            imported dataset
          </span>
        )}
      </h2>
      <p className="meta">
        #{e.id} · owner {e.owner || "–"} · layer {e.layer || "–"} ·{" "}
        {date(e.started_at)} → {date(e.stopped_at)} · {e.days_running} days ·
        primary metric <b>{e.primary_metric ? metricLabel(e.primary_metric) : "–"}</b>
        {e.guardrails.length > 0 && (
          <> · guardrails {e.guardrails.join(", ")}</>
        )}
      </p>
      {e.source === "imported" && e.description && <p className="meta">{e.description}</p>}
      {e.hypothesis && <p className="meta">Hypothesis: {e.hypothesis}</p>}
      <Banner trust={res.data.trust} freshness={e.freshness} />
      <nav className="tabs">
        {(["scorecard", "timeseries", "health", "live"] as const).map((t) => (
          <a
            key={t}
            href={`#/experiments/${id}/${t}`}
            className={t === tab ? "active" : undefined}
          >
            {t === "timeseries"
              ? "Time series"
              : t === "live"
                ? "Live health"
                : t[0].toUpperCase() + t.slice(1)}
          </a>
        ))}
      </nav>
      {tab === "scorecard" && (
        <>
          <p>
            Results as of{" "}
            <select
              value={res.data.as_of ?? ""}
              onChange={(ev) => setAsOf(ev.target.value)}
              aria-label="as of"
            >
              {res.data.as_of_dates.map((d) => (
                <option key={d}>{d}</option>
              ))}
            </select>{" "}
            <span className="muted">
              (cumulative from the start; the decision is the planned end, the
              last date)
            </span>
          </p>
          {rows.length === 0 ? (
            <p className="muted">No results yet.</p>
          ) : (
            <>
              <Scorecard rows={rows} />
              <CIChart rows={rows} cuped={false} />
            </>
          )}
        </>
      )}
      {tab === "scorecard" && res.data.provenance && <Provenance p={res.data.provenance} />}
      {tab === "timeseries" && (
        <TimeseriesTab id={id} cuped={cuped} onCupedChange={setCuped} />
      )}
      {tab === "health" && <HealthTab id={id} />}
      {tab === "live" && <LiveTab id={id} />}
    </div>
  );
}

function TimeseriesTab({
  id,
  cuped,
  onCupedChange,
}: {
  id: number;
  cuped: boolean;
  onCupedChange: (b: boolean) => void;
}) {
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
        <select
          value={ts.data.metric}
          onChange={(e) => setMetric(e.target.value)}
          aria-label="metric"
        >
          {ts.data.metrics.map((m) => (
            <option key={m} value={m}>
              {metricLabel(m)}
            </option>
          ))}
        </select>{" "}
        {variants.length > 1 && (
          <>
            variant{" "}
            <select
              value={v}
              onChange={(e) => setVariant(e.target.value)}
              aria-label="variant"
            >
              {variants.map((x) => (
                <option key={x}>{x}</option>
              ))}
            </select>{" "}
          </>
        )}
        <label className="toggle">
          <input
            type="checkbox"
            checked={cuped}
            onChange={(e) => onCupedChange(e.target.checked)}
          />{" "}
          CUPED
        </label>
      </p>
      {v ? (
        <Timeseries
          points={ts.data.points}
          alpha={ts.data.alpha}
          cuped={cuped}
          variant={v}
        />
      ) : (
        <p>No data.</p>
      )}
    </div>
  );
}

function HealthTab({ id }: { id: number }) {
  const h = useAsync(() => api.health(id), [id]);
  if (h.error) return <p className="error">{h.error}</p>;
  if (!h.data) return <p>Loading…</p>;
  return <Health h={h.data} />;
}

function LiveTab({ id }: { id: number }) {
  const l = useAsync(() => api.live(id), [id]);
  const { reload } = l;
  useEffect(() => {
    const t = setInterval(reload, 5000);
    return () => clearInterval(t);
  }, [reload]);
  if (l.error) return <p className="error">{l.error}</p>;
  if (!l.data) return <p>Loading…</p>;
  return <LiveHealth l={l.data} />;
}
