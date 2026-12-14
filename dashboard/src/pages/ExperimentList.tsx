import { api, type Summary } from "../api";
import { TrustBadge } from "../components/Banner";
import { date, metricLabel, pct } from "../format";
import { useAsync } from "../useAsync";

export function ExperimentList() {
  const { data, error } = useAsync(api.experiments, []);
  if (error) return <p className="error">Could not load experiments: {error}</p>;
  if (!data) return <p>Loading…</p>;
  return (
    <div>
      <h2>Experiments</h2>
      <table className="scorecard" data-testid="experiment-list">
        <thead>
          <tr>
            <th>Experiment</th>
            <th>Status</th>
            <th>Owner</th>
            <th>Started</th>
            <th className="num">Days</th>
            <th>Primary metric (newest results)</th>
            <th>Trust</th>
          </tr>
        </thead>
        <tbody>
          {data.map((s) => (
            <tr key={s.id}>
              <td>
                <a href={`#/experiments/${s.id}`}>{s.key}</a>
                <span className="muted"> #{s.id}</span>
              </td>
              <td>
                <span className={`status status-${s.status}`}>{s.status}</span>{" "}
                {s.source === "imported" && (
                  <span className="status status-imported" title="real dataset replayed into the platform; read-only">
                    imported
                  </span>
                )}
              </td>
              <td>{s.owner || "–"}</td>
              <td>{date(s.started_at)}</td>
              <td className="num">{s.days_running}</td>
              <td>
                <Headline s={s} />
              </td>
              <td>
                <TrustBadge trust={s.trust} stale={s.freshness.stale} />
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

function Headline({ s }: { s: Summary }) {
  if (s.headline.length === 0) return <span className="muted">{s.primary_metric || "–"}: no results yet</span>;
  return (
    <span className={s.untrusted ? "untrusted-value" : undefined} title={s.untrusted ? "untrusted results" : undefined}>
      {s.headline.map((h) => (
        <div key={h.variant}>
          {metricLabel(h.metric)}
          {s.headline.length > 1 && <> · {h.variant}</>}:{" "}
          <span className={`verdict-${h.effect.verdict ?? "inconclusive"}`}>{pct(h.effect.rel_effect)}</span>{" "}
          <span className="muted">
            [{pct(h.effect.rel_ci_low)}, {pct(h.effect.rel_ci_high)}]
          </span>
        </div>
      ))}
    </span>
  );
}
