import type { Row } from "../api";
import { metricLabel, pct } from "../format";
import { cells, liftClass } from "./Scorecard";

/**
 * Forest plot: the relative-lift CI of each (metric, variant) as a horizontal
 * interval around 0, green / red when the CI excludes 0 above / below, grey
 * otherwise. Guardrails get their own panel.
 */
export function CIChart({ rows, cuped }: { rows: Row[]; cuped: boolean }) {
  const treat = rows.filter((r) => !r.is_control);
  const main = treat.filter((r) => r.metric_role !== "guardrail");
  const guard = treat.filter((r) => r.metric_role === "guardrail");
  return (
    <div className="ci-charts">
      {main.length > 0 && <Panel title="Metrics: relative lift with CI" rows={main} cuped={cuped} />}
      {guard.length > 0 && <Panel title="Guardrails: relative change with CI" rows={guard} cuped={cuped} />}
      <p className="muted legend">
        Metrics: green = CI entirely above 0, red = entirely below 0, grey = includes 0 (direction only, not
        good or bad). Guardrails: green = PASS, red = FAIL, grey = inconclusive.
      </p>
    </div>
  );
}

const ROW_H = 26;
const LABEL_W = 320; // fits "Spend per customer ($) · womens_email" (metric display names)
const PLOT_W = 420;

function Panel({ title, rows, cuped }: { title: string; rows: Row[]; cuped: boolean }) {
  const cs = rows.map((r) => ({ r, c: cells(r, cuped) }));
  const bound = Math.max(
    0.01,
    ...cs.flatMap(({ c }) => [Math.abs(c.ciLow ?? 0), Math.abs(c.ciHigh ?? 0)]).filter(Number.isFinite),
  );
  const x = (v: number) => LABEL_W + ((v + bound) / (2 * bound)) * PLOT_W;
  const h = rows.length * ROW_H + 30;
  return (
    <figure className="ci-panel">
      <figcaption>{title}</figcaption>
      <svg width={LABEL_W + PLOT_W + 70} height={h} role="img" aria-label={title}>
        <line x1={x(0)} x2={x(0)} y1={0} y2={h - 20} className="zero" />
        {cs.map(({ r, c }, i) => {
          const y = i * ROW_H + 14;
          const ok = c.ciLow !== null && c.ciHigh !== null;
          return (
            <g key={`${r.metric}/${r.variant}`} className={liftClass(r, c)}>
              <text x={LABEL_W - 8} y={y + 4} textAnchor="end" className="label">
                {metricLabel(r.metric)} · {r.variant}
              </text>
              {ok && (
                <>
                  <line x1={x(c.ciLow!)} x2={x(c.ciHigh!)} y1={y} y2={y} className="interval" />
                  <circle cx={x(c.lift ?? 0)} cy={y} r={4} className="point" />
                  <text x={LABEL_W + PLOT_W + 8} y={y + 4} className="value">
                    {pct(c.lift, 1)}
                  </text>
                </>
              )}
            </g>
          );
        })}
        <text x={x(-bound)} y={h - 4} className="axis">
          {pct(-bound, 1)}
        </text>
        <text x={x(0)} y={h - 4} textAnchor="middle" className="axis">
          0
        </text>
        <text x={x(bound)} y={h - 4} textAnchor="end" className="axis">
          {pct(bound, 1)}
        </text>
      </svg>
    </figure>
  );
}
