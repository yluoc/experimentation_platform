import type { MetricDirection, Num, Row, Verdict } from "../api";
import { metricDirection, metricLabel, num, pct, pval, share } from "../format";

export interface Cells {
  controlMean: Num;
  treatmentMean: Num;
  lift: Num;
  ciLow: Num;
  ciHigh: Num;
  p: Num;
  /** Which estimate the cells show: CUPED only exists for mean metrics. */
  basis: "cuped" | "raw";
  direction: "positive" | "negative" | "neutral";
}

/** The comparison of a treatment row: raw, or CUPED-adjusted when asked for and available. */
export function cells(r: Row, cuped: boolean): Cells {
  const useCuped = cuped && r.cuped_rel_effect !== null;
  const c = useCuped
    ? {
        controlMean: r.cuped_control_mean,
        treatmentMean: r.cuped_mean,
        lift: r.cuped_rel_effect,
        ciLow: r.cuped_rel_ci_low,
        ciHigh: r.cuped_rel_ci_high,
        p: r.cuped_p_value,
      }
    : {
        controlMean: r.control_mean,
        treatmentMean: r.mean,
        lift: r.rel_effect,
        ciLow: r.rel_ci_low,
        ciHigh: r.rel_ci_high,
        p: r.p_value,
      };
  return { ...c, basis: useCuped ? "cuped" : "raw", direction: direction(c.ciLow, c.ciHigh) };
}

export function direction(lo: Num, hi: Num): Cells["direction"] {
  if (lo !== null && lo > 0) return "positive";
  if (hi !== null && hi < 0) return "negative";
  return "neutral";
}

/** The row's metric direction: from the API (metric_catalog), else the bundled catalogue. */
export function rowDirection(r: Row): MetricDirection | null {
  return r.metric_direction ?? metricDirection(r.metric);
}

/**
 * Good or bad by the metric's direction (the same rule as the results API's
 * `verdict`): a significant rise is good for a higher-is-better metric and bad
 * for a lower-is-better one; a neutral metric only "changed".
 */
export function verdict(c: Cells, dir: MetricDirection | null): Verdict {
  if (c.direction === "neutral") return "inconclusive";
  if (dir === "higher_is_better") return c.direction === "positive" ? "good" : "bad";
  if (dir === "lower_is_better") return c.direction === "negative" ? "good" : "bad";
  return "changed";
}

/** CSS class of a lift: green good, red bad, blue changed (neutral metric), grey inconclusive. */
export function liftClass(r: Row, c: Cells): string {
  return `verdict-${verdict(c, rowDirection(r))}`;
}

/** Two decimals below 1% so a real but tiny reduction (0.04%) is not shown as 0.0%. */
export function vrDigits(vr: Num): number {
  return vr !== null && Math.abs(vr) < 0.01 ? 2 : 1;
}

const ROLE_TITLE: Record<Row["metric_role"], string> = {
  primary: "Primary metric",
  secondary: "Secondary metrics",
  guardrail: "Guardrails",
};

const DIRECTION_TITLE: Record<MetricDirection, string> = {
  higher_is_better: "higher is better",
  lower_is_better: "lower is better",
  neutral: "no good direction",
};

/** A relative-lift CI as a small bar around 0, scaled to ±bound. */
export function CIBar({ c, cls, bound }: { c: Cells; cls: string; bound: number }) {
  const W = 120;
  const x = (v: number) => Math.max(0, Math.min(W, ((v + bound) / (2 * bound)) * W));
  const ok = c.ciLow !== null && c.ciHigh !== null && Number.isFinite(c.ciLow) && Number.isFinite(c.ciHigh);
  return (
    <svg width={W} height={14} className={`ci-bar ${cls}`} data-testid="ci-bar" aria-hidden="true">
      <line x1={x(0)} x2={x(0)} y1={0} y2={14} className="zero" />
      {ok && <line x1={x(c.ciLow!)} x2={x(c.ciHigh!)} y1={7} y2={7} className="interval" />}
      {ok && c.lift !== null && <circle cx={x(c.lift)} cy={7} r={3} className="point" />}
    </svg>
  );
}

/**
 * The v2 scorecard: per (metric, treatment variant) the control and treatment
 * means, the relative lift with its CI (and a CI bar) and the p-value, all
 * from the raw estimate, coloured by the metric's direction. CUPED, the
 * always-valid p-value and the BH-adjusted p-values are in a collapsed
 * Advanced section below (DECISIONS.md D73).
 */
export function Scorecard({ rows }: { rows: Row[] }) {
  const treat = rows.filter((r) => !r.is_control);
  const alpha = rows[0]?.alpha ?? 0.05;
  const level = Math.round((1 - alpha) * 100);
  const bound = Math.max(
    0.01,
    ...treat.flatMap((r) => [Math.abs(r.rel_ci_low ?? 0), Math.abs(r.rel_ci_high ?? 0)]).filter(Number.isFinite),
  );
  return (
    <div>
      {(["primary", "secondary", "guardrail"] as const).map((role) => {
        const rs = treat.filter((r) => r.metric_role === role);
        if (rs.length === 0) return null;
        return (
          <section key={role}>
            <h3>{ROLE_TITLE[role]}</h3>
            <table className="scorecard">
              <thead>
                <tr>
                  <th>Metric</th>
                  <th>Variant</th>
                  <th className="num">Control mean</th>
                  <th className="num">Treatment mean</th>
                  <th className="num">Relative lift</th>
                  <th className="num">{level}% CI</th>
                  <th>CI vs 0</th>
                  <th className="num">p-value</th>
                  {role === "guardrail" && <th>Guardrail</th>}
                </tr>
              </thead>
              <tbody>
                {rs.map((r) => {
                  const c = cells(r, false);
                  const dir = rowDirection(r);
                  const cls = liftClass(r, c);
                  return (
                    <tr key={`${r.metric}/${r.variant}`} data-testid={`row-${r.metric}-${r.variant}`}>
                      <td>
                        <span title={r.metric}>{metricLabel(r.metric)}</span>
                        {r.metric_kind === "ratio" && <span className="muted"> (ratio)</span>}
                        {dir && (
                          <span className="muted dir" data-testid="direction" title={DIRECTION_TITLE[dir]}>
                            {" "}
                            {dir === "higher_is_better" ? "↑" : dir === "lower_is_better" ? "↓" : "·"}
                          </span>
                        )}
                      </td>
                      <td>{r.variant}</td>
                      <td className="num" data-testid="control-mean">
                        {num(c.controlMean)}
                      </td>
                      <td className="num" data-testid="treatment-mean">
                        {num(c.treatmentMean)}
                      </td>
                      <td className={`num ${cls}`} data-testid="lift" title={verdict(c, dir)}>
                        {pct(c.lift)}
                      </td>
                      <td className="num" data-testid="ci">
                        [{pct(c.ciLow)}, {pct(c.ciHigh)}]
                      </td>
                      <td>
                        <CIBar c={c} cls={cls} bound={bound} />
                      </td>
                      <td className="num" data-testid="p">
                        {pval(c.p)}
                      </td>
                      {role === "guardrail" && (
                        <td>
                          <span className={`badge ${guardrailClass(r.guardrail_status)}`}>
                            {r.guardrail_status ?? "–"}
                          </span>
                        </td>
                      )}
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </section>
        );
      })}
      <p className="muted legend">
        Lift colour by the metric's direction (↑ higher is better, ↓ lower is better): green = the CI is
        entirely on the good side of 0, red = entirely on the bad side, blue = changed (a metric with no good
        direction), grey = the CI includes 0. Raw estimates; CUPED is under Advanced.
      </p>
      <Advanced rows={rows} />
    </div>
  );
}

/**
 * Collapsed: the CUPED-adjusted estimate and variance reduction (mean metrics
 * with pre-period data), the always-valid mSPRT p-value, the BH-adjusted p of
 * secondary metrics, and which estimate the decision (guardrail verdict, BH)
 * used.
 */
export function Advanced({ rows }: { rows: Row[] }) {
  const treat = rows.filter((r) => !r.is_control);
  // CUPED needs pre-period data; without any (e.g. Cookie Cats: no history
  // before install) every mean metric stays raw. Say so instead of hiding it.
  const means = treat.filter((r) => r.metric_kind === "mean");
  const noPre = means.length > 0 && means.every((r) => r.cuped_rel_effect === null);
  return (
    <details className="advanced" data-testid="advanced">
      <summary>Advanced: CUPED, always-valid p, BH-adjusted p</summary>
      {noPre && (
        <p className="meta" data-testid="cuped-na">
          CUPED not applicable: this experiment has no pre-period data for its metrics, so every estimate is the
          raw (unadjusted) one.
        </p>
      )}
      <table className="scorecard">
        <thead>
          <tr>
            <th>Metric</th>
            <th>Variant</th>
            <th className="num">CUPED lift</th>
            <th className="num">CUPED CI</th>
            <th className="num">CUPED p</th>
            <th className="num">Variance reduction</th>
            <th className="num" title="mSPRT, valid at any stopping time (raw estimate)">
              Always-valid p
            </th>
            <th className="num">BH-adjusted p</th>
            <th>Decision basis</th>
          </tr>
        </thead>
        <tbody>
          {treat.map((r) => {
            const c = cells(r, true);
            const cuped = c.basis === "cuped";
            return (
              <tr key={`${r.metric}/${r.variant}`} data-testid={`adv-${r.metric}-${r.variant}`}>
                <td>{metricLabel(r.metric)}</td>
                <td>{r.variant}</td>
                <td className="num" data-testid="cuped-lift">
                  {cuped ? pct(c.lift) : "–"}
                </td>
                <td className="num" data-testid="cuped-ci">
                  {cuped ? `[${pct(c.ciLow)}, ${pct(c.ciHigh)}]` : "–"}
                </td>
                <td className="num" data-testid="cuped-p">
                  {cuped ? pval(c.p) : "–"}
                </td>
                <td className="num" data-testid="vr">
                  {cuped
                    ? share(r.variance_reduction, vrDigits(r.variance_reduction))
                    : r.metric_kind === "ratio"
                      ? "n/a (ratio)"
                      : "n/a (no pre-period)"}
                </td>
                <td className="num" data-testid="avp">
                  {pval(r.always_valid_p)}
                </td>
                <td className="num" data-testid="bh">
                  {r.metric_role === "secondary" ? pval(r.p_value_bh) : "–"}
                </td>
                <td>{r.decision_basis ?? "–"}</td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </details>
  );
}

function guardrailClass(s: Row["guardrail_status"]): string {
  if (s === "FAIL") return "badge-red";
  if (s === "PASS") return "badge-green";
  return "badge-yellow";
}
