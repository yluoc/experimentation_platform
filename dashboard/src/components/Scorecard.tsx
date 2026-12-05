import type { Num, Row } from "../api";
import { num, pct, pval, share } from "../format";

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

/** The comparison shown for a treatment row, with CUPED on or off. */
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

/**
 * CSS class of a lift: sign of a significant effect (green above 0, red below,
 * grey when the CI includes 0; the sign says nothing about good or bad).
 * Guardrails are coloured by their verdict instead: a +5% latency is a FAIL.
 */
export function liftClass(r: Row, c: Cells): string {
  if (r.metric_role === "guardrail") {
    if (r.guardrail_status === "FAIL") return "sig-negative";
    if (r.guardrail_status === "PASS") return "sig-positive";
    return "sig-neutral";
  }
  return `sig-${c.direction}`;
}

export function direction(lo: Num, hi: Num): Cells["direction"] {
  if (lo !== null && lo > 0) return "positive";
  if (hi !== null && hi < 0) return "negative";
  return "neutral";
}

const ROLE_TITLE: Record<Row["metric_role"], string> = {
  primary: "Primary metric",
  secondary: "Secondary metrics",
  guardrail: "Guardrails",
};

/**
 * Scorecard: one line per (metric, treatment variant). With CUPED on, mean
 * metrics show the CUPED-adjusted means, lift, CI and p-value and the
 * variance reduction; ratio metrics have no CUPED estimate and stay raw.
 * The always-valid (mSPRT) p-value is for the raw estimate.
 */
export function Scorecard({
  rows,
  cuped,
  onCupedChange,
}: {
  rows: Row[];
  cuped: boolean;
  onCupedChange: (on: boolean) => void;
}) {
  const treat = rows.filter((r) => !r.is_control);
  const alpha = rows[0]?.alpha ?? 0.05;
  const level = Math.round((1 - alpha) * 100);
  return (
    <div>
      <label className="toggle">
        <input type="checkbox" checked={cuped} onChange={(e) => onCupedChange(e.target.checked)} /> CUPED
        (pre-period covariate adjustment)
      </label>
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
                  <th className="num">p-value</th>
                  <th className="num" title="mSPRT, valid at any stopping time (raw estimate)">
                    Always-valid p
                  </th>
                  {role === "secondary" && <th className="num">BH-adjusted p</th>}
                  {cuped && <th className="num">Variance reduction</th>}
                  {role === "guardrail" && <th>Guardrail</th>}
                </tr>
              </thead>
              <tbody>
                {rs.map((r) => {
                  const c = cells(r, cuped);
                  return (
                    <tr key={`${r.metric}/${r.variant}`} data-testid={`row-${r.metric}-${r.variant}`}>
                      <td>
                        {r.metric}
                        {r.metric_kind === "ratio" && <span className="muted"> (ratio)</span>}
                      </td>
                      <td>{r.variant}</td>
                      <td className="num">{num(c.controlMean)}</td>
                      <td className="num">{num(c.treatmentMean)}</td>
                      <td className={`num ${liftClass(r, c)}`} data-testid="lift">
                        {pct(c.lift)}
                      </td>
                      <td className="num" data-testid="ci">
                        [{pct(c.ciLow)}, {pct(c.ciHigh)}]
                      </td>
                      <td className="num" data-testid="p">
                        {pval(c.p)}
                      </td>
                      <td className="num">{pval(r.always_valid_p)}</td>
                      {role === "secondary" && <td className="num">{pval(r.p_value_bh)}</td>}
                      {cuped && (
                        <td className="num" data-testid="vr">
                          {c.basis === "cuped" ? share(r.variance_reduction) : "n/a (ratio)"}
                        </td>
                      )}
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
    </div>
  );
}

function guardrailClass(s: Row["guardrail_status"]): string {
  if (s === "FAIL") return "badge-red";
  if (s === "PASS") return "badge-green";
  return "badge-yellow";
}
