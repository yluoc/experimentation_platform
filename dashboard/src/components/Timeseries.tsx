import {
  Area,
  CartesianGrid,
  ComposedChart,
  Legend,
  Line,
  LineChart,
  ReferenceLine,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import type { Num, TimeseriesPoint } from "../api";
import { pct, pval } from "../format";

export interface Peeking {
  naiveFirst: string | null; // first day the naive p-value was below alpha
  naiveDays: number; // days with naive p < alpha
  validFirst: string | null; // first day the always-valid p-value was below alpha
  finalNaive: Num;
  finalValid: Num;
  days: number;
}

/** What a daily peek at the naive p-value would have concluded, vs the always-valid one. */
export function peeking(points: TimeseriesPoint[], alpha: number, cuped: boolean): Peeking {
  const p = (x: TimeseriesPoint) => (cuped && x.cuped_p_value !== null ? x.cuped_p_value : x.p_value);
  const below = (v: Num) => v !== null && v < alpha;
  const last = points[points.length - 1];
  return {
    naiveFirst: points.find((x) => below(p(x)))?.as_of ?? null,
    naiveDays: points.filter((x) => below(p(x))).length,
    validFirst: points.find((x) => below(x.always_valid_p))?.as_of ?? null,
    finalNaive: last ? p(last) : null,
    finalValid: last ? last.always_valid_p : null,
    days: points.length,
  };
}

export function peekingText(k: Peeking, alpha: number): string {
  if (k.days === 0) return "";
  const a = `α = ${alpha}`;
  if (k.naiveFirst === null)
    return `The naive p-value never went below ${a} on any of the ${k.days} days; neither did the always-valid one.`;
  const finalSig = k.finalNaive !== null && k.finalNaive < alpha;
  let s =
    `Peeking daily at the naive p-value, you would have seen "significant" on ${k.naiveDays} of ${k.days} days, ` +
    `first on ${k.naiveFirst}. `;
  if (!finalSig)
    s += `At the planned end it is not significant (p = ${pval(k.finalNaive)}): stopping at the first dip would have been a false call. `;
  s +=
    k.validFirst === null
      ? `The always-valid p-value, which may be checked every day, never went below ${a} (final ${pval(k.finalValid)}).`
      : `The always-valid p-value, which may be checked every day, first went below ${a} on ${k.validFirst}.`;
  return s;
}

const MIN_P = 1e-12;

export function Timeseries({
  points,
  alpha,
  cuped,
  variant,
}: {
  points: TimeseriesPoint[];
  alpha: number;
  cuped: boolean;
  variant: string;
}) {
  const ps = points.filter((x) => x.variant === variant);
  const useCuped = cuped && ps.some((x) => x.cuped_rel_effect !== null);
  const data = ps.map((x) => ({
    as_of: x.as_of.slice(5),
    lift: useCuped ? x.cuped_rel_effect : x.rel_effect,
    band: useCuped ? [x.cuped_rel_ci_low, x.cuped_rel_ci_high] : [x.rel_ci_low, x.rel_ci_high],
    p: Math.max(MIN_P, (useCuped ? x.cuped_p_value : x.p_value) ?? 1),
    avp: Math.max(MIN_P, x.always_valid_p ?? 1),
  }));
  const minP = Math.min(alpha / 10, ...data.map((d) => Math.min(d.p, d.avp)));
  const k = peeking(ps, alpha, useCuped);
  return (
    <div>
      <p className="callout" data-testid="peeking">
        {peekingText(k, alpha)}
      </p>
      <h3>
        Cumulative relative lift and {Math.round((1 - alpha) * 100)}% CI ({useCuped ? "CUPED" : "raw"})
      </h3>
      <ResponsiveContainer width="100%" height={260}>
        <ComposedChart data={data} margin={{ left: 10, right: 20 }}>
          <CartesianGrid strokeDasharray="3 3" />
          <XAxis dataKey="as_of" />
          <YAxis tickFormatter={(v: number) => pct(v, 0)} width={60} />
          <Tooltip formatter={(v: unknown) => (Array.isArray(v) ? v.map((x) => pct(x as Num)).join(" to ") : pct(v as Num))} />
          <ReferenceLine y={0} stroke="#555" />
          <Area dataKey="band" name="CI" stroke="none" fill="#8fb3e0" fillOpacity={0.45} isAnimationActive={false} />
          <Line dataKey="lift" name="lift" stroke="#1f5fa8" dot isAnimationActive={false} />
        </ComposedChart>
      </ResponsiveContainer>
      <h3>p-value by day (log scale)</h3>
      <ResponsiveContainer width="100%" height={240}>
        <LineChart data={data} margin={{ left: 10, right: 20 }}>
          <CartesianGrid strokeDasharray="3 3" />
          <XAxis dataKey="as_of" />
          <YAxis scale="log" domain={[minP, 1]} allowDataOverflow tickFormatter={(v: number) => pval(v)} width={60} />
          <Tooltip formatter={(v: unknown) => pval(v as Num)} />
          <Legend />
          <ReferenceLine y={alpha} stroke="#c0392b" strokeDasharray="4 4" label={`α = ${alpha}`} />
          <Line dataKey="p" name="naive p-value" stroke="#e67e22" isAnimationActive={false} />
          <Line dataKey="avp" name="always-valid p-value (mSPRT)" stroke="#2c3e50" isAnimationActive={false} />
        </LineChart>
      </ResponsiveContainer>
    </div>
  );
}
