// Number formatting shared by the pages.
import type { Num } from "./api";
import catalog from "./metrics.json";

const METRICS: Record<string, { display: string; type: string; kind: string }> = catalog;

/** A metric's display name from the analysis catalogue (analysis/metrics.py). */
export function metricLabel(name: string): string {
  return METRICS[name]?.display ?? name;
}

/** Signed percentage of a fraction: 0.0361 -> "+3.61%". */
export function pct(x: Num, digits = 2): string {
  if (x === null || !Number.isFinite(x)) return "–";
  const s = (x * 100).toFixed(digits);
  return (x > 0 ? "+" : "") + s + "%";
}

/** Unsigned share: 0.5 -> "50.0%". */
export function share(x: Num, digits = 1): string {
  if (x === null || !Number.isFinite(x)) return "–";
  return (x * 100).toFixed(digits) + "%";
}

/** A mean with 4 significant digits. */
export function num(x: Num): string {
  if (x === null || !Number.isFinite(x)) return "–";
  if (x !== 0 && Math.abs(x) < 0.01) return x.toExponential(2);
  return x.toPrecision(4).replace(/\.?0+$/, (m) => (m.includes(".") ? "" : m));
}

/** A p-value: 3 significant digits, scientific below 0.001. */
export function pval(p: Num): string {
  if (p === null || !Number.isFinite(p)) return "–";
  if (p < 1e-16) return "<1e-16"; // below double precision of 1 - p
  if (p < 0.001) return p.toExponential(1);
  return p.toFixed(3);
}

export function int(x: number | null): string {
  return x === null ? "–" : x.toLocaleString("en-US");
}

export function date(iso: string | null): string {
  return iso ? iso.slice(0, 10) : "–";
}
