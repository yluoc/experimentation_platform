// Number formatting shared by the pages.
import type { MetricDirection, Num } from "./api";
import catalog from "./metrics.json";

// pct, num and pval live in numfmt.ts (no JSON import, so the Playwright data
// check can use the same formatters as the page).
export { num, pct, pval } from "./numfmt";

const METRICS: Record<string, { display: string; type: string; kind: string; direction: string }> = catalog;

/** A metric's good direction from the analysis catalogue (the API sends the same,
 * from Postgres metric_catalog; this is the fallback for older rows). */
export function metricDirection(name: string): MetricDirection | null {
  const d = METRICS[name]?.direction;
  return d === "higher_is_better" || d === "lower_is_better" || d === "neutral" ? d : null;
}

/** A metric's display name from the analysis catalogue (analysis/metrics.py). */
export function metricLabel(name: string): string {
  return METRICS[name]?.display ?? name;
}


/** Unsigned share: 0.5 -> "50.0%". */
export function share(x: Num, digits = 1): string {
  if (x === null || !Number.isFinite(x)) return "–";
  return (x * 100).toFixed(digits) + "%";
}



export function int(x: number | null): string {
  return x === null ? "–" : x.toLocaleString("en-US");
}

export function date(iso: string | null): string {
  return iso ? iso.slice(0, 10) : "–";
}
