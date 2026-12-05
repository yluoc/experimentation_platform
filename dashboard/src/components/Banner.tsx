import type { Freshness, Trust } from "../api";
import { pval } from "../format";

/**
 * Why an experiment's results must not be read: an SRM (or another failed
 * blocking-trust check from the pipeline), or stale data. Empty: trustworthy
 * as far as the platform knows.
 */
export function untrustedReasons(trust: Trust, freshness: Freshness): string[] {
  const out: string[] = [];
  if (trust.srm_flag || trust.reasons.includes("srm")) {
    out.push(
      `Sample ratio mismatch (SRM p = ${pval(trust.srm_p_value)}): the units per variant differ from the ` +
        "configured split, so exposures were lost or added unevenly. Effects may be biased; find the cause " +
        "before reading any metric.",
    );
  }
  for (const r of trust.reasons) {
    if (r !== "srm") out.push(`Data-quality check failed: ${r}.`);
  }
  if (freshness.stale) {
    out.push(
      `Data is stale: the newest results are for ${freshness.latest_as_of ?? "no day yet"}, expected ` +
        `${freshness.expected_as_of} (${freshness.lag_days} day${freshness.lag_days === 1 ? "" : "s"} behind).`,
    );
  }
  return out;
}

export function Banner({ trust, freshness }: { trust: Trust; freshness: Freshness }) {
  const reasons = untrustedReasons(trust, freshness);
  if (reasons.length > 0) {
    return (
      <div className="banner banner-red" role="alert">
        <strong>Results are untrusted.</strong>
        <ul>
          {reasons.map((r) => (
            <li key={r}>{r}</li>
          ))}
        </ul>
      </div>
    );
  }
  if (trust.status === "pending") {
    return (
      <div className="banner banner-yellow" role="status">
        Data-quality checks have not run on these results yet.
      </div>
    );
  }
  return null;
}

/** Compact SRM / trust badge for the experiment list. */
export function TrustBadge({ trust, stale }: { trust: Trust; stale: boolean }) {
  if (trust.srm_flag || trust.reasons.includes("srm"))
    return <span className="badge badge-red" title={`SRM p = ${pval(trust.srm_p_value)}`}>SRM</span>;
  if (trust.status === "untrusted") return <span className="badge badge-red">untrusted</span>;
  if (stale) return <span className="badge badge-red">stale</span>;
  if (trust.status === "pending") return <span className="badge badge-yellow">checks pending</span>;
  if (trust.status === "no_results") return <span className="badge">no results</span>;
  return <span className="badge badge-green" title={`SRM p = ${pval(trust.srm_p_value)}`}>OK</span>;
}
