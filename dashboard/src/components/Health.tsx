import { Bar, BarChart, CartesianGrid, Legend, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import type { HealthResponse } from "../api";
import { date, int, pval, share } from "../format";

const COLORS = ["#7f8c8d", "#1f5fa8", "#e67e22", "#27ae60", "#8e44ad"];

/** Exposed units per variant per day against the configured split, and SRM by day. */
export function Health({ h }: { h: HealthResponse }) {
  const days = [...new Set(h.exposures.map((e) => e.as_of))];
  const variants = h.variants.length > 0 ? h.variants.map((v) => v.key) : [...new Set(h.exposures.map((e) => e.variant))];
  const expected = new Map(h.variants.map((v) => [v.key, v.expected_share]));
  const data = days.map((d) => {
    const row: Record<string, string | number> = { as_of: d.slice(5) };
    for (const e of h.exposures.filter((x) => x.as_of === d)) row[e.variant] = e.new_units;
    return row;
  });
  const lastDay = days[days.length - 1];
  const last = h.exposures.filter((e) => e.as_of === lastDay);
  const srm = new Map(h.srm.map((s) => [s.as_of, s]));
  return (
    <div>
      <p>
        Results computed at {h.computed_at ? h.computed_at.replace("T", " ").slice(0, 19) + " UTC" : "–"}; newest
        as-of date {date(h.freshness.latest_as_of)}
        {h.freshness.expected_as_of && <> (expected {h.freshness.expected_as_of})</>}.
      </p>
      <h3>Units exposed per day, by variant</h3>
      <ResponsiveContainer width="100%" height={260}>
        <BarChart data={data} margin={{ left: 10, right: 20 }}>
          <CartesianGrid strokeDasharray="3 3" />
          <XAxis dataKey="as_of" />
          <YAxis width={60} />
          <Tooltip />
          <Legend />
          {variants.map((v, i) => (
            <Bar key={v} dataKey={v} fill={COLORS[i % COLORS.length]} isAnimationActive={false} />
          ))}
        </BarChart>
      </ResponsiveContainer>
      <h3>Split as of {lastDay ? date(lastDay) : "–"} (cumulative)</h3>
      <table className="scorecard" data-testid="split">
        <thead>
          <tr>
            <th>Variant</th>
            <th className="num">Units</th>
            <th className="num">Observed share</th>
            <th className="num">Expected share</th>
            <th className="num">Difference</th>
          </tr>
        </thead>
        <tbody>
          {last.map((e) => {
            const exp = expected.get(e.variant);
            const diff = exp !== undefined && e.share !== null ? e.share - exp : null;
            return (
              <tr key={e.variant}>
                <td>{e.variant}</td>
                <td className="num">{int(e.units)}</td>
                <td className="num">{share(e.share, 2)}</td>
                <td className="num">{exp === undefined ? "unknown" : share(exp, 2)}</td>
                <td className="num">{diff === null ? "–" : (diff > 0 ? "+" : "") + (diff * 100).toFixed(2) + " pp"}</td>
              </tr>
            );
          })}
        </tbody>
      </table>
      <h3>New units per day and SRM test (cumulative counts)</h3>
      <table className="scorecard compact">
        <thead>
          <tr>
            <th>As of</th>
            {variants.map((v) => (
              <th key={v} className="num">
                {v} (share of day)
              </th>
            ))}
            <th className="num">SRM p</th>
          </tr>
        </thead>
        <tbody>
          {days.map((d) => (
            <tr key={d} className={srm.get(d)?.flag ? "row-bad" : undefined}>
              <td>{d}</td>
              {variants.map((v) => {
                const e = h.exposures.find((x) => x.as_of === d && x.variant === v);
                return (
                  <td key={v} className="num">
                    {e ? `${int(e.new_units)} (${share(e.day_share)})` : "–"}
                  </td>
                );
              })}
              <td className="num">{pval(srm.get(d)?.p_value ?? null)}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
