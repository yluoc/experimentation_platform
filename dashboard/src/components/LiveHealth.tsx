import {
  CartesianGrid,
  Legend,
  Line,
  LineChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import type { LiveCheck, LiveEvent, LiveResponse } from "../api";

const COLORS = ["#7f8c8d", "#1f5fa8", "#e67e22", "#27ae60", "#8e44ad"];

const BADGE: Record<LiveCheck["status"], string> = {
  ok: "badge badge-green",
  insufficient_data: "badge",
  triggered: "badge badge-red",
  incident: "badge badge-yellow",
};

const LABEL: Record<LiveCheck["status"], string> = {
  ok: "OK",
  insufficient_data: "not enough data",
  triggered: "TRIGGERED",
  incident: "platform incident",
};

function hhmm(ts: string) {
  return ts.slice(11, 16);
}

function fmt(v: number | null, digits = 4) {
  return v === null ? "–" : Number(v.toPrecision(digits)).toString();
}

/** Pivot windows to one row per minute with a column per variant. */
function pivot(
  l: LiveResponse,
  f: (w: LiveResponse["windows"][number]) => number | null,
) {
  const rows = new Map<string, Record<string, string | number | null>>();
  for (const w of l.windows) {
    const r = rows.get(w.window_start) ?? { t: hhmm(w.window_start) };
    r[w.variant] = f(w);
    rows.set(w.window_start, r);
  }
  return [...rows.values()];
}

function Chart({
  title,
  data,
  variants,
  unit,
}: {
  title: string;
  data: object[];
  variants: string[];
  unit: string;
}) {
  return (
    <div className="live-chart">
      <h4>{title}</h4>
      <ResponsiveContainer width="100%" height={180}>
        <LineChart data={data} margin={{ left: 10, right: 20 }}>
          <CartesianGrid strokeDasharray="3 3" />
          <XAxis dataKey="t" minTickGap={30} />
          <YAxis width={60} unit={unit} />
          <Tooltip />
          <Legend />
          {variants.map((v, i) => (
            <Line
              key={v}
              dataKey={v}
              stroke={COLORS[i % COLORS.length]}
              dot={false}
              isAnimationActive={false}
            />
          ))}
        </LineChart>
      </ResponsiveContainer>
    </div>
  );
}

function describe(e: LiveEvent): string {
  const d = e.detail ?? {};
  const why = typeof d.why === "string" ? ` (${d.why})` : "";
  switch (e.kind) {
    case "kill":
      return `auto-kill: ${e.check} triggered; experiment stopped${e.config_version ? ` (config v${e.config_version})` : ""}`;
    case "would_kill":
      return `dry run: ${e.check} would have stopped the experiment`;
    case "kill_suppressed":
      return `${e.check} triggered; kill suppressed${why}`;
    case "alert":
      return `alert: ${e.check} triggered`;
    case "incident_alert":
      return "platform-incident alert sent (control degrading too)";
    case "circuit_open":
      return "circuit breaker opened: auto-kill suspended, human needed";
    case "experiment.stop":
      return `stopped by ${e.actor}${e.config_version ? ` (config v${e.config_version})` : ""}`;
    case "experiment.start":
      return `started by ${e.actor}`;
    case "experiment.guardrail_settings":
      return `guardrail settings changed by ${e.actor}`;
    default:
      return `${e.kind} by ${e.actor ?? "–"}`;
  }
}

/** Real-time guardrails: last hour of 1-minute windows, check badges, kill timeline. */
export function LiveHealth({ l }: { l: LiveResponse }) {
  const variants = [...new Set(l.windows.map((w) => w.variant))].sort((a, b) =>
    a === "control" ? -1 : b === "control" ? 1 : a.localeCompare(b),
  );
  const minuteUnits = new Map<string, number>();
  for (const w of l.windows)
    minuteUnits.set(
      w.window_start,
      (minuteUnits.get(w.window_start) ?? 0) + w.new_units,
    );
  return (
    <div>
      <p>
        Auto-kill <b>{l.auto_kill_enabled ? "on" : "off"}</b>
        {l.dry_run && (
          <>
            {" "}
            · <b>dry run</b> (logs what it would do, takes no action)
          </>
        )}{" "}
        · status <b>{l.status}</b> · windows are event-time minutes; refreshed
        every 5 s.
      </p>
      <div className="checks" data-testid="checks">
        {l.checks.length === 0 && (
          <span className="muted">No guardrail evaluations yet.</span>
        )}
        {l.checks.map((c) => (
          <span
            key={c.check}
            className={BADGE[c.status]}
            title={JSON.stringify(c.detail)}
          >
            {c.check}: {LABEL[c.status]}
            {c.p_value !== null && c.status !== "insufficient_data" && (
              <> · p {fmt(c.p_value, 2)}</>
            )}
          </span>
        ))}
      </div>
      {l.windows.length === 0 ? (
        <p className="muted">
          No closed 1-minute windows yet (a window closes 2 minutes after it
          ends).
        </p>
      ) : (
        <div className="live-grid">
          <Chart
            title="Error rate (%)"
            unit="%"
            variants={variants}
            data={pivot(l, (w) =>
              w.error_rate === null ? null : 100 * w.error_rate,
            )}
          />
          <Chart
            title="p99 latency (ms)"
            unit=""
            variants={variants}
            data={pivot(l, (w) => w.latency_p99_ms)}
          />
          <Chart
            title="Share of new units (%)"
            unit="%"
            variants={variants}
            data={pivot(l, (w) => {
              const n = minuteUnits.get(w.window_start) ?? 0;
              return n > 0 ? (100 * w.new_units) / n : null;
            })}
          />
        </div>
      )}
      <h3>Kill history</h3>
      {l.timeline.length === 0 ? (
        <p className="muted">Nothing yet.</p>
      ) : (
        <table className="scorecard compact" data-testid="timeline">
          <thead>
            <tr>
              <th>Time (UTC)</th>
              <th>Event</th>
              <th>Numbers</th>
            </tr>
          </thead>
          <tbody>
            {l.timeline.map((e, i) => {
              const n = (e.detail?.numbers ?? null) as Record<
                string,
                number | null
              > | null;
              return (
                <tr
                  key={i}
                  className={
                    e.kind === "kill" || e.kind === "experiment.stop"
                      ? "row-kill"
                      : undefined
                  }
                >
                  <td>{e.ts.replace("T", " ").slice(0, 19)}</td>
                  <td>{describe(e)}</td>
                  <td className="muted">
                    {n
                      ? Object.entries(n)
                          .filter(([, v]) => v !== null)
                          .slice(0, 6)
                          .map(([k, v]) => `${k} ${fmt(v as number)}`)
                          .join(" · ")
                      : ""}
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
      )}
    </div>
  );
}
