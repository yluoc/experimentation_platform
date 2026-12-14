import type { PipelineRun, Provenance as P } from "../api";
import { date } from "../format";

function run(r: PipelineRun) {
  return (
    <>
      <span className={`badge ${r.status === "success" ? "badge-green" : r.status === "failed" ? "badge-red" : "badge-yellow"}`}>
        {r.status}
      </span>{" "}
      {r.trigger} run for {r.run_date}
      {r.finished_at && <> · finished {r.finished_at.replace("T", " ").slice(0, 16)} UTC</>}
      {r.error && <> · {r.error}</>}
    </>
  );
}

/** "How this was computed": the run, data window, engine and input fingerprint of the rows shown. */
export function Provenance({ p }: { p: P }) {
  return (
    <details className="provenance" data-testid="provenance">
      <summary>How this was computed</summary>
      <dl>
        <dt>Data window</dt>
        <dd data-testid="prov-window">
          as-of {date(p.window_start)} → {date(p.window_end)} (cumulative from the experiment start)
        </dd>
        <dt>Run date</dt>
        <dd data-testid="prov-run-date">{p.run_date ?? "– (loaded before provenance was recorded)"}</dd>
        <dt>Engine</dt>
        <dd data-testid="prov-engine">
          {p.engine ? (
            <>
              {p.engine} ({p.engine_version}), SQL version <code>{p.sql_version}</code>
            </>
          ) : (
            "–"
          )}
        </dd>
        <dt>Input fingerprint</dt>
        <dd data-testid="prov-fingerprint">
          {p.input_fingerprint ? <code title={p.input_fingerprint}>{p.input_fingerprint.slice(0, 16)}</code> : "– (analysis CLI)"}
        </dd>
        <dt>Produced by</dt>
        <dd data-testid="prov-produced-by">{p.produced_by ? run(p.produced_by) : "–"}</dd>
        <dt>Last pipeline run</dt>
        <dd data-testid="prov-last-run">{p.last_run ? run(p.last_run) : "none recorded"}</dd>
        <dt>SQL</dt>
        <dd>
          <a href={p.sql_files} target="_blank" rel="noreferrer">
            analysis/sql/ (the six stages)
          </a>
        </dd>
      </dl>
    </details>
  );
}
