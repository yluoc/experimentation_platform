import { useState, type FormEvent } from "react";
import { api, ApiError, type AdminExperiment, type Range } from "../api";
import { useAsync } from "../useAsync";

export const BUCKETS = 10000;

/** "0-2000, 5000-6000" -> [{start: 0, end: 2000}, {start: 5000, end: 6000}] (half-open bucket ranges). */
export function parseRanges(s: string): Range[] {
  const out: Range[] = [];
  for (const part of s.split(",").map((x) => x.trim()).filter(Boolean)) {
    const m = /^(\d+)\s*-\s*(\d+)$/.exec(part);
    if (!m) throw new Error(`"${part}" is not a range like 0-2000`);
    const r = { start: Number(m[1]), end: Number(m[2]) };
    if (r.start >= r.end || r.end > BUCKETS) throw new Error(`"${part}": need start < end <= ${BUCKETS}`);
    out.push(r);
  }
  return out;
}

export function formatRanges(rs: Range[]): string {
  return rs.map((r) => `${r.start}-${r.end}`).join(", ");
}

export function coverage(rs: Range[]): number {
  return rs.reduce((a, r) => a + r.end - r.start, 0) / BUCKETS;
}

/** Variant weights in percent -> contiguous splits of [0, 10000). */
export function splits(weights: number[]): Range[] {
  const total = weights.reduce((a, b) => a + b, 0);
  if (Math.abs(total - 100) > 1e-9) throw new Error(`variant weights add up to ${total}%, not 100%`);
  let start = 0;
  return weights.map((w, i) => {
    const end = i === weights.length - 1 ? BUCKETS : start + Math.round((w / 100) * BUCKETS);
    const r = { start, end };
    start = end;
    return r;
  });
}

function message(e: unknown): string {
  if (e instanceof ApiError) return `${e.status}: ${e.message}`;
  return e instanceof Error ? e.message : String(e);
}

export function Admin() {
  const layers = useAsync(api.layers, []);
  const exps = useAsync(api.adminExperiments, []);
  if (layers.error || exps.error)
    return (
      <p className="error">
        Admin API unavailable ({layers.error ?? exps.error}). Run <code>make run-assignment</code>.
      </p>
    );
  if (!layers.data || !exps.data) return <p>Loading…</p>;
  const layerKey = new Map(layers.data.map((l) => [l.id, l.key]));
  return (
    <div>
      <h2>Admin</h2>
      <p className="muted">
        Calls go to the assignment service through the results API (/api/admin). Running experiments only accept
        safe changes; the service answers 409 with the reason otherwise.
      </p>
      <h3>Experiments</h3>
      <table className="scorecard" data-testid="admin-experiments">
        <thead>
          <tr>
            <th>Experiment</th>
            <th>Layer</th>
            <th>Status</th>
            <th>Allocation</th>
            <th>Actions</th>
          </tr>
        </thead>
        <tbody>
          {exps.data.map((e) => (
            <tr key={e.id}>
              <td>
                {e.key} <span className="muted">#{e.id}</span>
              </td>
              <td>{layerKey.get(e.layer_id) ?? e.layer_id}</td>
              <td>
                <span className={`status status-${e.status}`}>{e.status}</span>
                {e.source === "imported" && <span className="status status-imported"> imported</span>}
              </td>
              <td>
                {e.status === "stopped" ? (
                  <span className="muted">released</span>
                ) : (
                  <>
                    {formatRanges(e.allocation) || "–"}{" "}
                    <span className="muted">({(coverage(e.allocation) * 100).toFixed(0)}% of layer)</span>
                  </>
                )}
              </td>
              <td>
                <Actions e={e} onChange={exps.reload} />
              </td>
            </tr>
          ))}
        </tbody>
      </table>
      <CreateExperiment layers={layers.data} onCreated={exps.reload} />
      <CreateLayer onCreated={layers.reload} />
    </div>
  );
}

function Actions({ e, onChange }: { e: AdminExperiment; onChange: () => void }) {
  const [err, setErr] = useState<string | null>(null);
  const run = (f: () => Promise<unknown>) => async () => {
    setErr(null);
    try {
      await f();
      onChange();
    } catch (x) {
      setErr(message(x));
    }
  };
  if (e.source === "imported") return <span className="muted">read-only (imported dataset)</span>;
  return (
    <div>
      {e.status === "draft" && <button onClick={run(() => api.start(e.id))}>Start</button>}
      {e.status === "running" && (
        <>
          <button
            onClick={() => {
              if (window.confirm(`Stop ${e.key}? A stopped experiment cannot be restarted.`)) void run(() => api.stop(e.id))();
            }}
          >
            Stop
          </button>
          <RampForm experiment={e} onDone={onChange} />
        </>
      )}
      {err && <p className="error">{err}</p>}
    </div>
  );
}

/**
 * Change a running experiment's allocation. Only adding buckets is safe;
 * shrinking or moving them re-randomises units, and the assignment service
 * rejects it with 409 and the reason, which is shown as is.
 */
export function RampForm({ experiment, onDone }: { experiment: AdminExperiment; onDone: () => void }) {
  const [text, setText] = useState(formatRanges(experiment.allocation));
  const [err, setErr] = useState<string | null>(null);
  const [ok, setOk] = useState<string | null>(null);
  const submit = async (ev: FormEvent) => {
    ev.preventDefault();
    setErr(null);
    setOk(null);
    try {
      const rs = parseRanges(text);
      const res = await api.ramp(experiment.id, rs);
      setOk(`Allocation is now ${formatRanges(res.allocation)} (${(coverage(res.allocation) * 100).toFixed(0)}% of layer).`);
      onDone();
    } catch (x) {
      setErr(message(x));
    }
  };
  return (
    <form className="ramp" onSubmit={submit}>
      <label>
        Ramp to buckets{" "}
        <input value={text} onChange={(e) => setText(e.target.value)} aria-label={`allocation of ${experiment.key}`} size={22} />
      </label>{" "}
      <button type="submit">Ramp</button>
      {err && (
        <p className="error" role="alert">
          Rejected: {err}
        </p>
      )}
      {ok && <p className="ok">{ok}</p>}
    </form>
  );
}

interface VariantDraft {
  key: string;
  weight: number;
}

function CreateExperiment({ layers, onCreated }: { layers: { id: number; key: string }[]; onCreated: () => void }) {
  const [key, setKey] = useState("");
  const [layerId, setLayerId] = useState(layers[0]?.id ?? 0);
  const [owner, setOwner] = useState("");
  const [primary, setPrimary] = useState("sessions");
  const [guardrails, setGuardrails] = useState("latency_per_session");
  const [hypothesis, setHypothesis] = useState("");
  const [variants, setVariants] = useState<VariantDraft[]>([
    { key: "control", weight: 50 },
    { key: "treatment", weight: 50 },
  ]);
  const [alloc, setAlloc] = useState("0-1000");
  const [targeting, setTargeting] = useState("");
  const [err, setErr] = useState<string | null>(null);
  const [ok, setOk] = useState<string | null>(null);

  const submit = async (ev: FormEvent) => {
    ev.preventDefault();
    setErr(null);
    setOk(null);
    try {
      const sp = splits(variants.map((v) => v.weight));
      const e = await api.createExperiment({
        key,
        layer_id: Number(layerId),
        owner,
        hypothesis,
        primary_metric: primary,
        guardrails: guardrails.split(",").map((g) => g.trim()).filter(Boolean),
        variants: variants.map((v, i) => ({ key: v.key, is_control: i === 0, split: sp[i] })),
        allocation: parseRanges(alloc),
        targeting: targeting.trim() ? JSON.parse(targeting) : undefined,
      });
      setOk(`Created ${e.key} (#${e.id}) as a draft; start it from the table above.`);
      onCreated();
    } catch (x) {
      setErr(message(x));
    }
  };
  const setVariant = (i: number, v: Partial<VariantDraft>) =>
    setVariants(variants.map((x, j) => (j === i ? { ...x, ...v } : x)));

  return (
    <form className="card" onSubmit={submit} aria-label="create experiment">
      <h3>Create experiment</h3>
      <div className="grid">
        <label>
          Key <input value={key} onChange={(e) => setKey(e.target.value)} required pattern="[a-z0-9][a-z0-9_.\-]*" />
        </label>
        <label>
          Layer{" "}
          <select value={layerId} onChange={(e) => setLayerId(Number(e.target.value))}>
            {layers.map((l) => (
              <option key={l.id} value={l.id}>
                {l.key}
              </option>
            ))}
          </select>
        </label>
        <label>
          Owner <input value={owner} onChange={(e) => setOwner(e.target.value)} required />
        </label>
        <label>
          Primary metric <input value={primary} onChange={(e) => setPrimary(e.target.value)} />
        </label>
        <label>
          Guardrails <input value={guardrails} onChange={(e) => setGuardrails(e.target.value)} />
        </label>
        <label>
          Allocation (layer buckets of 10000){" "}
          <input value={alloc} onChange={(e) => setAlloc(e.target.value)} placeholder="0-1000" />
        </label>
        <label className="wide">
          Hypothesis <input value={hypothesis} onChange={(e) => setHypothesis(e.target.value)} />
        </label>
      </div>
      <fieldset>
        <legend>Variants (the first is the control; weights in %)</legend>
        {variants.map((v, i) => (
          <div key={i}>
            <input value={v.key} onChange={(e) => setVariant(i, { key: e.target.value })} aria-label={`variant ${i} key`} />{" "}
            <input
              type="number"
              value={v.weight}
              min={0}
              max={100}
              onChange={(e) => setVariant(i, { weight: Number(e.target.value) })}
              aria-label={`variant ${i} weight`}
            />
            %{" "}
            {i > 0 && (
              <button type="button" onClick={() => setVariants(variants.filter((_, j) => j !== i))}>
                remove
              </button>
            )}
          </div>
        ))}
        <button type="button" onClick={() => setVariants([...variants, { key: `v${variants.length}`, weight: 0 }])}>
          add variant
        </button>
      </fieldset>
      <label className="wide">
        Targeting (optional, protojson TargetingGroup)
        <textarea
          value={targeting}
          onChange={(e) => setTargeting(e.target.value)}
          rows={3}
          placeholder='{"op":"OP_AND","conditions":[{"attribute":"country","operator":"OPERATOR_IN","values":["US","CA"]}]}'
        />
      </label>
      <button type="submit">Create draft</button>
      {err && (
        <p className="error" role="alert">
          {err}
        </p>
      )}
      {ok && <p className="ok">{ok}</p>}
    </form>
  );
}

function CreateLayer({ onCreated }: { onCreated: () => void }) {
  const [key, setKey] = useState("");
  const [err, setErr] = useState<string | null>(null);
  return (
    <form
      className="card"
      onSubmit={async (ev) => {
        ev.preventDefault();
        setErr(null);
        try {
          await api.createLayer(key, "");
          setKey("");
          onCreated();
        } catch (x) {
          setErr(message(x));
        }
      }}
    >
      <h3>Create layer</h3>
      <label>
        Key <input value={key} onChange={(e) => setKey(e.target.value)} required />
      </label>{" "}
      <button type="submit">Create</button>
      {err && <p className="error">{err}</p>}
    </form>
  );
}
