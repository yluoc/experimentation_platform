#!/usr/bin/env bash
# The data steps of `make demo`, run inside the pipeline image. The caller
# (deploy/demo.sh) waits for the sink between them.
#
#   demo-pipeline.sh datasets   the real datasets (phase 11): adapt each one
#                               found under $ABP_RAW_DIR (Criteo sampled to
#                               $CRITEO_SAMPLE) and replay it into Redpanda in
#                               event-time order (bin/replay -mode kafka)
#   demo-pipeline.sh datasets-register
#                               register them as imported experiments
#   demo-pipeline.sh print-results
#                               print the primary-metric results as of
#                               $DATASETS_LAST (demo.sh runs the Airflow DAG
#                               between the two)
#
# Environment: ABP_DATABASE_URL, BROKERS, RUN (run dir), ABP_RAW_DIR,
# CRITEO_SAMPLE, DATASETS_LAST, DATASETS (default: all three).
set -euo pipefail
cd "$(dirname "$0")/.."

RUN=${RUN:-/data/runs/demo}
BROKERS=${BROKERS:-redpanda:9092}

CRITEO_SAMPLE=${CRITEO_SAMPLE:-0.05}
DATASETS_LAST=${DATASETS_LAST:-2026-11-22}  # Cookie Cats' last day; the others stop earlier

step=${1:?usage: demo-pipeline.sh datasets|datasets-register|print-results}

# The results table: the decision-basis estimate (CUPED where available) of
# each experiment's primary metric, as the dashboard shows it.
print_results() { # print_results AS_OF
  psql "$ABP_DATABASE_URL" -X -q -c "
    SELECT experiment_key AS experiment, metric, decision_basis AS basis,
           round(100 * CASE WHEN c THEN cuped_rel_effect ELSE rel_effect END::numeric, 2) AS lift_pct,
           format('[%s, %s]',
             round(100 * CASE WHEN c THEN cuped_rel_ci_low ELSE rel_ci_low END::numeric, 2),
             round(100 * CASE WHEN c THEN cuped_rel_ci_high ELSE rel_ci_high END::numeric, 2)) AS ci_95_pct,
           to_char(CASE WHEN c THEN cuped_p_value ELSE p_value END, '9.9EEEE') AS p,
           to_char(srm_p_value, '9.9EEEE') AS srm_p, trust_status AS trust
    FROM (SELECT r.*, r.decision_basis = 'cuped' AND r.cuped_rel_effect IS NOT NULL AS c
          FROM results r JOIN experiments e ON e.id = r.experiment_id
          WHERE r.as_of_date = (SELECT max(as_of_date) FROM results x
                                WHERE x.experiment_id = r.experiment_id AND x.as_of_date <= '$1')
            AND NOT r.is_control AND r.metric = e.primary_metric) x
    ORDER BY experiment_id, variant"
}

t0=$(date +%s)
case "$step" in
datasets)
  rm -rf -- "${RUN:?}"
  mkdir -p "$RUN"
  names=()
  for key in ${DATASETS:-hillstrom cookie_cats criteo_uplift}; do
    sample=(); [[ $key == criteo_uplift ]] && sample=(--sample "$CRITEO_SAMPLE")
    python -m datasets adapt "$key" "${sample[@]}" --out "$RUN/datasets" | tee -a "$RUN/adapt.log"
  done
  for d in "$RUN"/datasets/*/; do
    name=$(basename "$d")
    names+=("$name")
    bin/replay -mode kafka -brokers "$BROKERS" -in "$d/events.tsv" -checkpoint "$d/replay.ckpt"
  done
  (( ${#names[@]} > 0 )) || { echo "no dataset under $ABP_RAW_DIR: run make datasets" >&2; exit 1; }
  printf '%s\n' "${names[@]}" >"$RUN/names"
  ;;
datasets-register)
  : "${ABP_DATABASE_URL:?set ABP_DATABASE_URL}"
  mapfile -t keys < <(sed 's/-s[0-9.]*$//' "$RUN/names")
  python -m datasets register --db "$ABP_DATABASE_URL" "${keys[@]}"
  ;;
print-results)
  : "${ABP_DATABASE_URL:?set ABP_DATABASE_URL}"
  print_results "$DATASETS_LAST"
  ;;
*)
  echo "unknown step $step" >&2; exit 2 ;;
esac
echo "demo-pipeline $step: $(( $(date +%s) - t0 )) s"
