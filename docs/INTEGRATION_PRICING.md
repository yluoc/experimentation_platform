# Integrating a pricing service: A/B testing surge rules

How an external fare service uses abplatform to A/B test two surge-pricing rules. The runnable version is [`examples/pricing-sim/`](../examples/pricing-sim/): a simulated fare service with a seeded demand model and known true effects. `make pricing-demo` runs it end to end, and `make pricing-aa` calibrates it. Results are in [`docs/results/v2/pricing/`](results/v2/pricing/).

## 1. The experiment

| | |
|---|---|
| Key | `surge_rule_v1` |
| Unit | the rider: `unit_type` = `rider_id`, the rider's stable account ID. The platform names unit types after the ID field, as with `user_id`. |
| Layer | `pricing`: every pricing experiment shares it, so a rider is in at most one pricing experiment at a time. |
| Variants | `control` (today's rule) 50%, `treatment` (the new rule) 50%. |
| Primary metric | `revenue_per_rider` |
| Guardrail | `cancellation_rate` (lower is better; the analysis flags a significant increase). |
| Metrics | `revenue_per_rider`, `booking_conversion`, `fare_per_trip`, `cancellation_rate` |

Created through the admin API, which is what `deploy/pricing-demo.sh` does:

```
POST /layers       {"key": "pricing", "description": "surge pricing"}
POST /experiments  {"key": "surge_rule_v1", "layer_id": <id>, "unit_type": "rider_id", "owner": "pricing-team",
                    "primary_metric": "revenue_per_rider", "guardrails": ["cancellation_rate"],
                    "metrics": ["revenue_per_rider", "booking_conversion", "fare_per_trip", "cancellation_rate"],
                    "allocation": [{"start": 0, "end": 10000}],
                    "variants": [{"key": "control", "is_control": true, "split": {"start": 0, "end": 5000}, "payload": {...}},
                                 {"key": "treatment", "split": {"start": 5000, "end": 10000}, "payload": {...}}]}
POST /experiments/<id>/start
```

`metrics` (added in phase 17) lists the analysis metrics. It must include the primary metric and the guardrails. Like those two, it is frozen once the experiment starts (pre-registration).

## 2. The variant payload (`payload_json`), schema version 1

Each variant carries the full rule, so the fare service has no rule names hard-coded beyond the schema:

```json
{
  "schema_version": 1,
  "rule": "demand_scaled",
  "base_fare": 3.0,
  "per_km": 1.6,
  "surge_cap": 2.0,
  "uplift": 1.08
}
```

| Field | Meaning | Valid |
|---|---|---|
| `schema_version` | payload schema version; the service rejects versions it doesn't know | `1` |
| `rule` | rule name, for logs and dashboards | any string; `baseline` is today's rule |
| `base_fare`, `per_km` | fare = (base_fare + per_km × km) × min(surge, surge_cap) × uplift | ≥ 0 |
| `surge_cap` | the highest surge multiplier applied | ≥ 1 |
| `uplift` | a flat multiplier on the surged fare | (0, 2] |

Missing fields take the default rule's values. A new field that changes the rule's meaning needs `schema_version: 2`. Old services then fall back to the default rule instead of misreading it. Code: `ParseRule` in `examples/pricing-sim/model.go`.

## 3. Where to call `GetVariant`: at fare quote

```go
u := eval.UnitContext{IDs: map[string]string{"rider_id": riderID}, Attrs: map[string]string{"city": city}}
rule := DefaultRule
if a, in := sdk.GetVariant(ctx, "surge_rule_v1", u); in {
	if r, err := ParseRule(a.Payload); err == nil {
		rule = r
	} // else: unusable payload -> default rule, count it, alert on it
}
fare := rule.Price(km, surge)
```

- **Call it when the rider sees a price**, i.e. at quote time, not at booking. That makes the exposure the moment the treatment can affect the rider. Riders who see a quote and don't book are in the denominator of booking conversion. Calling at booking would condition on the outcome and bias every metric.
- `GetVariant` is evaluated locally (hash plus range checks, about 50 ns; `docs/results/phase1-bench.txt`), so it can run on every quote. The SDK logs the exposure, de-duplicated per rider and variant.
- **No config fallback:** before the first config arrives, or if the rider isn't in the experiment, the service uses `DefaultRule` and **logs no exposure** (`in == false`). The same applies when the payload doesn't parse, but then it counts the error. A pricing service must never fail a quote over experiment config.

## 4. Events

| Event (`metric_name`) | When | `value` |
|---|---|---|
| `fare_quote` | a fare is shown to the rider | 1 |
| `booking` | the rider books at that fare | 1 |
| `cancellation` | a booking is cancelled (by rider or driver) | 1 |
| `trip_completed` | the trip ends and is paid | 1 |
| `fare_amount` | with `trip_completed` | the fare charged |

**SDK `Track` or producing to `metrics.v1` directly?** The SDK supports this use: `client.Track(ctx, unit, metricName, value)` sends a `MetricEvent` with the rider as unit (`Options.TrackUnitType = "rider_id"`), the current time, and the rider's assignments. It never blocks, and drops are counted (`MetricStats()`). Use `Track` from the fare service, which already runs the SDK, for `fare_quote` and `booking`.

`trip_completed`, `fare_amount` and `cancellation` usually happen in other systems (trip and billing services) that don't run the SDK. They can produce `abplatform.v1.MetricEvent` to `metrics.v1` directly, for example with `kafkasink.NewMetrics`, using `unit_type = "rider_id"` and the same rider ID. The analysis joins metric events to exposures by `(unit_type, unit_id)` and counts events from the rider's first exposure on (`analysis/sql/03_unit_metrics.sql`). It doesn't need the assignment tags. The simulator sends everything with `Track`, because it plays all those systems in one process.

## 5. Metrics

Defined in `analysis/metrics.py`, with direction (phase 15). They are checked against pandas/scipy in `analysis/tests/test_pricing_metrics.py`.

| Metric | Definition | Kind | Direction | Role |
|---|---|---|---|---|
| `revenue_per_rider` | Σ `fare_amount` per rider, averaged over riders | mean (Welch) | higher is better | primary |
| `booking_conversion` | Σ `booking` / Σ `fare_quote` | ratio (delta method) | higher is better | secondary |
| `fare_per_trip` | Σ `fare_amount` / Σ `trip_completed` | ratio | **neutral** | secondary |
| `cancellation_rate` | Σ `cancellation` / Σ `booking` | ratio | lower is better | guardrail |

`fare_per_trip` is neutral: a higher fare is the intended mechanism, not good or bad in itself. The dashboard shows it as "changed", not green or red, and it can't be a guardrail. The decision metric is `revenue_per_rider`, read together with `booking_conversion` (does the higher price cost bookings?) and the cancellation guardrail.

All ratios are per-rider sums with delta-method variance, because quotes from the same rider are correlated. A quote-level conversion test would understate the variance.

## 6. The simulated demand model and its true effects

`examples/pricing-sim/model.go` (`Demand`, `TrueEffects`; tested by Monte Carlo in `model_test.go`):

- A rider gets 1 + Poisson(1.5) quotes, with trip length log-normal (median 4 km) and surge 1 + Exp(mean 0.25).
- A rider's booking probability is p = 0.06 + 0.48 × Beta(4, 4), mean 0.30. Riders quoted by a non-default rule book with p − 0.02. That is the true conversion effect, fixed in the simulation, not derived from price.
- 8% of bookings are cancelled, in both arms.

| Metric | True effect of the treatment rule (uplift 1.08) |
|---|---|
| `booking_conversion` | −2.00 pp (absolute) |
| `fare_per_trip` | +8.00% (relative); fares are rounded to the cent |
| `revenue_per_rider` | (1 − 0.02/0.30) × 1.08 − 1 = +0.80% (relative) |
| `cancellation_rate` | 0 |

The model deliberately makes the price rise and the conversion drop independent, so the truth has a closed form. A real demand curve would tie them together through price elasticity. The kit's point is that the pipeline recovers whatever the true effects are.

## 7. Running it

```bash
make up && make pricing-demo   # admin API -> sim (SDK, Kafka) -> sink -> Airflow -> scorecard vs truth
make pricing-aa                # 200 seeds A/A (FPR) + A/B (CI coverage), direct to Parquet
```

`make pricing-demo` also creates an A/A experiment, `surge_rule_aa`, in its own layer (`pricing-aa`), so every rider is in both. Its arms carry the same rule, and the report checks that each of its CIs contains 0.
