# pricing-sim

A simulated external fare service that A/B tests two surge-pricing rules with the abplatform Go SDK. The guide is [`docs/INTEGRATION_PRICING.md`](../../docs/INTEGRATION_PRICING.md).

- `model.go`: the versioned rule payload (`SurgeRule`, `ParseRule`), the fare formula, and the seeded demand model with its closed-form true effects (`Demand`, `TrueEffects`).
- `main.go`: the service. `-mode kafka` uses the real SDK client against the assignment service: config over gRPC, `GetVariant` at each fare quote, `Track` for the events, everything to Kafka. `-mode lines` uses the SDK evaluator on a local snapshot and writes event lines with simulated timestamps, for `replay -mode parquet`.
- `model_test.go`: the payload fallback, the fare formula, and a Monte Carlo check that the simulated population matches `TrueEffects`.

It is a separate Go module that imports the SDK by its public path, with a `replace` to this checkout. It is deliberately not in `go.work`; build it with `GOWORK=off`, the way an outside service resolves the SDK:

```bash
cd examples/pricing-sim && GOWORK=off go build -o ../../bin/pricing-sim . && GOWORK=off go test ./...
make pricing-demo      # end to end on docker compose
make pricing-aa        # 200-seed A/A and coverage, direct to Parquet
```
