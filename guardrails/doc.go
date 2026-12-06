// Package guardrails is the real-time safety path (extension A,
// docs/DESIGN.md §16): a Kafka consumer that keeps per-(experiment, variant)
// guardrail state in memory, evaluates always-valid detection rules every
// second, writes guardrail_status to Postgres, and alerts or stops
// experiments through the admin API with safety rails.
//
//	detect/   pure detection rules (port of analysis/stats/sequential.py)
//	hist/     fixed log-bucket latency histogram
//	engine/   event-time windows, cumulative state, unit join, evaluation (no I/O)
//	actions/  alert / auto-kill with idempotency, circuit breaker, cooldown
//	job/      Kafka source, Postgres checkpoint/config/status, the run loop
package guardrails
