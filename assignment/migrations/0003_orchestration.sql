-- 0003_orchestration: what the daily pipeline (orchestration/, phase 5) adds.
--
-- results.trust_status: set by the srm_checks asset after the results of a run
-- are loaded. NULL means "not checked yet" (the row was just (re)written and
-- the checks have not run, or a blocking check stopped them); 'untrusted'
-- rows get a banner in the dashboard. untrusted_reasons lists why ('srm').
ALTER TABLE results
    ADD COLUMN trust_status text CHECK (trust_status IN ('trusted', 'untrusted')),
    ADD COLUMN untrusted_reasons text[];

-- The experiment registry the pipeline builds from Postgres needs the
-- guardrail metrics of each experiment (analysis/spec.py). The default is the
-- analysis default; the admin API does not set it yet.
ALTER TABLE experiments
    ADD COLUMN guardrails text[] NOT NULL DEFAULT '{latency_per_session}';
