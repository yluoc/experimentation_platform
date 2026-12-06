-- Phase 11: real A/B-test datasets imported as experiments (DESIGN.md §17).
--
-- source = 'imported': the experiment's assignment comes from a dataset, not
-- from the platform's hashing. It is registered already stopped (the data is
-- history), is never in a published config, and the admin API refuses every
-- change to it (ramp, start, stop, edit, delete).
--
-- metrics: the analysis metrics to compute (analysis/metrics.py); NULL means
-- the default set. Imported datasets list their own outcomes.
ALTER TABLE experiments
    ADD COLUMN source  text NOT NULL DEFAULT 'native' CHECK (source IN ('native', 'imported')),
    ADD COLUMN metrics text[];
