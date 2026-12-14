# v2 "before" measurements

Produced by [`measure_before.sh`](measure_before.sh) (`bash docs/results/v2/before/measure_before.sh` from the repo root, with Go, uv, Node and trivy on the PATH; it rebuilds images and runs `make demo`, which resets the `abp_demo` database). Measured at HEAD `67bd937` on 2026-12-14 UTC, before any v2 code. These are the v1 numbers that phase 14 compares against after PySpark and Dagster are removed.

| File | Command | Result |
|---|---|---|
| [images.txt](images.txt) | `make images`, `docker image ls` | pipeline 2.1 GB; assignment 31.8 MB, sink 39.7 MB, resultsapi 27.3 MB |
| [trivy.txt](trivy.txt) | `make scan` | Go images 0; pipeline OS packages 11 HIGH (stale `apt-get upgrade` cache layer; `make scan` exits 2); pipeline libraries 83 (HIGH 79, CRITICAL 4), PySpark jars |
| [make-test.txt](make-test.txt) | `make test` | 213 s; Python 169 passed / 9 skipped; Vitest 40 passed |
| [demo.txt](demo.txt) | `make demo` | 217 s (script total), 218 s wall |
