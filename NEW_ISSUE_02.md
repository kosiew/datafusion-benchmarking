# Runner image lacks `tpcgen-cli`, so every TPC-H / TPC-DS benchmark fails

## Problem

Since apache/datafusion#28260 (merged 2026-12-14), `bench.sh` on DataFusion
`main` generates TPC-H and TPC-DS data with `tpcgen-cli`. The runner image still
installs only `tpchgen-cli` (`runner/Dockerfile`, tools stage and final-stage
`COPY`).

The runner always takes `bench.sh` from `main`, so on a cache miss:

1. `cache_data.sh` runs `./bench.sh data tpch`, which exits with
   `tpcgen-cli could not be found`. Because of #54, no cache upload happens.
2. The runner ignores that failure (`bench_datafusion.rs` `cache_data`:
   `let _ = shell::run_command(...)`) and goes on to the run step.
3. The run step fails on the baseline side, on an empty table:

```
Running `/workspace/datafusion-base/target/release/benchmark_runner tpch --format parquet --scale-factor 1 --path /workspace/datafusion-bench/benchmarks/data ...`
Error: Execution error: Error in result on row 1, column 1 running query "
SELECT COUNT(*) > 0 from lineitem;": expected value "true" but got value "false" in row: ["false"]
```

Seen on apache/datafusion#27740 with `run benchmark tpch`, at both default and
128 target partitions. The SQL suite is the same at both refs, so the commits
being compared are not the cause.

Affected: every `bench.sh` suite that generates data through `data_tpch` or
`data_tpcds` when the cache has no copy. That includes `tpch*`, `tpch_mem*`,
`tpch_csv*`, `sort_tpch*`, `topk_tpch`, `topk_sorted_tpch`, `sort_pushdown*`
and `tpcds`.

## Why it matters

- The most commonly requested benchmarks can't be run for any PR.
- The error points at the query (`COUNT(*) > 0` is `false`), not at the
  missing tool. People think their PR or their trigger comment is broken, then
  re-trigger and burn spot-node hours on runs that can't succeed.

## Invariant / desired behavior

- The runner image provides every data generator that DataFusion `main`'s
  `bench.sh` calls.
- If data generation fails, the job fails right there and reports that
  generation failed, with the generator's error. It never runs queries on
  missing data.

## Proposed direction

1. **Must:** in `runner/Dockerfile`, install `tpcgen-cli` with
   `cargo binstall -y --no-symlinks --version ^4 tpcgen-cli` in the tools stage.
   Copy `/usr/local/cargo/bin/tpcgen-cli` into the final stage. Keep
   `tpchgen-cli` so `baseline: ref:` comparisons against older checkouts keep
   working (their own `bench.sh data` is never used, but keeping it costs
   little).
2. **Should:** make the runner fail on data-generation failure.
   - `cache_data.sh` exits non-zero when `bench.sh data` fails (after it skips
     the upload).
   - `cache_data` in `controller/src/runner/bench_datafusion.rs` returns
     `anyhow::Result` and propagates the error with context naming the
     benchmark.
   - The PR comment says data generation failed, instead of posting a
     query-level failure.

## Scope

### In
- `runner/Dockerfile`: add `tpcgen-cli`.
- `runner/cache_data.sh` and `cache_data()`: surface generation failures.
- A unit test for the failure path in the runner.

### Out
- The bug in DataFusion's `bench.sh` CSV branch, which calls
  `tpcgen-cli csv …` without the `tpch` subcommand. `tpch_csv*` generation
  will keep failing until apache/datafusion fixes it. File it there.
- Clearing GCS `benchdata/` entries. #54 already stops failed generations from
  being uploaded. Only clear `benchdata/<bench>/` if a job log shows
  `Cache HIT` together with empty data.
- Pinning generator versions to a DataFusion commit. That would make the
  runner depend on the `bench.sh` version, which needs its own design.

## Acceptance criteria

- [ ] `docker run <runner image> tpcgen-cli --version` prints a 4.x version.
- [ ] With an empty `benchdata/tpch` cache entry, `run benchmark tpch` on a PR
      posts a normal comparison table, and the job log shows `Cache MISS: tpch`
      followed by a successful upload.
- [ ] `run benchmark tpcds` and `run benchmark sort_tpch` complete.
- [ ] When `bench.sh data <bench>` fails, the job ends with an error naming the
      benchmark and the data step, before any `benchmark_runner` invocation.
      No cache marker is written.

## Tests / verification

- Runner unit test: with a data step that fails, `cache_data` returns `Err`
  and the run step is never called.
- Image build in CI (`build-and-deploy.yml`) for amd64 and arm64. Check that
  `tpcgen-cli` has a binstall artifact for both, or falls back to a source
  build.
- Manual: re-trigger the #27740 comments after deploy:
  ````
  run benchmark tpch
  ```yaml
  baseline:
    ref: a89ca53c7b857d10413f754bffe7c1378f7dbba2
  changed:
    ref: d61f3ca42747c157c7e0be5fb8abafc5c65bfacf
  ```
  ````
  and the same comment with
  `env: DATAFUSION_EXECUTION_TARGET_PARTITIONS: "128"`.
