# Benchmark cheat sheet: local command → PR comment

How to turn a local DataFusion benchmark command into a comment that makes the
bot run it on an `apache/datafusion` PR. The bot compares the PR head
(`changed`) against the merge base with `main` (`baseline`) and posts the
results to the PR.

## Comment syntax

````
run benchmark <name> [<name> ...]
```yaml
env:                # shared by both sides
  KEY: value
baseline:
  ref: <sha or branch>   # default: merge base with main
  env:
    KEY: value      # overrides shared env on this side
changed:
  ref: <sha or branch>   # default: PR head
  env:
    KEY: value
resources:          # optional pod size
  cpu: "16"
  memory: "128Gi"
  arch: arm64       # or amd64
```
````

- Only `env`, `baseline`, `changed`, `resources` and `shards` are allowed. Unknown keys (for example `features:`) are rejected.
- `shards` above 1 fails for DataFusion. It only works for arrow-rs.
- Several names start one job each, and each posts its own result comment.
- Quote values that contain spaces, `:`, `|` or `*`.

## How a name is resolved

| Name is… | The runner runs… | Where |
|---|---|---|
| a Criterion `[[bench]]` target in the PR checkout | `cargo bench --features=parquet,<required-features> --bench <name> -- --save-baseline <side> [$BENCH_FILTER]` | each side's own checkout |
| anything else | `./bench.sh run <name>` with `DATAFUSION_DIR=<side>`, which runs that side's `benchmark_runner` | `bench.sh` from **main**, suite files and binary from each side's checkout |

## Mapping local flags

| Local command | In the comment |
|---|---|
| `cargo bench --bench X` | `run benchmark X` |
| `-p <crate>` | Not needed. Leave it out. If two crates share the bench name, both run. |
| `--features F` | Not possible. Add `required-features = ["F"]` to the `[[bench]]` entry instead. `parquet` is always on. |
| `-- <criterion filter>` | `env: BENCH_FILTER: "<filter>"` (a regex) |
| `RUSTFLAGS=…` | `env: RUSTFLAGS: "…"` |
| `DATAFUSION_*=…` config vars | the same name under `env:` |
| `--query N` (`benchmark_runner` suites) | `env: BENCH_QUERY: "N"`. Without it, all queries run. |
| `--iterations N` (`benchmark_runner` suites) | `env: ITERATIONS: "N"` (`bench.sh` defaults to 5, or 3 for h2o). Not possible for Criterion benches. |
| `--max-time S` (`benchmark_runner` suites) | `env: MAX_TIME: "S"` |
| `--partitions N` | `env: DATAFUSION_EXECUTION_TARGET_PARTITIONS: "N"` |
| `--mem-pool-type T` / `--memory-limit L` | `env: MEM_POOL_TYPE: T` / `MEMORY_LIMIT: L` |
| `--output`, `--path`, `--query_path` | Set by the runner. Leave them out. |

## Examples

### Criterion benches

```
cargo bench -p datafusion-physical-expr --bench binary_op -- short_circuit
```
```yaml
run benchmark binary_op
env:
  BENCH_FILTER: short_circuit
```

```
cargo bench -p datafusion-functions-window --bench nth_value -- last_value_expanding
```
```yaml
run benchmark nth_value
env:
  BENCH_FILTER: last_value_expanding|nth_value_neg10_expanding
```

```
cargo bench -p datafusion --bench sql_planner -- '^logical_nested_(select|qualified_wildcard)_'
```
```yaml
run benchmark sql_planner
env:
  BENCH_FILTER: '^logical_nested_(select|qualified_wildcard)_'
baseline:
  ref: <bench-only commit SHA>
```

```
cargo bench -p datafusion --bench sql_planner -- optimizer_wide_union_all
```
```yaml
run benchmark sql_planner
env:
  BENCH_FILTER: optimizer_wide_union_all
baseline:
  ref: <bench-only commit SHA>   # e.g. 37fd893edb8033937bcde4abdec3acfde5d08363 on #27527
```
`sql_planner` always generates the `clickbench_partitioned` dataset first, even when the selected benchmarks don't use it.

```
cargo bench -p datafusion --features parquet --bench parquet_bloom_filter_pruning
```
```yaml
run benchmark parquet_bloom_filter_pruning
baseline:
  ref: <bench-only commit SHA>
```

```
RUSTFLAGS="-C llvm-args=-align-all-functions=6 -C llvm-args=-align-all-nofallthru-blocks=6" \
  cargo bench --bench unicode_expressions -- '^(left|right)/|^[lr]pad .*unicode'
```
```yaml
run benchmark unicode_expressions
env:
  BENCH_FILTER: "^(left|right)/|^[lr]pad .*unicode"
  RUSTFLAGS: "-C llvm-args=-align-all-functions=6 -C llvm-args=-align-all-nofallthru-blocks=6"
```

### `bench.sh` suites (`benchmark_runner`)

```
cargo run --release --bin benchmark_runner -- h2o --subgroup window_sorted --query 8 --size small -f parquet
```
```yaml
run benchmark h2o_small_window_sorted_parquet
env:
  BENCH_QUERY: "8"
```

```
cargo run --release --bin benchmark_runner -- array_agg_distinct --query 1
```
```yaml
run benchmark array_agg_distinct
env:
  BENCH_QUERY: "1"
```

```
DATAFUSION_OPTIMIZER_SINGLE_DISTINCT_PREFER_NATIVE=true \
  cargo run --release --bin benchmark_runner -- grouped_count_distinct \
  --partitions 1 --mem-pool-type greedy --memory-limit 1G
```
```yaml
run benchmark grouped_count_distinct
env:
  DATAFUSION_OPTIMIZER_SINGLE_DISTINCT_PREFER_NATIVE: "true"
  DATAFUSION_EXECUTION_TARGET_PARTITIONS: "1"
  MEM_POOL_TYPE: greedy
  MEMORY_LIMIT: 1G
```

A suite that exists **only on the PR branch** (its `bench.sh` case isn't on main) must go through the `sql` target:

```
cargo run --release --bin benchmark_runner -- set_operations --criterion --partitions 4
```
```yaml
run benchmark sql
env:
  BENCH_NAME: set_operations
  DATAFUSION_EXECUTION_TARGET_PARTITIONS: "4"
baseline:
  ref: <bench-only commit SHA>
```

Comparing a config option that's off on the baseline and on in the PR:

```yaml
run benchmark sql
env:
  BENCH_NAME: staged_sort
baseline:
  ref: <bench-only commit SHA>
changed:
  env:
    DATAFUSION_EXECUTION_ENABLE_STAGED_SORT: "true"
```

```
DATAFUSION_EXECUTION_PARQUET_PUSHDOWN_FILTERS=true \
  cargo run --release --bin benchmark_runner -- tpcds --query 64
```
```yaml
run benchmark tpcds
env:
  BENCH_QUERY: "64"
  DATAFUSION_EXECUTION_PARQUET_PUSHDOWN_FILTERS: true
```
Leave out `BENCH_QUERY` to run all TPC-DS queries.

```
cargo run --release --bin benchmark_runner -- h2o --subgroup window --query 29 --size small --format parquet
```
```yaml
run benchmark h2o_small_window_parquet
env:
  BENCH_QUERY: "29"
```

```
sort_tpch (full ORDER BY) and topk_tpch (LIMIT 100)
```
```yaml
run benchmark sort_tpch topk_tpch
```

Off vs on in the same run:
```yaml
run benchmark tpcds
baseline:
  env:
    DATAFUSION_EXECUTION_PARQUET_PUSHDOWN_FILTERS: false
changed:
  env:
    DATAFUSION_EXECUTION_PARQUET_PUSHDOWN_FILTERS: true
```

Two commits, runtime and peak memory, at default and 128 target partitions
(one comment per partition setting, because `env:` applies to the whole comment):
```yaml
run benchmark tpch
baseline:
  ref: <old commit SHA>   # e.g. a89ca53c7b857d10413f754bffe7c1378f7dbba2 on #27740
changed:
  ref: <new commit SHA>   # e.g. d61f3ca42747c157c7e0be5fb8abafc5c65bfacf
```
```yaml
run benchmark tpch
env:
  DATAFUSION_EXECUTION_TARGET_PARTITIONS: "128"
baseline:
  ref: <old commit SHA>
changed:
  ref: <new commit SHA>
```
- Default target partitions is the pod's CPU count (about 12).
- Runtime: the per-query timing table.
- Peak memory: the "Peak memory" row in each side's resource table. Label it
  peak RSS of the benchmark process tree for the whole run, not per query.
- Don't set a memory limit just to get "Memory Pool Peaks". A limit changes
  what the query does, so the workload no longer matches.
- If a commit in between may cause a regression, post the same comment again
  with `baseline: ref:` set to that commit (e.g. `0e9a38f277bb2c3141ec93cb88cc84228e4142a0`).

### Interleaved runs

By default all baseline iterations run before the changed ones, so a slow period
on the node hits one side only. Interleave mode alternates single iterations
between the two sides:
```yaml
run benchmark tpch10 clickbench_partitioned
env:
  BENCH_MODE: interleave
  INTERLEAVE_ITERATIONS: "10"   # minimum pairs per query (default 10)
  INTERLEAVE_MAX_TIME: "60"     # seconds per query, both sides together (default unset)
```
- Covers `tpch`, `tpch10`, `tpch_mem`, `tpch_mem10`, `clickbench_1`,
  `clickbench_partitioned`, `clickbench_pushdown` and `clickbench_extended`.
- Needs `benchmarks/interleave.py` in the changed checkout, and a
  `benchmark_runner` that accepts `--lockstep-in` on both sides.
- Anything else runs sequentially. The **Mode:** line in the result gives the reason.

## Choosing the baseline

- **The benchmark is already on main:** use the default baseline (no `baseline:` block).
- **The PR adds the benchmark itself:** set `baseline: ref:` to the full SHA of the PR's bench-only commit. Otherwise the baseline has nothing to run: a Criterion target gives a branch-only table, and a `bench.sh` suite fails the whole job.
- **The baseline gives wrong results** (for example a correctness fix makes an `assert` fail): Criterion stops at the first failing query, and later queries show no baseline timing. Use a baseline commit that already includes the fix.
- **After a rebase,** every SHA changes. Update the ref.

## Gotchas

| Symptom | Cause | Fix |
|---|---|---|
| `git merge-base HEAD origin/main exited with code 1` | PR is more than ~200 commits behind main (shallow clone). `baseline: ref:` doesn't avoid it. | Rebase the PR, or cherry-pick it onto main in a `DRAFT Bench NNNNN` PR. |
| `bench.sh` usage text, then `BackoffLimitExceeded` | Suite only exists on the branch; `bench.sh` comes from main | Use `run benchmark sql` with `BENCH_NAME`. |
| `bench.sh` suite fails at the build step with no `benchmark_runner` binary | A side's checkout predates `benchmark_runner`. The runner no longer falls back to `dfbench`. | Use newer refs, or rebase the PR. |
| `BENCH_MODE: interleave` ran sequentially | Unsupported suite, or a side lacks `--lockstep-in` | Check the **Mode:** line. Use a supported suite and newer refs. |
| Branch in your fork isn't found | The runner only fetches `apache/datafusion` and `refs/pull/N/head` | Open a (draft) PR from the branch and comment there. |
| `run benchmark sql` with a suite needing external data fails | The Criterion path only generates data for `sql_planner` | Use the suite's `bench.sh` name instead. |
| `PARTITIONS: N` has no effect | `--partitions` has no env form any more | Use `DATAFUSION_EXECUTION_TARGET_PARTITIONS`. |
