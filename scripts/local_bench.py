#!/Users/kosiew/GitHub/scripts_venv/.venv/bin/python3
"""Run DataFusion benchmarks locally, comparing a baseline against a changed
checkout, and produce a report shaped like the one the GKE runner posts on PRs
(see controller/src/runner/bench_datafusion.rs).

\b
Pipeline (mirrors the runner):
    local datafusion repo
      ├── worktree  <workdir>/baseline   (merge-base | --baseline-ref | --baseline-branch)
      ├── worktree  <workdir>/changed    (HEAD | --changed-ref | --changed-branch | --changed-in-place)
      └── worktree  <workdir>/harness    (bench.sh + compare.py: --harness-ref | baseline ref | <upstream>/main)
                     benchmarks/queries ──symlink──► each side's own queries while it runs

\b
For each requested benchmark:
  * a Criterion `[[bench]]` target  → `cargo bench --bench <name> -- --save-baseline <side>`
  * tpch / tpch10 / tpch_mem / tpch_mem10 → prebuilt `dfbench tpch` directly
  * anything else                    → `bench.sh run <name> [query]`
Then `bench.sh compare` (min), `bench.sh compare_detail` (mean ±stddev) and
`critcmp` are run over whatever artifacts each side produced.
Criterion results get a "Benchmark Summary" table shaped like compare.py's
(mean, ±5% noise threshold), so every benchmark kind ends with a summary.

\b
The benchmark command can be given in any of these forms:
    local_bench.py tpch_mem clickbench_partitioned        # benchmark names
    local_bench.py run benchmarks tpch_mem                # trigger-comment form
    local_bench.py ./bench.sh run tpch_mem 5              # bench.sh form (query 5)
    local_bench.py cargo bench --bench sql_planner        # raw command (auto-detected)
    local_bench.py --raw -- my_script.sh {results_name}   # raw command (forced)
    local_bench.py --clean                                # delete worktree target dirs
    local_bench.py --clean-after tpch_mem                 # ... once the report is written

Raw commands run in each side's checkout with SIDE, RESULTS_NAME, DATAFUSION_DIR,
DATA_DIR, RESULTS_DIR and CARGO_TARGET_DIR set; `{results_name}`, `{side_dir}`,
`{results_dir}` and `{data_dir}` placeholders are substituted. A `cargo bench`
command without `--save-baseline` gets `--save-baseline <side>` appended.

Options must come before the benchmark command; everything after it is passed
through verbatim (including `--`). Runs with the scripts venv
(/Users/kosiew/GitHub/scripts_venv/.venv/bin/python3), which provides Typer and
Rich. bench.sh's compare step needs `uv`, Criterion comparison needs `critcmp`
(`cargo install critcmp`).
"""

from __future__ import annotations

import datetime as dt
import io
import json
import os
import platform
import re
import shlex
import shutil
import subprocess
import sys
import threading
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from types import SimpleNamespace
from typing import Annotated, Iterator, Optional

import typer
from rich.console import Console
from rich.markup import escape
from rich.progress import (
    BarColumn,
    Progress,
    SpinnerColumn,
    TaskID,
    TextColumn,
    TimeElapsedColumn,
)
from rich.table import Table
from rich.text import Text

BASE_LABEL = "baseline"
CHANGED_LABEL = "changed"
BENCHMARK_SIDE_NAMES = (BASE_LABEL, CHANGED_LABEL)
WORKLOAD_DIRS = ("benchmarks/queries", "benchmarks/sql_benchmarks")
TPCH_DIRECT = {
    # name: (scale factor, in memory)
    "tpch": ("1", False),
    "tpch10": ("10", False),
    "tpch_mem": ("1", True),
    "tpch_mem10": ("10", True),
}
# Datasets a Criterion bench target needs before it can run.
CRITERION_DATASETS = {"sql_planner": ["clickbench_partitioned"]}
# Build settings the GKE runner forces (controller/src/runner/build_env.rs).
THIN_LTO_ENV = {"CARGO_PROFILE_RELEASE_LTO": "thin", "CARGO_PROFILE_BENCH_LTO": "thin"}
# compare.py's default --noise-threshold: changes within ±5% are "no change".
NOISE_THRESHOLD = 0.05

# Runs a command and records its resource usage. ru_maxrss of RUSAGE_CHILDREN
# covers every descendant reaped below this fresh process, so it is per-run.
RUSAGE_WRAPPER = r"""
import json, resource, subprocess, sys, time
out, cmd = sys.argv[1], sys.argv[2:]
t0 = time.time()
rc = subprocess.call(cmd)
ru = resource.getrusage(resource.RUSAGE_CHILDREN)
scale = 1 if sys.platform == "darwin" else 1024
json.dump({"rc": rc, "wall": time.time() - t0, "user": ru.ru_utime,
           "sys": ru.ru_stime, "maxrss": ru.ru_maxrss * scale}, open(out, "w"))
sys.exit(rc)
"""


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------


class UI:
    """Progress display on stderr: an overall bar plus one spinner line per
    running command (two at once during parallel builds). Benchmark output and
    log messages are printed above the live display."""

    def __init__(self) -> None:
        self.console = Console(stderr=True, highlight=False)
        self.progress: Progress | None = None
        self.overall: TaskID | None = None
        self.lock = threading.Lock()

    def start(self, total: int) -> None:
        self.progress = Progress(
            SpinnerColumn(),
            TextColumn("{task.description}"),
            BarColumn(bar_width=24),
            TextColumn("{task.fields[count]}"),
            TimeElapsedColumn(),
            TextColumn("[dim]{task.fields[detail]}"),
            console=self.console,
        )
        self.progress.start()
        self.overall = self.progress.add_task(
            "[bold]Overall", total=total, count=f"0/{total}", detail=""
        )

    def set_total(self, total: int) -> None:
        if self.progress and self.overall is not None:
            done = int(self.progress.tasks[self.overall].completed)
            self.progress.update(self.overall, total=total, count=f"{done}/{total}")

    def advance(self) -> None:
        if not self.progress or self.overall is None:
            return
        with self.lock:
            self.progress.advance(self.overall)
            t = self.progress.tasks[self.overall]
            total = int(t.total or 0)
            done = min(int(t.completed), total)
            self.progress.update(self.overall, count=f"{done}/{total}")

    def stop(self) -> None:
        if self.progress:
            self.progress.stop()
            self.progress = None

    def print(self, renderable: object) -> None:
        self.console.print(renderable)

    @contextmanager
    def step(self, label: str) -> Iterator[TaskID | None]:
        """A spinner line for one step; advances the overall bar when done."""
        if not self.progress:
            yield None
            return
        tid = self.progress.add_task(label, total=None, count="", detail="")
        try:
            yield tid
        finally:
            self.progress.remove_task(tid)
            self.advance()

    def detail(self, tid: TaskID | None, text: str) -> None:
        if self.progress and tid is not None:
            text = text.strip()
            if len(text) > 70:
                text = text[:67] + "..."
            self.progress.update(tid, detail=escape(text))


ui = UI()


def log(msg: str) -> None:
    ui.print(Text.assemble(("==> ", "bold blue"), msg))


def warn(msg: str) -> None:
    ui.print(Text.assemble(("warning: ", "bold yellow"), msg))


class CommandError(RuntimeError):
    pass


DRY_RUN = False


def show(cmd: list[str], cwd: Path, env_overrides: dict[str, str] | None = None) -> str:
    env_s = " ".join(f"{k}={shlex.quote(v)}" for k, v in (env_overrides or {}).items())
    return f"(cd {shlex.quote(str(cwd))} && {env_s + ' ' if env_s else ''}{shlex.join(cmd)})"


def run(
    cmd: list[str],
    cwd: Path,
    env: dict[str, str] | None = None,
    check: bool = True,
    capture: bool = True,
) -> str:
    """Run a short command, returning stdout."""
    proc = subprocess.run(
        cmd,
        cwd=cwd,
        env={**os.environ, **(env or {})},
        text=True,
        stdout=subprocess.PIPE if capture else None,
        stderr=subprocess.PIPE if capture else None,
    )
    if check and proc.returncode != 0:
        raise CommandError(
            f"{show(cmd, cwd)} failed ({proc.returncode})\n{proc.stderr or ''}".rstrip()
        )
    return proc.stdout or ""


def git(repo: Path, *args: str, check: bool = True) -> str:
    return run(["git", *args], repo, check=check).strip()


@dataclass
class RunStats:
    wall: float = 0.0
    user: float = 0.0
    sys: float = 0.0
    maxrss: int = 0
    rc: int = 0


def run_logged(
    cmd: list[str],
    cwd: Path,
    env_overrides: dict[str, str],
    log_path: Path,
    quiet: bool,
    label: str | None = None,
) -> RunStats:
    """Run a long command, teeing output to `log_path`, and measure it."""
    log(show(cmd, cwd, env_overrides))
    if DRY_RUN:
        return RunStats()
    with ui.step(label or log_path.stem) as tid:
        return _run_logged(cmd, cwd, env_overrides, log_path, quiet, tid)


def _run_logged(
    cmd: list[str],
    cwd: Path,
    env_overrides: dict[str, str],
    log_path: Path,
    quiet: bool,
    tid: TaskID | None,
) -> RunStats:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    stats_path = log_path.with_suffix(".rusage.json")
    full = [sys.executable, "-c", RUSAGE_WRAPPER, str(stats_path), *cmd]
    with open(log_path, "w") as lf:
        lf.write(show(cmd, cwd, env_overrides) + "\n")
        proc = subprocess.Popen(
            full,
            cwd=cwd,
            env={**os.environ, **env_overrides},
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
        )
        assert proc.stdout is not None
        for line in proc.stdout:
            lf.write(line)
            if line.strip():
                ui.detail(tid, Text.from_ansi(line).plain)
            if not quiet:
                ui.print(Text.from_ansi(line.rstrip("\n")))
        proc.wait()
    try:
        data = json.loads(stats_path.read_text())
        stats = RunStats(**data)
    except (OSError, ValueError, TypeError):
        stats = RunStats(rc=proc.returncode)
    if proc.returncode != 0:
        raise CommandError(f"exit code {proc.returncode}; log: {log_path}")
    return stats


def sanitize(name: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.-]", "_", name)


def human_bytes(n: float | None) -> str:
    if n is None:
        return "-"
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if abs(n) < 1024 or unit == "TiB":
            return f"{n:.1f} {unit}" if unit != "B" else f"{int(n)} B"
        n /= 1024
    return str(n)


def human_secs(s: float) -> str:
    m, sec = divmod(int(round(s)), 60)
    return f"{m}m {sec:02d}s" if m else f"{s:.1f}s"


# ---------------------------------------------------------------------------
# Command parsing
# ---------------------------------------------------------------------------


@dataclass
class Plan:
    benches: list[str] = field(default_factory=list)
    query: str | None = None
    raw: str | None = None  # raw shell command (raw mode)


RAW_PROGRAMS = {"cargo", "env", "dfbench", "bash", "sh", "python", "python3", "uv"}


def parse_command(tokens: list[str], force_raw: bool, query: str | None) -> Plan:
    if tokens and tokens[0] == "--":
        tokens = tokens[1:]
    if not tokens:
        raise SystemExit("error: no benchmark command given")
    if force_raw:
        return Plan(raw=shlex.join(tokens) if len(tokens) > 1 else tokens[0])
    # Click hands unknown options to the command; no command form starts with
    # `-`, so this is a typo'd option, which would otherwise be silently ignored.
    if tokens[0].startswith("-"):
        raise SystemExit(
            f"error: unknown option {tokens[0]!r} (see --help; use --raw for a "
            "command starting with '-')"
        )

    # A single quoted argument such as "run benchmarks tpch_mem" or a raw command.
    if len(tokens) == 1 and " " in tokens[0]:
        tokens = shlex.split(tokens[0])

    # Trigger-comment form: `/run benchmarks a b` or `run benchmark a`.
    if (
        len(tokens) >= 2
        and tokens[0].lstrip("/") == "run"
        and tokens[1]
        in (
            "benchmark",
            "benchmarks",
        )
    ):
        return Plan(benches=tokens[2:], query=query)

    # bench.sh form: `./bench.sh run <name> [query]`.
    if Path(tokens[0]).name == "bench.sh":
        if len(tokens) < 3 or tokens[1] != "run":
            raise SystemExit(
                "error: only `bench.sh run <benchmark> [query]` is supported"
            )
        return Plan(benches=[tokens[2]], query=tokens[3] if len(tokens) > 3 else query)

    first = tokens[0]
    if first in RAW_PROGRAMS or "/" in first or "=" in first:
        return Plan(raw=shlex.join(tokens))
    return Plan(benches=tokens, query=query)


# ---------------------------------------------------------------------------
# Checkouts
# ---------------------------------------------------------------------------


def detect_upstream_remote(repo: Path) -> str:
    remotes = git(repo, "remote").split()
    for r in remotes:
        url = git(repo, "remote", "get-url", r, check=False)
        if re.search(r"apache/(arrow-)?datafusion(\.git)?$", url):
            return r
    return "origin" if "origin" in remotes else remotes[0]


def resolve(repo: Path, ref: str) -> str:
    try:
        return git(repo, "rev-parse", "--verify", f"{ref}^{{commit}}")
    except CommandError:
        raise SystemExit(f"error: cannot resolve git ref {ref!r} in {repo}")


def resolve_branch(
    repo: Path, remote: str, branch: str, fetch: bool
) -> tuple[str, str]:
    """Resolve a branch name, preferring <remote>/<branch> (fetched) over a local one."""
    if fetch:
        log(f"Fetching {remote} {branch}")
        if not DRY_RUN:
            run(["git", "fetch", remote, branch], repo, check=False)
    for candidate in (f"{remote}/{branch}", branch):
        sha = git(
            repo, "rev-parse", "--verify", "-q", f"{candidate}^{{commit}}", check=False
        )
        if sha:
            return candidate, sha
    raise SystemExit(f"error: branch {branch!r} not found locally or on {remote}")


def disable_submodule_recursion() -> None:
    """Make every git command this script starts (and those bench.sh starts)
    ignore a global `submodule.recurse = true`.

    With it, `worktree add`/`checkout` recurse into datafusion's submodules,
    which inside a linked worktree leaves submodule `.git` files pointing at
    `.git/worktrees/<name>/modules/...` dirs that were never populated, and every
    later checkout fails with "could not reset submodule index". The benchmarks
    do not need the submodules (the GKE runner never initializes them).
    """
    n = int(os.environ.get("GIT_CONFIG_COUNT", "0") or 0)
    os.environ[f"GIT_CONFIG_KEY_{n}"] = "submodule.recurse"
    os.environ[f"GIT_CONFIG_VALUE_{n}"] = "false"
    os.environ["GIT_CONFIG_COUNT"] = str(n + 1)


def repair_submodule_links(path: Path) -> None:
    """Remove submodule `.git` files whose gitdir no longer exists (left behind
    by an earlier recursive checkout), so git treats them as uninitialized."""
    if not (path / ".gitmodules").exists():
        return
    out = git(
        path, "config", "-f", ".gitmodules", "--get-regexp", r"\.path$", check=False
    )
    for line in out.splitlines():
        sub = path / line.split(maxsplit=1)[-1]
        dotgit = sub / ".git"
        if not dotgit.is_file():
            continue
        # The gitdir can exist yet be a stub (just a `config`), so ask git.
        probe = subprocess.run(
            ["git", "rev-parse", "--git-dir"], cwd=sub, capture_output=True
        )
        if probe.returncode != 0:
            log(f"Removing stale submodule link {dotgit}")
            if not DRY_RUN:
                dotgit.unlink()


def prepare_worktree(repo: Path, path: Path, sha: str) -> None:
    """Create (or reuse) a detached worktree at `path` checked out at `sha`."""
    if (path / ".git").exists():
        repair_submodule_links(path)
        # Undo the harness's queries symlink before checking out over it.
        q = path / "benchmarks" / "queries"
        if q.is_symlink():
            q.unlink()
        shutil.rmtree(path / "benchmarks" / "queries.main", ignore_errors=True)
        log(f"Updating worktree {path} -> {sha[:10]}")
        if not DRY_RUN:
            git(
                path,
                "-c",
                "advice.detachedHead=false",
                "checkout",
                "--force",
                "--detach",
                sha,
            )
    else:
        log(f"Creating worktree {path} at {sha[:10]}")
        if not DRY_RUN:
            path.parent.mkdir(parents=True, exist_ok=True)
            git(repo, "worktree", "prune")
            git(repo, "worktree", "add", "--force", "--detach", str(path), sha)


@dataclass
class Side:
    name: str  # BASE_LABEL / CHANGED_LABEL
    label: str  # human description, e.g. "abc1234 (merge-base)"
    dir: Path
    sha: str
    target_dir: Path
    env: dict[str, str] = field(default_factory=dict)
    stats: list[tuple[str, RunStats]] = field(default_factory=list)
    failures: list[tuple[str, str]] = field(default_factory=list)
    criterion_ran: bool = False


# ---------------------------------------------------------------------------
# Benchmark execution
# ---------------------------------------------------------------------------


def criterion_targets(benchmarks_dir: Path) -> dict[str, list[str]]:
    try:
        out = run(
            ["cargo", "metadata", "--no-deps", "--format-version", "1"], benchmarks_dir
        )
        meta = json.loads(out)
    except (CommandError, OSError, ValueError) as e:
        warn(f"cargo metadata failed; treating all names as bench.sh suites: {e}")
        return {}
    targets: dict[str, list[str]] = {}
    for pkg in meta.get("packages", []):
        for t in pkg.get("targets", []):
            if "bench" not in t.get("kind", []):
                continue
            feats = targets.setdefault(t["name"], [])
            for f in t.get("required-features", []) or []:
                if f not in feats:
                    feats.append(f)
    return targets


def clear_criterion_baseline(target_dir: Path, label: str) -> None:
    """Remove stale `<target>/criterion/**/<label>` dirs from earlier runs."""
    root = target_dir / "criterion"
    if not root.is_dir() or DRY_RUN:
        return
    for p in sorted(root.rglob(label), key=lambda p: -len(p.parts)):
        if p.is_dir() and p.name == label:
            shutil.rmtree(p, ignore_errors=True)


def has_criterion_baseline(target_dir: Path, label: str) -> bool:
    root = target_dir / "criterion"
    return root.is_dir() and any(p.is_dir() for p in root.rglob(label))


def point_queries(harness_bench: Path, target: Path) -> None:
    link = harness_bench / "queries"
    if DRY_RUN:
        return
    if link.is_symlink():
        link.unlink()
    elif link.exists():
        raise CommandError(f"{link} is not a symlink")
    link.symlink_to(target)


def prepare_harness_queries(harness_bench: Path) -> Path:
    q, main = harness_bench / "queries", harness_bench / "queries.main"
    if not DRY_RUN and q.is_dir() and not q.is_symlink():
        shutil.rmtree(main, ignore_errors=True)
        q.rename(main)
    point_queries(harness_bench, main)
    return main


def side_queries(side: Side, harness_main_queries: Path) -> Path:
    q = side.dir / "benchmarks" / "queries"
    return q if q.is_dir() else harness_main_queries


def results_dir(harness_bench: Path, side: Side) -> Path:
    return harness_bench / "results" / side.name


# ---------------------------------------------------------------------------
# Reporting
# ---------------------------------------------------------------------------


def results_json_files(d: Path) -> dict[str, Path]:
    return {p.name: p for p in sorted(d.glob("*.json"))} if d.is_dir() else {}


def query_ids(path: Path) -> list[str]:
    try:
        data = json.loads(path.read_text())
        return [str(q.get("query")) for q in data.get("queries", [])]
    except (OSError, ValueError, AttributeError):
        return []


def pool_peaks(path: Path) -> dict[str, int]:
    try:
        data = json.loads(path.read_text())
    except (OSError, ValueError):
        return {}
    peaks = {}
    for q in data.get("queries", []) if isinstance(data, dict) else []:
        if isinstance(q, dict) and isinstance(q.get("pool_peak_bytes"), (int, float)):
            peaks[str(q.get("query"))] = int(q["pool_peak_bytes"])
    return peaks


def coverage_section(base_dir: Path, changed_dir: Path) -> list[str]:
    lines = []
    base, changed = results_json_files(base_dir), results_json_files(changed_dir)
    for name in sorted(set(base) | set(changed)):
        if name not in base:
            lines.append(f"- `{name}`: changed side only (no baseline results)")
            continue
        if name not in changed:
            lines.append(f"- `{name}`: baseline side only")
            continue
        b, c = query_ids(base[name]), query_ids(changed[name])
        only_b = [q for q in b if q not in c]
        only_c = [q for q in c if q not in b]
        if only_b:
            lines.append(f"- `{name}`: queries only on baseline: {', '.join(only_b)}")
        if only_c:
            lines.append(f"- `{name}`: queries only on changed: {', '.join(only_c)}")
        if b != c and not only_b and not only_c:
            lines.append(
                f"- `{name}`: query order differs; positional pairing is misaligned"
            )
        elif (only_b or only_c) and b[: min(len(b), len(c))] != c[
            : min(len(b), len(c))
        ]:
            lines.append(
                f"- `{name}`: compare.py pairs queries by position — rows past the first "
                "difference are mispaired"
            )
    return lines


def workload_diff(repo: Path, base: Side, changed: Side, in_place: bool) -> list[str]:
    args = ["diff", "--name-status", base.sha]
    if not in_place:
        args.append(changed.sha)
    out = git(
        repo if in_place else changed.dir, *args, "--", *WORKLOAD_DIRS, check=False
    )
    rows = []
    for line in filter(None, out.splitlines()):
        status, *paths = line.split("\t")
        rows.append(f"- `{status}` {' → '.join(paths)}")
    return rows


def pool_section(harness_bench: Path, base: Side, changed: Side) -> str:
    bfiles = results_json_files(results_dir(harness_bench, base))
    cfiles = results_json_files(results_dir(harness_bench, changed))
    rows = []
    for name in sorted(set(bfiles) | set(cfiles)):
        bp = pool_peaks(bfiles[name]) if name in bfiles else {}
        cp = pool_peaks(cfiles[name]) if name in cfiles else {}
        for q in sorted(set(bp) | set(cp), key=lambda s: (len(s), s)):
            b, c = bp.get(q), cp.get(q)
            change = ""
            if b and c is not None:
                change = f"{(c - b) / b * 100:+.1f}%"
            rows.append(
                f"| {name} | {q} | {human_bytes(b)} | {human_bytes(c)} | {change} |"
            )
    if not rows:
        return ""
    return (
        "| File | Query | Baseline | Changed | Change |\n|---|---|---|---|---|\n"
        + "\n".join(rows)
        + "\n"
    )


def resource_section(sides: list[Side]) -> str:
    rows = []
    for s in sides:
        for bench, st in s.stats:
            rows.append(
                f"| {bench} | {s.name} | {human_secs(st.wall)} | {st.user:.1f}s | "
                f"{st.sys:.1f}s | {human_bytes(st.maxrss)} |"
            )
    if not rows:
        return "_No resource data recorded._\n"
    return (
        "Peak RSS is the largest single descendant process, which includes any "
        "compilation the benchmark command performed.\n\n"
        "| Benchmark | Side | Wall | User CPU | Sys CPU | Peak RSS |\n"
        "|---|---|---|---|---|---|\n" + "\n".join(rows) + "\n"
    )


def machine_info() -> tuple[str, str]:
    uname = " ".join(platform.uname()[:3] + (platform.machine(),))
    if sys.platform == "darwin":
        cpu = run(
            ["sysctl", "-n", "machdep.cpu.brand_string"], Path("/"), check=False
        ).strip()
        ncpu = run(["sysctl", "-n", "hw.ncpu"], Path("/"), check=False).strip()
        mem = run(["sysctl", "-n", "hw.memsize"], Path("/"), check=False).strip()
        mem_s = human_bytes(int(mem)) if mem.isdigit() else "?"
        details = run(
            ["sysctl", "machdep.cpu", "hw.perflevel0", "hw.perflevel1"],
            Path("/"),
            check=False,
        )
        return f"{cpu} ({ncpu} CPU / {mem_s}) | `{uname}`", details.strip()
    details = run(["lscpu"], Path("/"), check=False) if shutil.which("lscpu") else ""
    return f"{os.cpu_count()} CPU | `{uname}`", details.strip()


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def parse_env(pairs: list[str], flag: str) -> dict[str, str]:
    env = {}
    for p in pairs:
        if "=" not in p:
            raise SystemExit(f"error: {flag} expects KEY=VALUE, got {p!r}")
        k, v = p.split("=", 1)
        env[k] = v
    return env


def default_repo() -> Path:
    if os.environ.get("DATAFUSION_REPO"):
        return Path(os.environ["DATAFUSION_REPO"])
    cwd = Path.cwd()
    top = run(["git", "rev-parse", "--show-toplevel"], cwd, check=False).strip()
    if top and (Path(top) / "benchmarks" / "bench.sh").exists():
        return Path(top)
    return Path.home() / "GitHub" / "datafusion"


WORKTREES = ("baseline", "changed", "harness")


def dir_size(path: Path) -> int:
    out = run(["du", "-sk", str(path)], Path("/"), check=False).split()
    return int(out[0]) * 1024 if out and out[0].isdigit() else 0


def clean_targets(workdir: Path) -> None:
    """Delete the cargo target dirs of the script's own worktrees.

    Only `<workdir>/{baseline,changed,harness}/target` are touched — never the
    repo's own target dir used by --changed-in-place. Worktrees, data, logs and
    reports are kept, so the next run only has to rebuild.
    """
    total = 0
    for name in WORKTREES:
        target = workdir / name / "target"
        if not target.is_dir() or target.is_symlink():
            continue
        size = dir_size(target)
        total += size
        if DRY_RUN:
            log(f"Would remove {target} ({human_bytes(size)})")
            continue
        with ui.step(f"Removing {name}/target ({human_bytes(size)})"):
            shutil.rmtree(target)
        log(f"Removed {target} ({human_bytes(size)})")
    if total == 0:
        log(f"No target dirs under {workdir}")
    else:
        log(f"{'Would free' if DRY_RUN else 'Freed'} {human_bytes(total)}")


# Rust's release profile strips debuginfo by default (since 1.77). On macOS 27
# the stripped Python extension modules that `bench.sh data` builds from source
# (falsa, the h2o generator) fail to load: "mis-aligned LINKEDIT string pool".
DATA_GEN_ENV = (
    {"CARGO_PROFILE_RELEASE_STRIP": "false"} if sys.platform == "darwin" else {}
)


def ensure_falsa(harness_bench: Path, env: dict[str, str]) -> None:
    """Make sure `uv run falsa` (h2o data generator) imports in the harness
    project. uv caches built wheels without regard to the build env, so a
    broken build from before DATA_GEN_ENV keeps being reinstalled until its
    cache entry is cleared."""
    if DRY_RUN:
        return

    def imports() -> bool:
        probe = subprocess.run(
            ["uv", "run", "python", "-c", "import falsa.native"],
            cwd=harness_bench,
            env={**os.environ, **env},
            capture_output=True,
            text=True,
        )
        return probe.returncode == 0

    with ui.step("Checking h2o data generator (falsa)"):
        if imports():
            return
        log("falsa does not import; clearing uv's cached build and rebuilding")
        run(["uv", "cache", "clean", "falsa"], harness_bench, check=False)
        shutil.rmtree(harness_bench.parent / ".venv", ignore_errors=True)
        shutil.rmtree(harness_bench / ".venv", ignore_errors=True)
        if not imports():
            raise CommandError("falsa (h2o data generator) still fails to import")


def count_steps(plan: Plan, targets: dict[str, list[str]], skip_data: bool) -> int:
    """Commands `main` will run (one progress step each), plus compare/report."""
    if plan.raw:
        return len(BENCHMARK_SIDE_NAMES) + 1
    steps = (
        len(BENCHMARK_SIDE_NAMES)
        if any(b not in targets for b in plan.benches)
        else 0
    )  # dfbench builds
    for bench in plan.benches:
        if bench in targets:
            steps += 0 if skip_data else len(CRITERION_DATASETS.get(bench, []))
        else:
            steps += 0 if skip_data else 1 + bench.startswith("h2o")
        steps += len(BENCHMARK_SIDE_NAMES)
    return steps + 1


@dataclass
class BenchmarkContext:
    args: SimpleNamespace
    plan: Plan
    repo: Path
    workdir: Path
    data_dir: Path
    base: Side
    changed: Side
    harness_bench: Path
    main_queries: Path
    shared_env: dict[str, str]
    forced: dict[str, str]
    run_id: str
    logs: Path
    harness_ref: str
    harness_sha: str

    @property
    def order(self) -> list[Side]:
        return (
            [self.changed, self.base]
            if self.args.changed_first
            else [self.base, self.changed]
        )

    def side_env(
        self, side: Side, extra: dict[str, str] | None = None
    ) -> dict[str, str]:
        # Order matters: user env first, then runner-controlled values.
        return {
            **side.env,
            "CARGO_TARGET_DIR": str(side.target_dir),
            **(extra or {}),
            **self.forced,
        }


def run_side(
    context: BenchmarkContext,
    side: Side,
    name: str,
    cmd: list[str],
    cwd: Path,
    env: dict[str, str],
    label: str,
) -> bool:
    """Run one side's command, recording stats or the failure under `name`."""
    try:
        stats = run_logged(
            cmd,
            cwd,
            env,
            context.logs / f"{name}-{side.name}.log",
            context.args.quiet,
            label=label,
        )
    except CommandError as error:
        side.failures.append((name, str(error)))
        warn(f"{name} ({side.name}) failed: {error}")
        return False
    side.stats.append((name, stats))
    return True


def run_raw(context: BenchmarkContext) -> None:
    """Run a user-supplied shell command on each side, substituting placeholders."""
    for side in context.order:
        rdir = results_dir(context.harness_bench, side)
        subs = {
            "results_name": side.name,
            "side_dir": str(side.dir),
            "results_dir": str(rdir),
            "data_dir": str(context.data_dir),
        }
        cmd = context.plan.raw
        for key, value in subs.items():
            cmd = cmd.replace("{" + key + "}", value)
        if "cargo bench" in cmd and "--save-baseline" not in cmd:
            cmd += (
                f" --save-baseline {side.name}"
                if " -- " in cmd
                else f" -- --save-baseline {side.name}"
            )
        env = context.side_env(
            side,
            {
                "SIDE": side.name,
                "RESULTS_NAME": side.name,
                "DATAFUSION_DIR": str(side.dir),
                "DATA_DIR": str(context.data_dir),
                "RESULTS_DIR": str(rdir),
            },
        )
        run_side(
            context,
            side,
            "raw",
            ["bash", "-c", cmd],
            side.dir,
            env,
            label=f"Running command on [bold]{side.name}[/]",
        )


def build_dfbench(context: BenchmarkContext) -> None:
    """Build dfbench on both sides; abort if the changed side fails to build."""
    args = context.args
    build = ["cargo", "build", "--release", "--bin", "dfbench"]
    log(
        "Building dfbench for both sides"
        + ("" if args.sequential_build else " in parallel")
    )
    errors: dict[str, str] = {}

    def do_build(side: Side) -> None:
        try:
            run_logged(
                build,
                side.dir / "benchmarks",
                context.side_env(side),
                context.logs / f"build-{side.name}.log",
                quiet=not args.sequential_build or args.quiet,
                label=f"Building dfbench ([bold]{side.name}[/])",
            )
        except CommandError as error:
            errors[side.name] = str(error)

    sides = (context.base, context.changed)
    if args.sequential_build or DRY_RUN:
        for side in sides:
            do_build(side)
    else:
        threads = [threading.Thread(target=do_build, args=(side,)) for side in sides]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
    if CHANGED_LABEL in errors:
        raise SystemExit(f"error: changed-side build failed: {errors[CHANGED_LABEL]}")
    if BASE_LABEL in errors:
        warn(f"baseline build failed: {errors[BASE_LABEL]}")


def prepare_criterion_data(context: BenchmarkContext, bench: str) -> None:
    """Generate a Criterion target's datasets and link them into each checkout."""
    datasets = CRITERION_DATASETS.get(bench, [])
    for dataset in datasets:
        point_queries(context.harness_bench, context.main_queries)
        run_logged(
            ["./bench.sh", "data", dataset],
            context.harness_bench,
            {
                "DATA_DIR": str(context.data_dir),
                "DATAFUSION_DIR": str(context.changed.dir),
            },
            context.logs / f"data-{dataset}.log",
            context.args.quiet,
            label=f"Generating data {dataset}",
        )
    # Criterion targets read <checkout>/benchmarks/data.
    if not datasets or DRY_RUN:
        return
    for side in (context.base, context.changed):
        link = side.dir / "benchmarks" / "data"
        if not link.exists():
            link.symlink_to(context.data_dir)


def run_criterion_bench(
    context: BenchmarkContext, bench: str, target_features: list[str]
) -> None:
    features = ["parquet"] + [f for f in target_features if f != "parquet"]
    if not context.args.skip_data:
        prepare_criterion_data(context, bench)
    for side in context.order:
        cmd = [
            "cargo",
            "bench",
            f"--features={','.join(features)}",
            "--bench",
            bench,
            "--",
            "--save-baseline",
            side.name,
        ]
        if context.args.bench_filter:
            cmd.append(context.args.bench_filter)
        if run_side(
            context,
            side,
            bench,
            cmd,
            side.dir,
            context.side_env(side),
            label=f"{bench} on [bold]{side.name}[/] (criterion)",
        ):
            side.criterion_ran = True


def generate_shell_data(context: BenchmarkContext, bench: str) -> bool:
    """Generate data for a bench.sh benchmark. On failure, record it on both
    sides, since running without the data only fails later, and return False."""
    point_queries(context.harness_bench, context.main_queries)
    data_bench = bench
    if bench in TPCH_DIRECT:
        data_bench = "tpch10" if TPCH_DIRECT[bench][0] == "10" else "tpch"
    data_env = {
        "DATA_DIR": str(context.data_dir),
        "DATAFUSION_DIR": str(context.changed.dir),
        "CARGO_TARGET_DIR": str(context.changed.target_dir),
        **context.forced,
        **DATA_GEN_ENV,
    }
    try:
        if bench.startswith("h2o"):
            ensure_falsa(context.harness_bench, data_env)
        run_logged(
            ["./bench.sh", "data", data_bench],
            context.harness_bench,
            data_env,
            context.logs / f"data-{bench}.log",
            context.args.quiet,
            label=f"Generating data for {bench}",
        )
    except CommandError as error:
        warn(f"data generation for {bench} failed, skipping it: {error}")
        for side in (context.base, context.changed):
            side.failures.append((bench, f"data generation failed: {error}"))
        for _ in BENCHMARK_SIDE_NAMES:
            ui.advance()
        return False
    return True


def tpch_direct_command(context: BenchmarkContext, side: Side, bench: str) -> list[str]:
    """Run the prebuilt dfbench tpch directly, writing into the side's results."""
    scale_factor, in_memory = TPCH_DIRECT[bench]
    out = results_dir(context.harness_bench, side) / (
        f"tpch_mem_sf{scale_factor}.json"
        if in_memory
        else f"tpch_sf{scale_factor}.json"
    )
    cmd = [
        str(side.target_dir / "release" / "dfbench"),
        "tpch",
        "--iterations",
        "5",
        "--scale-factor",
        scale_factor,
        "--format",
        "parquet",
        "--prefer_hash_join",
        "true",
        "--path",
        str(context.data_dir / f"tpch_sf{scale_factor}"),
        "-o",
        str(out),
    ]
    if in_memory:
        cmd.append("-m")
    if context.plan.query:
        cmd += ["--query", context.plan.query]
    return cmd


def run_shell_bench(context: BenchmarkContext, bench: str) -> None:
    if not context.args.skip_data and not generate_shell_data(context, bench):
        return
    query = context.plan.query
    for side in context.order:
        point_queries(context.harness_bench, side_queries(side, context.main_queries))
        if bench in TPCH_DIRECT:
            cmd = tpch_direct_command(context, side, bench)
            env = context.side_env(side)
        else:
            cmd = ["./bench.sh", "run", bench] + ([query] if query else [])
            env = context.side_env(
                side,
                {
                    "DATAFUSION_DIR": str(side.dir),
                    "RESULTS_NAME": side.name,
                    "DATA_DIR": str(context.data_dir),
                    "SQL_CARGO_COMMAND": (
                        f"cargo bench --bench sql -- --save-baseline {side.name}"
                    ),
                },
            )
        run_side(
            context,
            side,
            bench,
            cmd,
            context.harness_bench,
            env,
            label=f"{bench} on [bold]{side.name}[/]",
        )


def run_benchmarks(context: BenchmarkContext) -> list[str]:
    """Run every requested benchmark on both sides; return the benchmark names."""
    plan = context.plan
    if plan.raw:
        run_raw(context)
        return ["raw"]

    targets = criterion_targets_cache(context.changed)
    ui.set_total(count_steps(plan, targets, context.args.skip_data) + 1)
    if any(bench not in targets for bench in plan.benches):
        build_dfbench(context)
    for bench in plan.benches:
        if bench in targets:
            run_criterion_bench(context, bench, targets[bench])
        else:
            run_shell_bench(context, bench)
    point_queries(context.harness_bench, context.main_queries)
    return plan.benches


def compare_shell_results(context: BenchmarkContext) -> list[str]:
    """bench.sh compare/compare_detail output, when both sides wrote results."""
    base, changed, harness_bench = context.base, context.changed, context.harness_bench
    if not (
        results_json_files(results_dir(harness_bench, base))
        and results_json_files(results_dir(harness_bench, changed))
    ):
        return []
    if not shutil.which("uv"):
        return ["`uv` not found: bench.sh compare skipped\n"]
    summary = run(
        ["./bench.sh", "compare", base.name, changed.name],
        harness_bench,
        check=False,
    )
    detail = run(
        ["./bench.sh", "compare_detail", base.name, changed.name],
        harness_bench,
        check=False,
    )
    return [
        summary,
        "\nDistribution per query (min / mean ±stddev / max):\n\n" + detail,
    ]


def human_nanos(ns: float) -> str:
    """Criterion times span ns to s, so scale the unit instead of fixing ms."""
    for unit, scale in (("s", 1e9), ("ms", 1e6), ("µs", 1e3)):
        if ns >= scale:
            return f"{ns / scale:.2f}{unit}"
    return f"{ns:.2f}ns"


def criterion_means(export: dict) -> dict[str, float]:
    """Mean time (ns) per benchmark ID in a `critcmp --export` document.
    critcmp's table shows the same mean (±std_dev), so the summary agrees with it."""
    return {
        bench_id: bench["criterion_estimates_v1"]["mean"]["point_estimate"]
        for bench_id, bench in export["benchmarks"].items()
    }


def criterion_summary(
    base: dict[str, float] | None,
    changed: dict[str, float],
    base_label: str,
    changed_label: str,
    threshold: float = NOISE_THRESHOLD,
) -> str:
    """A "Benchmark Summary" table in compare.py's shape for Criterion results.

    Benchmarks present on only one side are counted as failures, as compare.py
    counts a query that failed on either side, and are left out of the totals.
    With no baseline (a new bench) only the changed side's totals are shown."""
    table = Table(show_header=True, header_style="bold magenta")
    table.add_column("Benchmark Summary", justify="left", style="dim")
    table.add_column("", justify="right", style="dim")

    if base is None:
        total = sum(changed.values())
        table.add_row(f"Total Time ({changed_label})", human_nanos(total))
        table.add_row(
            f"Average Time ({changed_label})",
            human_nanos(total / len(changed) if changed else 0.0),
        )
        table.add_row("Benchmarks without Baseline", str(len(changed)))
    else:
        common = sorted(base.keys() & changed.keys())
        faster = slower = same = 0
        for bench_id in common:
            change = changed[bench_id] / base[bench_id]
            if 1.0 - threshold <= change <= 1.0 + threshold:
                same += 1
            elif change < 1.0:
                faster += 1
            else:
                slower += 1
        base_total = sum(base[b] for b in common)
        changed_total = sum(changed[b] for b in common)
        n = len(common) or 1
        table.add_row(f"Total Time ({base_label})", human_nanos(base_total))
        table.add_row(f"Total Time ({changed_label})", human_nanos(changed_total))
        table.add_row(f"Average Time ({base_label})", human_nanos(base_total / n))
        table.add_row(f"Average Time ({changed_label})", human_nanos(changed_total / n))
        table.add_row("Benchmarks Faster", str(faster))
        table.add_row("Benchmarks Slower", str(slower))
        table.add_row("Benchmarks with No Change", str(same))
        table.add_row(
            "Benchmarks with Failure", str(len(base.keys() ^ changed.keys()))
        )

    buf = io.StringIO()
    Console(file=buf, width=120, color_system=None, force_terminal=False).print(table)
    return buf.getvalue()


def compare_criterion_results(context: BenchmarkContext, follows: bool) -> str:
    """critcmp output for the sides that saved a Criterion baseline; `follows`
    means it comes after other report text and needs a separating newline."""
    base, changed = context.base, context.changed
    base_crit = has_criterion_baseline(base.target_dir, base.name)
    if not has_criterion_baseline(changed.target_dir, changed.name):
        return ""
    if not shutil.which("critcmp"):
        return (
            "\n`critcmp` not found (cargo install critcmp): Criterion "
            "comparison skipped\n"
        )
    exports = context.workdir / "criterion-exports" / context.run_id
    exports.mkdir(parents=True, exist_ok=True)
    files = []
    means: dict[str, dict[str, float]] = {}
    for side in (base, changed) if base_crit else (changed,):
        path = exports / f"{side.name}.json"
        path.write_text(
            run(
                [
                    "critcmp",
                    "--target-dir",
                    str(side.target_dir),
                    "--export",
                    side.name,
                ],
                side.dir,
            )
        )
        files.append(str(path))
        if not DRY_RUN:
            means[side.name] = criterion_means(json.loads(path.read_text()))
    out = run(["critcmp", *files], context.workdir, check=False)
    prefix = "" if base_crit else "New benchmark — changed-only Criterion results:\n\n"
    if means:
        out = out.rstrip("\n") + "\n\n" + criterion_summary(
            means.get(base.name), means[changed.name], base.name, changed.name
        )
    return ("\n" if follows else "") + prefix + out


def compare_results(context: BenchmarkContext) -> str:
    with ui.step("Comparing results"):
        report = compare_shell_results(context)
        report.append(compare_criterion_results(context, follows=bool(report)))
        return "".join(report) or "No comparable results were produced.\n"


def yaml_env(env: dict[str, str], indent: str) -> list[str]:
    return [f"{indent}{key}: {json.dumps(value)}" for key, value in env.items()]


def run_config_yaml(context: BenchmarkContext) -> list[str]:
    """The run configuration, shaped like the runner's PR-comment YAML block."""
    args, plan = context.args, context.plan
    command = plan.raw if plan.raw else "run benchmarks " + " ".join(plan.benches)
    lines = [f"command: {command}"]
    if plan.query:
        lines.append(f"query: {plan.query}")
    if context.shared_env:
        lines.append("env:")
        lines += yaml_env(context.shared_env, "  ")
    for title, ref, extra in (
        ("baseline", args.baseline_ref or args.baseline_branch, args.baseline_env),
        ("changed", args.changed_ref or args.changed_branch, args.changed_env),
    ):
        if not (ref or extra):
            continue
        lines.append(f"{title}:")
        if ref:
            lines.append(f"  ref: {json.dumps(ref)}")
        if extra:
            lines.append("  env:")
            lines += yaml_env(parse_env(extra, title), "    ")
    if context.forced:
        lines.append(
            "build: "
            + " ".join(f"{key}={value}" for key, value in context.forced.items())
        )
    return lines


def workload_section(context: BenchmarkContext, requested: list[str]) -> list[str]:
    """Harness, failures, result coverage and workload-file differences."""
    base, changed, harness_bench = context.base, context.changed, context.harness_bench
    lines: list[str] = []
    if not context.plan.raw and any(
        bench not in criterion_targets_cache(changed) for bench in requested
    ):
        lines.append(
            f"**Workload:** `bench.sh` from `{context.harness_ref}` "
            f"({context.harness_sha[:7]}); "
            "each side runs its own query files.\n"
        )
    failures = [
        f"- `{bench}` on **{side.name}**: {error.splitlines()[0]}"
        for side in (base, changed)
        for bench, error in side.failures
    ]
    if failures:
        lines += ["**Failures:**\n", *failures, ""]
    cov = coverage_section(
        results_dir(harness_bench, base), results_dir(harness_bench, changed)
    )
    if cov:
        lines += ["**Result coverage:**\n", *cov, ""]
    wd = workload_diff(context.repo, base, changed, context.args.changed_in_place)
    if wd:
        lines.append("**Workload files differing between sides:**\n")
        lines += wd[:25]
        if len(wd) > 25:
            lines.append(f"- … and {len(wd) - 25} more")
        lines.append("")
    return lines


def details_block(summary: str, body: str) -> str:
    return f"<details><summary>{summary}</summary>\n\n{body}\n</details>\n"


def write_report(
    context: BenchmarkContext, requested: list[str], report_text: str
) -> Path:
    base, changed = context.base, context.changed
    machine, cpu_details = machine_info()
    config = "\n".join(run_config_yaml(context))
    md = [
        f"🤖 Benchmark completed (local) | {dt.datetime.now():%Y-%m-%d %H:%M}\n",
        f"**Machine:** {machine}\n",
        f"Comparing `{changed.label}` ({changed.sha[:7]}) "
        f"to `{base.label}` ({base.sha[:7]})\n",
        details_block("Run configuration", f"```yaml\n{config}\n```\n"),
    ]
    workload = workload_section(context, requested)
    if workload:
        md.append("\n".join(workload))
    if cpu_details:
        md.append(details_block("CPU Details", f"```\n{cpu_details}\n```\n"))
    md.append(
        f"<details><summary>Details</summary>\n<p>\n\n```\n"
        f"{report_text.rstrip()}\n```\n\n</p>\n</details>\n"
    )
    pool = pool_section(context.harness_bench, base, changed)
    if pool:
        md.append(details_block("Memory Pool Peaks", pool))
    md.append(details_block("Resource Usage", resource_section([base, changed])))
    md.append(f"_Logs: `{context.logs}`_\n")

    out_path = (
        context.args.output or context.workdir / "reports" / f"{context.run_id}.md"
    )
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text("\n".join(md))
    return out_path


def check_exclusive_options(args: SimpleNamespace) -> None:
    exclusive = (
        ("--baseline-ref", "--baseline-branch"),
        ("--changed-ref", "--changed-branch", "--changed-in-place"),
    )
    for group in exclusive:
        given = [o for o in group if getattr(args, o[2:].replace("-", "_"))]
        if len(given) > 1:
            raise SystemExit(f"error: {' and '.join(given)} are mutually exclusive")


def resolve_changed(
    args: SimpleNamespace, repo: Path, remote: str, fetch: bool
) -> tuple[str, str]:
    """Return the changed side's (display label, sha)."""
    if args.changed_branch:
        return resolve_branch(repo, remote, args.changed_branch, fetch)
    if args.changed_ref:
        return args.changed_ref, resolve(repo, args.changed_ref)
    sha = resolve(repo, "HEAD")
    display = git(repo, "rev-parse", "--abbrev-ref", "HEAD")
    if display == "HEAD":
        display = sha[:7]
    dirty = git(repo, "status", "--porcelain", "--untracked-files=no")
    if args.changed_in_place:
        if dirty:
            display += " + uncommitted changes"
    elif dirty:
        warn(
            "repo has uncommitted changes; they are NOT benchmarked "
            "(use --changed-in-place to include them)"
        )
    return display, sha


def resolve_baseline(
    args: SimpleNamespace, repo: Path, remote: str, fetch: bool, changed_sha: str
) -> tuple[str, str]:
    """Return the baseline's (label, sha); the merge-base with main by default."""
    main_ref = f"{remote}/main"
    # <remote>/main is only needed for the default baseline (merge-base) and the
    # harness that defaults with it; an explicit baseline also supplies the harness.
    if fetch and not (args.baseline_ref or args.baseline_branch):
        log(f"Fetching {remote} main")
        if not DRY_RUN:
            run(["git", "fetch", remote, "main"], repo, check=False)
    if args.baseline_branch:
        return resolve_branch(repo, remote, args.baseline_branch, fetch)
    if args.baseline_ref:
        if fetch and not DRY_RUN:
            run(["git", "fetch", remote, "--tags"], repo, check=False)
        return args.baseline_ref, resolve(repo, args.baseline_ref)
    resolve(repo, main_ref)
    sha = git(repo, "merge-base", changed_sha, main_ref)
    return f"{sha[:7]} (merge-base)", sha


def choose_harness_ref(args: SimpleNamespace, remote: str, baseline_label: str) -> str:
    # bench.sh/compare.py follow an explicit baseline, so an old baseline is not
    # driven with flags its dfbench does not know; otherwise main, like the runner.
    if args.harness_ref:
        return args.harness_ref
    if args.baseline_ref or args.baseline_branch:
        return baseline_label  # the ref, or the resolved <remote>/<branch>
    return f"{remote}/main"


def make_sides(
    args: SimpleNamespace,
    repo: Path,
    workdir: Path,
    baseline: tuple[str, str],
    changed_ref: tuple[str, str],
    shared_env: dict[str, str],
) -> tuple[Side, Side]:
    (baseline_label, base_sha), (changed_display, changed_sha) = baseline, changed_ref
    base = Side(
        BASE_LABEL,
        baseline_label,
        workdir / "baseline",
        base_sha,
        workdir / "baseline" / "target",
    )
    if args.changed_in_place:
        target = Path(os.environ.get("CARGO_TARGET_DIR", repo / "target"))
        changed = Side(CHANGED_LABEL, changed_display, repo, changed_sha, target)
    else:
        changed = Side(
            CHANGED_LABEL,
            changed_display,
            workdir / "changed",
            changed_sha,
            workdir / "changed" / "target",
        )
    base.env = {**shared_env, **parse_env(args.baseline_env, "--baseline-env")}
    changed.env = {**shared_env, **parse_env(args.changed_env, "--changed-env")}
    return base, changed


def prepare_workspace(
    args: SimpleNamespace,
    repo: Path,
    base: Side,
    changed: Side,
    harness: Path,
    harness_sha: str,
    data_dir: Path,
) -> Path:
    """Check out the worktrees and reset per-side results; return the harness's
    main queries directory."""
    with ui.step("Preparing worktrees"):
        prepare_worktree(repo, base.dir, base.sha)
        if not args.changed_in_place:
            prepare_worktree(repo, changed.dir, changed.sha)
        prepare_worktree(repo, harness, harness_sha)
    harness_bench = harness / "benchmarks"
    main_queries = prepare_harness_queries(harness_bench)
    if not DRY_RUN:
        data_dir.mkdir(parents=True, exist_ok=True)
        for side in (base, changed):
            shutil.rmtree(results_dir(harness_bench, side), ignore_errors=True)
            results_dir(harness_bench, side).mkdir(parents=True, exist_ok=True)
            clear_criterion_baseline(side.target_dir, side.name)
    return main_queries


def finish(context: BenchmarkContext, requested: list[str]) -> int:
    """Compare, write and print the report, then open it on success."""
    args = context.args
    report_text = compare_results(context)
    out_path = write_report(context, requested, report_text)
    ui.stop()
    if args.clean_after:
        clean_targets(context.workdir)

    print("\n" + "=" * 78)
    print(report_text.rstrip())
    print("=" * 78)
    log(f"Markdown report: {out_path}")
    if context.changed.failures:
        return 1
    if not args.no_open:
        open_report(out_path)
    return 0


def main(args: SimpleNamespace) -> int:
    global DRY_RUN
    DRY_RUN = args.dry_run
    disable_submodule_recursion()
    # Inherited from the caller's shell; uv would warn that it does not match
    # the harness project's environment.
    os.environ.pop("VIRTUAL_ENV", None)
    check_exclusive_options(args)

    repo = (args.repo or default_repo()).expanduser().resolve()
    if not (repo / "benchmarks" / "bench.sh").exists():
        raise SystemExit(f"error: {repo} does not look like a datafusion checkout")
    workdir = (
        (args.workdir or repo.parent / "datafusion-bench-local").expanduser().resolve()
    )
    data_dir = (args.data_dir or repo / "benchmarks" / "data").expanduser().resolve()
    if args.clean:
        clean_targets(workdir)
        if not args.command:
            return 0
    plan = parse_command(args.command or [], args.raw, args.query)
    remote = args.remote or detect_upstream_remote(repo)
    fetch = not args.no_fetch

    for tool in ("git", "cargo"):
        if not shutil.which(tool):
            raise SystemExit(f"error: `{tool}` not found on PATH")

    changed_ref = resolve_changed(args, repo, remote, fetch)
    baseline = resolve_baseline(args, repo, remote, fetch, changed_ref[1])
    harness_ref = choose_harness_ref(args, remote, baseline[0])
    harness_sha = resolve(repo, harness_ref)

    shared_env = parse_env(args.env, "--env")
    base, changed = make_sides(args, repo, workdir, baseline, changed_ref, shared_env)
    forced = {} if args.no_thin_lto else dict(THIN_LTO_ENV)
    forced["CARGO_BUILD_JOBS"] = str(args.jobs)

    log(f"Repo:      {repo} (upstream remote: {remote})")
    log(f"Workdir:   {workdir}")
    log(f"Changed:   {changed.label} ({changed.sha[:10]}) at {changed.dir}")
    log(f"Baseline:  {base.label} ({base.sha[:10]})")
    log(f"Harness:   {harness_ref} ({harness_sha[:10]})")
    log(f"Command:   {plan.raw if plan.raw else ' '.join(plan.benches)}")
    if base.sha == changed.sha and not args.changed_in_place:
        warn(
            "baseline and changed are the same commit (A/A run: differences are noise)"
        )

    if not DRY_RUN:
        ui.start(total=count_steps(plan, {}, args.skip_data) + 1)
    harness = workdir / "harness"
    main_queries = prepare_workspace(
        args, repo, base, changed, harness, harness_sha, data_dir
    )

    run_id = dt.datetime.now().strftime("%Y%m%d-%H%M%S")
    context = BenchmarkContext(
        args=args,
        plan=plan,
        repo=repo,
        workdir=workdir,
        data_dir=data_dir,
        base=base,
        changed=changed,
        harness_bench=harness / "benchmarks",
        main_queries=main_queries,
        shared_env=shared_env,
        forced=forced,
        run_id=run_id,
        logs=workdir / "logs" / run_id,
        harness_ref=harness_ref,
        harness_sha=harness_sha,
    )
    requested = run_benchmarks(context)
    if DRY_RUN:
        log("Dry run complete")
        return 0
    return finish(context, requested)


def open_report(path: Path) -> None:
    """Open the report without blocking: the script exits and the calling
    shell gets its prompt back.

    MacVim (`mvim`) opens a GUI window and returns at once. Without it, terminal
    vi cannot share the calling terminal with that shell, so it opens in a new
    tmux window (or, outside tmux on macOS, a new Terminal.app window)."""
    if shutil.which("mvim"):
        if subprocess.run(["mvim", str(path)]).returncode == 0:
            log("Opened the report in MacVim")
            return
    vi_cmd = f"vi {shlex.quote(str(path))}"
    if os.environ.get("TMUX") and shutil.which("tmux"):
        rc = subprocess.run(
            ["tmux", "new-window", "-n", "bench-report", vi_cmd]
        ).returncode
        if rc == 0:
            log("Opened the report in vi in tmux window 'bench-report'")
            return
    elif sys.platform == "darwin" and shutil.which("osascript"):
        script = f'tell application "Terminal" to do script {json.dumps(vi_cmd)}'
        rc = subprocess.run(["osascript", "-e", script], capture_output=True).returncode
        if rc == 0:
            log("Opened the report in vi in a new Terminal window")
            return
    log("Could not open a separate window for vi; open the report yourself")


_TARGETS_CACHE: dict[Path, dict[str, list[str]]] = {}


def criterion_targets_cache(side: Side) -> dict[str, list[str]]:
    key = side.dir / "benchmarks"
    if key not in _TARGETS_CACHE:
        _TARGETS_CACHE[key] = criterion_targets(key)
    return _TARGETS_CACHE[key]


app = typer.Typer(
    add_completion=False,
    rich_markup_mode=None,
    context_settings={"help_option_names": ["-h", "--help"]},
)

BASELINE = "Baseline (default: merge-base of changed and <remote>/main)"
CHANGED = "Changed side (default: HEAD of --repo)"
RUN = "Run options"


@app.command(
    help=__doc__,
    context_settings={
        # Everything after the first positional token is the benchmark command,
        # passed through verbatim (`cargo bench ... -- --flag` included).
        "allow_extra_args": True,
        "ignore_unknown_options": True,
        "allow_interspersed_args": False,
    },
)
def cli(
    command: Annotated[
        Optional[list[str]],
        typer.Argument(help="Benchmark command (see forms above).", show_default=False),
    ] = None,
    repo: Annotated[
        Optional[Path],
        typer.Option(
            help="Local datafusion repo (default: $DATAFUSION_REPO, cwd if it is "
            "one, else ~/GitHub/datafusion)."
        ),
    ] = None,
    workdir: Annotated[
        Optional[Path],
        typer.Option(
            help="Where worktrees/logs/reports live "
            "(default: <repo>/../datafusion-bench-local)."
        ),
    ] = None,
    remote: Annotated[
        Optional[str],
        typer.Option(
            help="Remote holding upstream main (default: auto-detect apache/datafusion)."
        ),
    ] = None,
    no_fetch: Annotated[
        bool, typer.Option("--no-fetch", help="Do not git fetch before resolving refs.")
    ] = False,
    baseline_ref: Annotated[
        Optional[str],
        typer.Option(
            help="Any git ref: sha, tag, local branch, remote/branch.",
            rich_help_panel=BASELINE,
        ),
    ] = None,
    baseline_branch: Annotated[
        Optional[str],
        typer.Option(
            help="Branch name, fetched from --remote first.", rich_help_panel=BASELINE
        ),
    ] = None,
    changed_ref: Annotated[
        Optional[str], typer.Option(help="Any git ref.", rich_help_panel=CHANGED)
    ] = None,
    changed_branch: Annotated[
        Optional[str],
        typer.Option(
            help="Branch name, fetched from --remote first.", rich_help_panel=CHANGED
        ),
    ] = None,
    changed_in_place: Annotated[
        bool,
        typer.Option(
            "--changed-in-place",
            help="Benchmark the repo's working tree as-is (includes uncommitted "
            "changes, reuses its target dir).",
            rich_help_panel=CHANGED,
        ),
    ] = False,
    raw: Annotated[
        bool,
        typer.Option(
            "--raw",
            help="Treat the command as a raw shell command.",
            rich_help_panel=RUN,
        ),
    ] = False,
    query: Annotated[
        Optional[str],
        typer.Option(
            help="Single query for bench.sh suites (e.g. 5).", rich_help_panel=RUN
        ),
    ] = None,
    bench_filter: Annotated[
        str, typer.Option(help="Criterion test-name filter.", rich_help_panel=RUN)
    ] = "",
    harness_ref: Annotated[
        Optional[str],
        typer.Option(
            help="Ref providing bench.sh/compare.py (default: --baseline-ref or "
            "--baseline-branch if given, else <remote>/main).",
            rich_help_panel=RUN,
        ),
    ] = None,
    data_dir: Annotated[
        Optional[Path],
        typer.Option(
            help="Benchmark data dir, shared by all runs "
            "(default: <repo>/benchmarks/data).",
            rich_help_panel=RUN,
        ),
    ] = None,
    skip_data: Annotated[
        bool,
        typer.Option(
            "--skip-data", help="Skip `bench.sh data <bench>`.", rich_help_panel=RUN
        ),
    ] = False,
    env: Annotated[
        Optional[list[str]],
        typer.Option(
            metavar="K=V", help="Env for both sides (repeatable).", rich_help_panel=RUN
        ),
    ] = None,
    baseline_env: Annotated[
        Optional[list[str]],
        typer.Option(
            metavar="K=V", help="Env for the baseline only.", rich_help_panel=RUN
        ),
    ] = None,
    changed_env: Annotated[
        Optional[list[str]],
        typer.Option(
            metavar="K=V", help="Env for the changed side only.", rich_help_panel=RUN
        ),
    ] = None,
    no_thin_lto: Annotated[
        bool,
        typer.Option(
            "--no-thin-lto",
            help="Keep DataFusion's fat LTO (the GKE runner forces thin).",
            rich_help_panel=RUN,
        ),
    ] = False,
    jobs: Annotated[
        int,
        typer.Option(
            help="CARGO_BUILD_JOBS (1 avoids OOM; the GKE runner uses 5).",
            rich_help_panel=RUN,
        ),
    ] = 1,
    sequential_build: Annotated[
        bool,
        typer.Option(
            "--sequential-build",
            help="Build dfbench for the two sides one after another.",
            rich_help_panel=RUN,
        ),
    ] = False,
    changed_first: Annotated[
        bool,
        typer.Option(
            "--changed-first",
            help="Run the changed side before the baseline for each benchmark.",
            rich_help_panel=RUN,
        ),
    ] = False,
    output: Annotated[
        Optional[Path],
        typer.Option(
            help="Report path (default: <workdir>/reports/<ts>.md).",
            rich_help_panel=RUN,
        ),
    ] = None,
    quiet: Annotated[
        bool,
        typer.Option(
            "--quiet",
            help="Only write benchmark output to log files (progress still shown).",
            rich_help_panel=RUN,
        ),
    ] = False,
    clean: Annotated[
        bool,
        typer.Option(
            "--clean",
            help="Delete the worktrees' target dirs (<workdir>/{baseline,changed,"
            "harness}/target) and exit; with a command, delete them and then run "
            "it from a clean build. Never touches the repo's own target dir.",
        ),
    ] = False,
    clean_after: Annotated[
        bool,
        typer.Option(
            "--clean-after",
            help="Delete the worktrees' target dirs once the report is written.",
        ),
    ] = False,
    no_open: Annotated[
        bool,
        typer.Option(
            "--no-open",
            help="Do not open the Markdown report in MacVim (or vi in a new tmux "
            "window) after a successful run.",
        ),
    ] = False,
    dry_run: Annotated[
        bool,
        typer.Option(
            "--dry-run", help="Print the plan and commands only.", rich_help_panel=RUN
        ),
    ] = False,
) -> None:
    args = SimpleNamespace(**locals())
    args.env, args.baseline_env, args.changed_env = (
        env or [],
        baseline_env or [],
        changed_env or [],
    )
    try:
        code = main(args)
    except CommandError as e:
        ui.stop()
        ui.print(Text.assemble(("error: ", "bold red"), str(e)))
        code = 1
    except KeyboardInterrupt:
        ui.stop()
        code = 130
    finally:
        ui.stop()
    raise typer.Exit(code)


if __name__ == "__main__":
    app()
