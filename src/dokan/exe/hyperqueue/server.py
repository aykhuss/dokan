"""HyperQueue server and node queues of a run

The hq server runs detached in `<run>/hq` and outlives dokan, so runs continue
when dokan stops; the next `submit` reuses it. Every compute node is a 1-node
Slurm job from hq's automatic allocation, with the `#SBATCH` options of the
template. All `hq` calls reach the server through `HQ_SERVER_DIR`.
"""

import json
import re
import shlex
import subprocess
import time
from pathlib import Path

from ..._types import GenericPath

# > node queues: the first node serves any waiting run (e.g. warmup), more nodes
# > only join while waiting runs keep at least half of a node busy
QUEUE_FIRST: str = "dokan-first"
QUEUE_MORE: str = "dokan-more"
MIN_UTILIZATION: float = 0.5
IDLE_TIMEOUT: str = "5m"

# > Slurm options that hq sets itself in its node jobs
_HQ_OPTIONS: set[str] = {"--nodes", "-N", "--job-name", "-J", "--output", "-o", "--error", "-e"}


def server_dir(run_path: GenericPath) -> Path:
    """Directory of the run's hq server."""
    return Path(run_path) / "hq"


def _slurm_seconds(value: str) -> int:
    """Seconds of a Slurm time limit (M, M:S, H:M:S, D-H, D-H:M, D-H:M:S)."""
    match = re.fullmatch(r"(?:(\d+)-)?(\d+)(?::(\d+))?(?::(\d+))?", value)
    if not match:
        raise ValueError(f"cannot read the time limit {value!r}")
    days, a, b, c = match.groups()
    if days is not None:
        hours, minutes, seconds = a, b or 0, c or 0
    elif c is not None:
        hours, minutes, seconds = a, b, c
    else:
        hours, minutes, seconds = 0, a, b or 0
    return ((int(days or 0) * 24 + int(hours)) * 60 + int(minutes)) * 60 + int(seconds)


def _split_option(token: str) -> tuple[str, str | None]:
    """Split `--opt=value` or `-Xvalue` into option and value (None if not attached)."""
    if token.startswith("--"):
        option, sep, value = token.partition("=")
        return option, value if sep else None
    if token.startswith("-") and len(token) > 2:
        return token[:2], token[2:]
    return token, None


def parse_template(path: GenericPath) -> tuple[list[str], int]:
    """Return the `#SBATCH` options of a template without the time limit, and the time limit in seconds.

    Like `sbatch`, only `#SBATCH` lines before the first command count.
    Raises ValueError for options that hq sets itself or a missing time limit.
    """
    sbatch_args: list[str] = []
    time_limit: int | None = None
    for line in Path(path).read_text().splitlines():
        if line.strip() and not line.startswith("#"):
            break
        if not line.startswith("#SBATCH"):
            continue
        tokens = iter(shlex.split(line.removeprefix("#SBATCH"), comments=True))
        for token in tokens:
            option, value = _split_option(token)
            if option in ("--time", "-t"):
                time_limit = _slurm_seconds(value if value is not None else next(tokens, ""))
            elif option in _HQ_OPTIONS:
                raise ValueError(f"hq sets {option} of its node jobs itself, remove it from {line.strip()!r}")
            else:
                sbatch_args.append(token)
    if time_limit is None:
        raise ValueError("missing the time limit of a node, add a line like '#SBATCH --time=24:00:00'")
    return sbatch_args, time_limit


def node_cpus(sbatch_args: list[str]) -> int:
    """CPUs per node in the partition of the node jobs, as Slurm counts them (the smallest if they differ)."""
    partition: str | None = None
    tokens = iter(sbatch_args)
    for token in tokens:
        option, value = _split_option(token)
        if option in ("--partition", "-p"):
            partition = value if value is not None else next(tokens, None)
    cmd: list[str] = ["sinfo", "--noheader", "--format=%P %c"]
    if partition:
        cmd.append(f"--partition={partition}")
    try:
        sinfo = subprocess.run(cmd, capture_output=True, text=True)
    except FileNotFoundError as exc:
        raise RuntimeError("cannot read the CPUs per node: sinfo not found") from exc
    cpus: list[int] = []
    for line in sinfo.stdout.splitlines():
        fields = line.split()
        # > without --partition: the default partition, marked with "*"
        if len(fields) == 2 and (partition or fields[0].endswith("*")) and (m := re.match(r"\d+", fields[1])):
            cpus.append(int(m.group()))
    if sinfo.returncode != 0 or not cpus:
        raise RuntimeError(f"cannot read the CPUs per node from sinfo:\n{sinfo.stdout}{sinfo.stderr}")
    return min(cpus)


def _hq(*args: str, timeout: float | None = None) -> subprocess.CompletedProcess:
    return subprocess.run(["hq", *args], capture_output=True, text=True, timeout=timeout)


def is_running() -> bool:
    """True if the hq server answers."""
    try:
        return _hq("server", "info", timeout=60).returncode == 0
    except subprocess.TimeoutExpired:
        return False


def start(run_path: GenericPath) -> bool:
    """Start a detached hq server with a journal unless one answers; True if started.

    A new server restores waiting runs and node queues from the journal.
    """
    if is_running():
        return False
    hq_dir: Path = server_dir(run_path).absolute()
    hq_dir.mkdir(exist_ok=True)
    with open(hq_dir / "server.log", "a") as log:
        # > own session: Ctrl-C and closing the terminal do not reach the server
        subprocess.Popen(
            ["hq", "server", "start", f"--journal={hq_dir / 'journal'}"],
            stdin=subprocess.DEVNULL,
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
    for _ in range(60):
        time.sleep(1)
        if is_running():
            return True
    raise RuntimeError(f"hq server did not start, see {hq_dir / 'server.log'}")


def _queue_differs(queue: dict, sbatch_args: list[str], time_limit: int, max_workers: int) -> bool:
    try:
        return (
            queue["additional_args"] != sbatch_args
            or int(queue["max_worker_count"]) != max_workers
            or abs(float(queue["timelimit"]) - time_limit) > 1
        )
    except (KeyError, TypeError, ValueError):
        return True


def add_queues(sbatch_args: list[str], time_limit: int, max_nodes: int) -> list[str]:
    """Add the node queues that the server does not have yet.

    Returns the names of existing queues with other settings than the current ones.
    """
    alloc_list = _hq("--output-mode=json", "alloc", "list")
    if alloc_list.returncode != 0:
        raise RuntimeError(f"hq alloc list failed:\n{alloc_list.stderr}")
    queues: dict[str, dict] = {q["name"]: q for q in json.loads(alloc_list.stdout) if q.get("name")}

    differ: list[str] = []
    for name, max_workers in [(QUEUE_FIRST, 1), (QUEUE_MORE, max_nodes - 1)]:
        if name in queues:
            if _queue_differs(queues[name], sbatch_args, time_limit, max_workers):
                differ.append(name)
            continue
        if max_workers < 1:
            continue
        extra: list[str] = []
        if name == QUEUE_MORE:
            # > a queue learns the node size only from its own nodes: without --cpus,
            # > min-utilization keeps this queue from ever starting its first node
            extra = [f"--min-utilization={MIN_UTILIZATION}", f"--cpus={node_cpus(sbatch_args)}"]
        alloc_add = _hq(
            "alloc",
            "add",
            "slurm",
            f"--name={name}",
            f"--time-limit={time_limit}s",
            f"--max-worker-count={max_workers}",
            f"--backlog={max_workers}",
            f"--idle-timeout={IDLE_TIMEOUT}",
            # > a worker that loses the server stops its runs: a restarted server runs them again
            "--on-server-lost=stop",
            *extra,
            "--",
            *sbatch_args,
        )
        if alloc_add.returncode != 0:
            raise RuntimeError(f"hq could not add the node queue {name}:\n{alloc_add.stderr}")
    return differ


def stop(run_path: GenericPath) -> None:
    """Stop the hq server, which cancels its node jobs, and remove its journal."""
    server_stop = _hq("server", "stop")
    if server_stop.returncode != 0:
        raise RuntimeError(f"hq server stop failed:\n{server_stop.stderr}")
    for _ in range(30):
        if not is_running():
            break
        time.sleep(1)
    (server_dir(run_path) / "journal").unlink(missing_ok=True)
