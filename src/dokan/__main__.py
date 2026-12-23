"""Command-line entrypoint for the dokan workflow.

This module defines:
- argparse conversion helpers (for booleans and structured prompt inputs),
- interactive prompt wrappers used by the `config` flow,
- the top-level `main()` command dispatcher.
"""

# from luigi.execution_summary import LuigiRunResult
import argparse
import multiprocessing
import os
import re
import resource
import shutil
import signal
import sys
import time
from pathlib import Path
from typing import cast

import luigi
from rich.console import Console
from rich.prompt import Confirm, FloatPrompt, IntPrompt, InvalidResponse, Prompt, PromptBase
from rich.syntax import Syntax
from sqlalchemy import func, select

from .__about__ import __version__
from .bib import make_bib
from .config import Config, submission_batch_size
from .db._dbdoctor import DBDoctor
from .db._dbinit import DBInit
from .db._dbmerge import MergeFinal
from .db._dbremovejob import DBRemoveJob
from .db._dbresurrect import DBResurrect
from .db._jobstatus import JobStatus
from .db._loglevel import LogLevel
from .db._sqla import Job, Log, Part
from .entry import Entry
from .exe import ExecutionMode, ExecutionPolicy, Executor, ExeData
from .exe.hyperqueue import server as hq_server
from .monitor import Monitor
from .nnlojet import check_PDF, dry_run, get_lumi
from .order import Order
from .preproduction import (
    PreProduction,
    WarmupRestartPending,
    WarmupRestartSeeded,
)
from .runcard import Runcard, RuncardTemplate
from .scheduler import WorkerSchedulerFactory
from .util import parse_time_interval

# > hyperqueue: minimum time in seconds that `job_max_runtime` stays below the time limit of a node
HQ_NODE_TIME_MARGIN: int = 300


def reset_and_exit(sig: int, frame) -> None:
    """Restore terminal cursor and exit on SIGINT."""
    print("\x1b[?25h", end="", flush=True)
    sys.exit(f'\ncaught signal: "{signal.Signals(sig).name}", exiting')


# > shtab completion markers attached to argparse actions via their ``.complete``
# > attribute. These mirror ``shtab.FILE`` / ``shtab.DIRECTORY`` as plain dict
# > literals so that the (heavy) ``shtab`` import only happens lazily when the
# > ``--print-completion`` flag actually fires, never on the normal CLI hot path.
_COMPLETE_FILE = {"bash": "_shtab_compgen_files", "zsh": "_files", "tcsh": "f"}
_COMPLETE_DIR = {"bash": "_shtab_compgen_dirs", "zsh": "_files -/", "tcsh": "d"}
# > NNLOJET runcards: complete to directories *and* ``*.run`` files
_COMPLETE_RUNCARD = {"bash": "_nnlojet_compgen_run", "zsh": "_files -g '*.run'", "tcsh": "f"}
_COMPLETE_PREAMBLE = {
    "bash": r"""
# complete to directories and NNLOJET runcards (*.run)
_nnlojet_compgen_run() {
  compgen -d -- "$1"
  compgen -f -X '!*.run' -- "$1"
}
"""
}


class PrintCompletionAction(argparse.Action):
    """argparse action that prints an shtab completion script and exits.

    ``shtab`` is imported lazily here so that ordinary invocations of the CLI do
    not pay for the import.
    """

    def __call__(self, parser, namespace, values, option_string=None) -> None:
        import shtab  # type: ignore[import-not-found]

        print(shtab.complete(parser, shell=values, preamble=_COMPLETE_PREAMBLE))
        parser.exit()


# Keep Ctrl-C behavior consistent across CLI subcommands.
signal.signal(signal.SIGINT, reset_and_exit)


def _max_resurrect_batch_size(run_path: Path, resurrect_jobs: dict) -> int:
    """Return the largest cluster-executor batch touched by resurrection jobs.

    Only cluster backends reserve `jobs_concurrent` for the entire batch;
    local executors reserve one unit per job and can never out-size the pool,
    so local batches are skipped (0 if resurrection is purely local).
    """
    max_batch_size = 0
    for rel_path in {job["rel_path"] for job in resurrect_jobs.values()}:
        batch_path = run_path / rel_path
        # > check existence first: `ExeData` would silently *create* a missing directory
        if not batch_path.is_dir():
            raise RuntimeError(f"cannot resurrect jobs: missing execution directory {batch_path}")
        try:
            exe_data = ExeData(batch_path)
            # > resurrection re-runs a batch with its *original* policy, not the current config
            if ExecutionPolicy(exe_data["policy"]) == ExecutionPolicy.LOCAL:
                continue
            batch_size = len(exe_data["jobs"])
        except (KeyError, ValueError) as exc:
            # > KeyError: metadata fields missing; ValueError: corrupt JSON or schema mismatch
            raise RuntimeError(
                f"cannot resurrect jobs: missing or invalid job metadata in {batch_path}: {exc}"
            ) from exc
        max_batch_size = max(max_batch_size, batch_size)
    return max_batch_size


class TimeIntervalPrompt(PromptBase[float]):
    """Prompt parser that converts human-readable durations to seconds."""

    response_type = float
    validate_error_message = "[prompt.invalid]Please enter a valid time interval"

    def process_response(self, value: str) -> float:
        return parse_time_interval(value.strip())


class OrderPrompt(PromptBase[Order]):
    """Prompt parser for perturbative order values."""

    response_type = Order
    validate_error_message = "[prompt.invalid]Please enter a valid order"

    def process_response(self, value: str) -> Order:
        try:
            parsed: Order = Order.parse(value.strip())
        except KeyError:
            raise InvalidResponse(self.validate_error_message) from KeyError
        return parsed


class ExecutionPolicyPrompt(PromptBase[ExecutionPolicy]):
    """Prompt parser for execution backend policy values."""

    response_type = ExecutionPolicy
    validate_error_message = "[prompt.invalid]Please enter a valid policy"

    def process_response(self, value: str) -> ExecutionPolicy:
        try:
            parsed: ExecutionPolicy = ExecutionPolicy.parse(value.strip())
        except KeyError:
            raise InvalidResponse(self.validate_error_message) from KeyError
        return parsed


class LogLevelPrompt(PromptBase[LogLevel]):
    """Prompt parser for Dokan log-level values."""

    response_type = LogLevel
    validate_error_message = "[prompt.invalid]Please enter a valid log level"

    def process_response(self, value: str) -> LogLevel:
        try:
            parsed: LogLevel = LogLevel.parse(value.strip())
        except KeyError:
            raise InvalidResponse(self.validate_error_message) from KeyError
        return parsed


def _configure_cluster_settings(config: Config, console: Console) -> None:
    """Prompt for the scheduler poll time of a cluster policy and fill in missing retry defaults.

    Existing retry settings (possibly hand-edited in config.json) are preserved.
    """
    if config["exe"]["policy"] not in [
        ExecutionPolicy.HTCONDOR,
        ExecutionPolicy.SLURM,
        ExecutionPolicy.HYPERQUEUE,
    ]:
        return
    cluster: str = str(config["exe"]["policy"]).lower()
    max_runtime: float = config["run"]["job_max_runtime"]
    # > polling time intervals (aim for polling every 10% of job run but at least 10s)
    default_poll_time: float = max(10.0, max_runtime / 10.0)
    if f"{cluster}_poll_time" in config["exe"]["policy_settings"]:
        default_poll_time = config["exe"]["policy_settings"][f"{cluster}_poll_time"]
    while True:
        new_poll_time: float = TimeIntervalPrompt.ask(
            f"time interval between pinging {cluster} scheduler for job updates",
            default=default_poll_time,
        )
        if new_poll_time >= 10.0 and new_poll_time < max_runtime / 2:
            break
        console.print(f"please enter a positive value between [10, {max_runtime / 2}] seconds")
    config["exe"]["policy_settings"][f"{cluster}_poll_time"] = new_poll_time
    console.print(f"[dim]poll_time = {config['exe']['policy_settings'][f'{cluster}_poll_time']!r}s[/dim]")
    # > more cluster defaults, expert user can edit config.json
    config["exe"]["policy_settings"].setdefault(f"{cluster}_nretry", 10)
    config["exe"]["policy_settings"].setdefault(f"{cluster}_retry_delay", 30.0)


def _configure_exe_template(config: Config, console: Console) -> None:
    """Select the executor template of a cluster policy and copy it into the run folder.

    An active template (configured and present in the run folder) is displayed and kept by
    default; replacing it requires selecting a built-in and confirming the overwrite. The
    config entry only changes once the template file in the run folder is settled.
    """
    exe_templates: list[Path] = [
        Path(t) for t in Executor.get_cls(policy=config["exe"]["policy"]).templates()
    ]
    if not exe_templates:
        return
    if config.path is None:
        raise RuntimeError("_configure_exe_template: no run path set")
    cluster: str = str(config["exe"]["policy"]).lower()
    key: str = f"{cluster}_template"

    # > active template: show it and keep it unless the user explicitly asks for a new one
    active: Path | None = None
    if (active_name := config["exe"]["policy_settings"].get(key)) is not None and (
        config.path / active_name
    ).is_file():
        active = config.path / active_name
        console.print(f"active {cluster} template: [italic]{active.name}[/italic]")
        with open(active) as run_exe_template:
            console.print(Syntax(run_exe_template.read(), "shell", word_wrap=True))
        if Confirm.ask(f"keep the active {cluster} template?", default=True):
            return

    exe_template: Path = exe_templates[0]
    if len(exe_templates) > 1:
        console.print(f"please select one of the following built-in {cluster} templates:")
        for i, t in enumerate(exe_templates):
            console.print(f" [italic]{i}:[/italic] {t.name}")
        default_index: int = next(
            (i for i, t in enumerate(exe_templates) if active is not None and t.name == active.name), 0
        )
        it: int = IntPrompt.ask(
            "template index",
            choices=[str(i) for i in range(len(exe_templates))],
            default=default_index,
        )
        exe_template = exe_templates[it]

    dst: Path = config.path / exe_template.name
    if active is not None or dst.exists():
        if active is not None:
            overwrites: str = f" (overwrites {dst.name} in the run folder)" if dst.exists() else ""
            question: str = (
                f"replace the active {cluster} template {active.name} "
                + f"with the built-in {exe_template.name}{overwrites}?"
            )
        else:
            question = f"{cluster} template {dst.name} already exists in run folder, overwrite it?"
        if not Confirm.ask(question, default=False):
            # > keep whatever file the user already has in the run folder
            kept: Path = active if active is not None else dst
            config["exe"]["policy_settings"][key] = kept.name
            console.print(f"keeping existing {cluster} template [italic]{kept.name}[/italic]")
            return

    shutil.copyfile(exe_template, dst)
    config["exe"]["policy_settings"][key] = exe_template.name
    console.print(f"{cluster} template: [italic]{exe_template.name}[/italic] copied to run folder:")
    with open(dst) as run_exe_template:
        console.print(Syntax(run_exe_template.read(), "shell", word_wrap=True))
    console.print("please edit this file to your needs")


def _configure_hq(config: Config, console: Console) -> None:
    """Prompt for the maximum number of nodes, the threads per warmup run and its executable (HyperQueue)."""

    def ask_positive(question: str, default: int) -> int:
        while True:
            value: int = IntPrompt.ask(question, default=default)
            if value >= 1:
                return value
            console.print("please enter a positive value")

    settings: dict = config["exe"]["policy_settings"]
    settings["hyperqueue_max_nodes"] = ask_positive(
        "maximum number of nodes used at once", settings.get("hyperqueue_max_nodes", 1)
    )
    console.print(f"[dim]max_nodes = {settings['hyperqueue_max_nodes']!r}[/dim]")
    config["warmup"]["ncores"] = ask_positive(
        "threads per warmup run (more than 1 needs NNLOJET built with OpenMP)", config["warmup"]["ncores"]
    )
    console.print(f"[dim]warmup ncores = {config['warmup']['ncores']!r}[/dim]")

    # > warmup runs with threads use their own executable, all other runs the normal one
    if config["warmup"]["ncores"] == 1:
        if config["exe"].pop("warmup_path", None):
            console.print("[dim]warmup runs use the normal NNLOJET executable[/dim]")
        return
    while True:
        path_exe = Path(
            Prompt.ask(
                "NNLOJET executable for warmup runs (built with OpenMP from the same source)",
                default=config["exe"].get("warmup_path", config["exe"]["path"]),
            )
        )
        if path_exe.is_file() and os.access(path_exe, os.X_OK):
            break
        console.print(f"invalid executable {path_exe}")
    config["exe"]["warmup_path"] = str(path_exe.absolute())
    console.print(f"[dim]warmup_path = {config['exe']['warmup_path']!r}[/dim]")


def main() -> None:
    """Run the Dokan CLI dispatcher and selected subcommand workflow."""
    # > some action-global variables
    config: Config = Config(default_ok=True)
    console: Console = Console()
    cpu_count: int = multiprocessing.cpu_count()

    def _load_config(rp: str) -> Config:
        """Load Config from disk, offering to update it if runcard template was manually edited."""
        try:
            return Config(path=rp, default_ok=False)
        except RuntimeError as exc:
            _cfg = Config(path=rp, default_ok=False, check_md5=False)

            console.print(f"[yellow]Warning: runcard template was modified![/yellow] {exc}")
            if not Confirm.ask("Update the configuration? (do at your own risk!)", default=False):
                sys.exit(1)

            rp_path: Path = _cfg.path / _cfg["run"]["template"]
            tmp_path: Path = _cfg.path / (_cfg["run"]["template"] + ".bak")
            shutil.move(rp_path, tmp_path)

            runcard = Runcard(runcard=tmp_path)

            if runcard.data["process_name"] != _cfg["process"]["name"]:
                raise RuntimeError(
                    f"process name in template {runcard.data['process_name']} "
                    + f"does not match the one in the config {_cfg['process']['name']}"
                ) from exc
            for pdf in runcard.data["PDFs"]:
                if not check_PDF(_cfg["exe"]["path"], pdf):
                    raise RuntimeError(f'PDF set: "{pdf}" not found') from exc

            _cfg["run"]["name"] = runcard.data["run_name"]
            _cfg["run"]["histograms"] = runcard.data["histograms"]
            if "histograms_single_file" in runcard.data:
                _cfg["run"]["histograms_single_file"] = runcard.data["histograms_single_file"]
            run_template: RuncardTemplate = runcard.to_template(rp)
            _cfg["run"]["md5"] = run_template.to_md5_hash()
            tmp_path.unlink()

            _cfg.write()
            return _cfg

    parser = argparse.ArgumentParser(description="dokan: an automated NNLOJET workflow")
    parser.add_argument("--exe", dest="exe", help="path to NNLOJET executable")
    parser.add_argument("-v", "--version", action="version", version="%(prog)s " + __version__)
    parser.add_argument(
        "--print-completion",
        choices=("bash", "zsh", "tcsh"),
        action=PrintCompletionAction,
        help="print a shell completion script for the given shell and exit",
    )
    subparsers = parser.add_subparsers(dest="action")

    # > subcommand: init
    parser_init = subparsers.add_parser("init", help="initialise a run")
    parser_init.add_argument(
        "runcard", metavar="RUNCARD", help="NNLOJET runcard"
    ).complete = _COMPLETE_RUNCARD  # type: ignore[attr-defined]
    parser_init.add_argument(
        "-o", "--output", dest="run_path", help="destination of the run directory"
    ).complete = _COMPLETE_DIR  # type: ignore[attr-defined]
    parser_init.add_argument("--no-lumi", action="store_true", help="skip the luminosity breakdown")

    # > subcommand: config
    parser_config = subparsers.add_parser("config", help="set defaults for the run configuration")
    parser_config.add_argument("run_path", metavar="RUN", help="run directory").complete = _COMPLETE_DIR  # type: ignore[attr-defined]
    parser_config.add_argument("--merge", action="store_true", help="set default merge parameters")
    parser_config.add_argument("--advanced", action="store_true", help="advanced settings")
    parser_config.add_argument(
        "--restore-defaults", action="store_true", help="restore default configuration settings"
    )

    # > subcommand: submit
    parser_submit = subparsers.add_parser("submit", help="submit a run")
    parser_submit.add_argument("run_path", metavar="RUN", help="run directory").complete = _COMPLETE_DIR  # type: ignore[attr-defined]
    parser_submit.add_argument(
        "--policy",
        type=ExecutionPolicy.argparse,
        choices=list(ExecutionPolicy),
        dest="policy",
        help="execution policy",
    )
    parser_submit.add_argument(
        "--order",
        type=Order.argparse,
        choices=list(Order),
        dest="order",
        help="order of the calculation",
    )
    parser_submit.add_argument("--target-rel-acc", type=float, help="target relative accuracy")
    parser_submit.add_argument(
        "--job-max-runtime", type=parse_time_interval, help="maximum runtime for a single job"
    )
    parser_submit.add_argument("--jobs-max-total", type=int, help="maximum number of jobs")
    parser_submit.add_argument(
        "--jobs-max-concurrent", type=int, help="maximum number of concurrently running jobs"
    )
    parser_submit.add_argument("--seed-offset", type=int, help="seed offset")
    parser_submit.add_argument("--local-cores", type=int, help="maximum number of local cores")
    parser_submit.add_argument(
        "--warmup",
        action=argparse.BooleanOptionalAction,
        help="re-open or skip (`--no-warmup`) the warmup phase",
    )
    parser_submit.add_argument(
        "--live-monitor", help="switch on/off the live monitor", action=argparse.BooleanOptionalAction
    )
    parser_submit.add_argument(
        "--log-level",
        type=LogLevel.argparse,
        choices=list(ll for ll in LogLevel if int(ll) > 0),  # exclude signals
        dest="log_level",
        help="the logging level for the execution",
    )
    parser_submit.add_argument("--channels", nargs="+", default=None)
    parser_submit.add_argument("--skip-channels", nargs="+", default=None)

    # > subcommand: signal
    _signal_map: dict[str, LogLevel] = {
        "merge": LogLevel.SIG_MERGE,
    }
    parser_signal = subparsers.add_parser("signal", help="send a workflow signal")
    parser_signal.add_argument("run_path", metavar="RUN", help="run directory").complete = _COMPLETE_DIR  # type: ignore[attr-defined]
    parser_signal.add_argument(
        "signal_name", metavar="SIGNAL", choices=list(_signal_map), help="signal to send"
    )

    # > subcommand: doctor
    parser_doctor = subparsers.add_parser("doctor", help="your workflow wellness specialist 🩺")
    parser_doctor.add_argument("run_path", metavar="RUN", help="run directory").complete = _COMPLETE_DIR  # type: ignore[attr-defined]
    parser_doctor.add_argument(
        "--scan-dir", help="re-scan execution directory for job output", action=argparse.BooleanOptionalAction
    )

    # > subcommand: finalize
    parser_finalize = subparsers.add_parser("finalize", help="merge completed jobs into a final result")
    parser_finalize.add_argument("run_path", metavar="RUN", help="run directory").complete = _COMPLETE_DIR  # type: ignore[attr-defined]
    parser_finalize.add_argument("--trim-threshold", type=float, help="threshold to flag outliers")
    parser_finalize.add_argument(
        "--trim-max-fraction", type=float, help="maximum fraction allowed to trim away"
    )
    parser_finalize.add_argument("--k-scan-nsteps", type=int, help="number of steps in the k-scan")
    parser_finalize.add_argument(
        "--k-scan-maxdev-steps", type=float, help="maximum deviation between k-scan steps"
    )
    parser_finalize.add_argument(
        "--skip-grids",
        help="skip interpolation grids in the finalization",
        action=argparse.BooleanOptionalAction,
    )
    parser_finalize.add_argument("--local-cores", type=int, help="maximum number of local cores")
    parser_finalize.add_argument(
        "--reset", action="store_true", help="remove all data created/populated by finalization"
    )

    # > parse arguments
    args = parser.parse_args()
    if args.action is None:
        parser.print_help()
        sys.exit("please specify a subcommand")

    # > subcommand: signal (early exit: no DB init needed)
    if args.action == "signal":
        import sqlite3

        log_db = Path(args.run_path).resolve() / "log.sqlite"
        if not log_db.is_file():
            sys.exit(f"log database not found: {log_db}")
        level = _signal_map[args.signal_name]
        conn = sqlite3.connect(str(log_db), timeout=5)
        conn.execute(
            "INSERT INTO log (level, timestamp, message) VALUES (?, ?, ?)",
            (int(level), time.time(), f"signal: {args.signal_name}"),
        )
        conn.commit()
        conn.close()
        console.print(f"[green]{args.signal_name} signal sent[/green]")
        sys.exit(0)

    nnlojet_exe: str | None = None
    path_exe: Path
    if args.action == "init":
        nnlojet_exe = shutil.which("NNLOJET")
    if args.exe is not None:
        path_exe = Path(args.exe)
        if path_exe.is_file() and os.access(path_exe, os.X_OK):
            nnlojet_exe = str(path_exe.absolute())
        else:
            sys.exit(f"invalid executable {path_exe}")

    # >-----
    if args.action == "init":
        runcard = Runcard(runcard=args.runcard)
        if nnlojet_exe is None:
            prompt_exe = Prompt.ask("Could not find an NNLOJET executable. Please specify path")
            path_exe = Path(prompt_exe)
            if path_exe.is_file() and os.access(path_exe, os.X_OK):
                nnlojet_exe = str(path_exe.absolute())
            else:
                sys.exit(f"invalid executable {path_exe.absolute()!s}")

        # > save all to the run config file
        target_path: str = args.run_path if args.run_path else os.path.relpath(runcard.data["run_name"])
        if Path(target_path).exists() and not Confirm.ask(
            f"The folder {target_path} already exists, do you want to continue?"
        ):
            sys.exit("Please select a different output folder.")
        config.set_path(target_path)

        console.print(f"run folder: [italic]{(config.path).absolute()}[/italic]")  # type: ignore[union-attr]

        config["exe"]["path"] = nnlojet_exe
        config["run"]["dokan_version"] = __version__
        config["run"]["name"] = runcard.data["run_name"]
        config["run"]["histograms"] = runcard.data["histograms"]
        if "histograms_single_file" in runcard.data:
            config["run"]["histograms_single_file"] = runcard.data["histograms_single_file"]
        config["run"]["template"] = "template.run"
        config["process"]["name"] = runcard.data["process_name"]
        # @ todo inject epem channels here
        config["process"]["channels"] = get_lumi(
            config["exe"]["path"], config["process"]["name"], use_default=args.no_lumi
        )
        for pdf in runcard.data["PDFs"]:
            if not check_PDF(config["exe"]["path"], pdf):
                raise RuntimeError(f'PDF set: "{pdf}" not found')
        run_template: RuncardTemplate = runcard.to_template(config.path / config["run"]["template"])
        config["run"]["md5"] = run_template.to_md5_hash()

        # if there are grids to be filled, default to a single iteration for production
        if any([hist.get("grid", False) for hist in config["run"].get("histograms", {}).values()]):
            niter_default = config["production"]["niter"]
            config["production"]["niter"] = 1
            config["production"]["ncall_start"] *= niter_default

        config.write()

        # > do a dry run to check that the runcard is valid
        tmp_path: Path = config.path / "tmp"  # type: ignore[operator]
        if tmp_path.exists():
            shutil.rmtree(tmp_path)
        tmp_path.mkdir(parents=True)
        tmp_run: Path = tmp_path / "job.run"
        run_template.fill(
            tmp_run,
            sweep="warmup = 1[1]  production = 1[1]",
            run="",
            channels="LO",
            channels_region="",
            toplevel="",
        )
        dry_exe: dict = dry_run(config["exe"]["path"], tmp_path, tmp_run)
        if not dry_exe["success"]:
            console.print(f"error in dry run at {tmp_path}")
            if Confirm.ask("see output?"):
                with open(dry_exe["file_out"]) as of:
                    syntx = Syntax(of.read(), "text", word_wrap=True)
                    console.print(syntx)
            sys.exit("invalid input runcard?!")
        # else:
        #     shutil.rmtree(tmp_path)

        try:
            bibout, bibtex = make_bib(runcard.data["process_name"], config.path)
            console.print(f'process: "[bold]{runcard.data["process_name"]}[/bold]"')
            console.print(f"bibliography: [italic]{bibout.relative_to(config.path)}[/italic]")  # type: ignore[arg-type]
            # console.print(f" - {bibtex.relative_to(config.path)}")
            # with open(bibout, "r") as bib:
            #     syntx = Syntax(bib.read(), "bibtex")
            #     console.print(syntx)
            with open(bibtex) as bib:
                syntx = Syntax(bib.read(), "tex", word_wrap=True)
                console.print(syntx)
            console.print(
                "When using results obtained with this software, please cite the relevant references."
            )
            if not Confirm.ask("Confirm"):
                sys.exit("failed to agree with the terms of use")
        except Exception as e:
            console.print(f"error encountered in writing bibliography files:\n{e}")

    # >-----
    if args.action in ["init", "config"]:
        if args.action == "config":  # load!
            config = _load_config(args.run_path)

            # > advanced settings
            if args.advanced:
                while True:
                    new_seed_offset: int = IntPrompt.ask("seed offset", default=config["run"]["seed_offset"])
                    if new_seed_offset >= 0:
                        break
                    console.print("please enter a non-negative value")
                config["run"]["seed_offset"] = new_seed_offset
                console.print(f"[dim]seed_offset = {config['run']['seed_offset']!r}[/dim]")

                new_ui_monitor: bool = Confirm.ask(
                    "activate the live monitor?", default=config["ui"]["monitor"]
                )
                config["ui"]["monitor"] = new_ui_monitor
                console.print(f"[dim]ui_monitor = {config['ui']['monitor']!r}[/dim]")

                if config["ui"]["monitor"]:
                    while True:
                        new_ui_refresh_delay: float = TimeIntervalPrompt.ask(
                            "refresh rate of the monitor specified as the delay in seconds",
                            default=config["ui"]["refresh_delay"],
                        )
                        if new_ui_refresh_delay >= 0.1:
                            break
                        console.print("please enter a delay of at least 0.1s")
                    config["ui"]["refresh_delay"] = new_ui_refresh_delay
                    console.print(f"[dim]refresh_delay = {config['ui']['refresh_delay']!r}s[/dim]")

                new_log_level: LogLevel = LogLevelPrompt.ask(
                    "log_level",
                    choices=list(str(p) for p in LogLevel if p > 0),
                    default=config["ui"]["log_level"],
                )
                config["ui"]["log_level"] = new_log_level
                console.print(f"[dim]log_level = {config['ui']['log_level']!r}[/dim]")

                if ((raw_path := config["run"].get("raw_path")) is not None) or (
                    Confirm.ask("Store the raw data at a separate location?", default=False)
                ):
                    if raw_path is None:
                        raw_path = Prompt.ask("New path for raw data")
                        if not raw_path.endswith("/" + config.path.name):  # type: ignore[union-attr]
                            raw_path = raw_path + "/" + config.path.name  # type: ignore[union-attr]
                    else:
                        console.print(f"current raw data path: [italic]{raw_path}[/italic]")
                        if Confirm.ask("Do you want to change the raw data path?", default=False):
                            sys.exit("Changing raw path through the workflow is not supported yet.")
                    raw_path = Path(raw_path)
                    new_raw_path: Path = Path(
                        Prompt.ask("Path for raw data", default=str(raw_path.absolute()))
                    )
                    if not new_raw_path.exists():
                        new_raw_path.mkdir(parents=True, exist_ok=True)
                    config["run"]["raw_path"] = str(new_raw_path.absolute())
                    console.print(f"[dim]raw_path = {config['run']['raw_path']!r}[/dim]")

                console.print(
                    "[dim]more advanced settings in config.json "
                    + "(consult documentation in src/dokan/config.py)[/dim]"
                )

                # > config with flags skip the default config options
                config.write()
                return

            # > merge settings
            if args.merge:
                # @todo if settings are changed, trigger a full re-merge?
                # do by updating DB to re-set the merged counter to 0?
                while True:
                    new_trim_threshold: float = FloatPrompt.ask(
                        "trim threshold", default=config["merge"]["trim_threshold"]
                    )
                    if new_trim_threshold > 0.0:
                        break
                    console.print("please enter a positive value")
                config["merge"]["trim_threshold"] = new_trim_threshold
                console.print(f"[dim]trim_threshold = {config['merge']['trim_threshold']!r}[/dim]")

                while True:
                    new_trim_max_fraction: float = FloatPrompt.ask(
                        "trim max fraction", default=config["merge"]["trim_max_fraction"]
                    )
                    if new_trim_max_fraction > 0.0 and new_trim_max_fraction < 1.0:
                        break
                    console.print("please enter a value between 0 and 1")
                config["merge"]["trim_max_fraction"] = new_trim_max_fraction
                console.print(f"[dim]trim_max_fraction = {config['merge']['trim_max_fraction']!r}[/dim]")

                while True:
                    new_k_scan_nsteps: int = IntPrompt.ask(
                        "k-scan nsteps", default=config["merge"]["k_scan_nsteps"]
                    )
                    if new_k_scan_nsteps > 0:
                        break
                    console.print("please enter a positive value")
                config["merge"]["k_scan_nsteps"] = new_k_scan_nsteps
                console.print(f"[dim]k_scan_nsteps = {config['merge']['k_scan_nsteps']!r}[/dim]")

                while True:
                    new_k_scan_maxdev_steps: float = FloatPrompt.ask(
                        "k-scan maxdev steps", default=config["merge"]["k_scan_maxdev_steps"]
                    )
                    if new_k_scan_maxdev_steps > 0.0:
                        break
                    console.print("please enter a positive value")
                config["merge"]["k_scan_maxdev_steps"] = new_k_scan_maxdev_steps
                console.print(f"[dim]k_scan_maxdev_steps = {config['merge']['k_scan_maxdev_steps']!r}[/dim]")

                # > config with flags skip the default config options
                config.write()
                return

            # > restore default setting from config.json shipped with dokan
            if args.restore_defaults:
                # > recursive function to traverse full config tree
                def restore(cfg, parents: list | None = None) -> None:
                    if parents is None:
                        parents = []
                    for k, v in cfg.items():
                        # > some settings we don't want to overwrite
                        if k in [
                            "policy",
                            "order",
                            "target_rel_acc",
                            "job_max_runtime",
                            "jobs_max_total",
                            "jobs_max_concurrent",
                        ]:
                            continue
                        level = [*parents, k] if parents else [k]
                        if isinstance(v, dict):
                            restore(v, level)
                        else:
                            default_val = v
                            current_ref = config
                            for p_level in level[:-1]:
                                current_ref = current_ref[p_level]
                            current_val = current_ref[level[-1]]
                            if default_val != current_val and Confirm.ask(
                                f"restore default value for {'.'.join(level)}? "
                                + f"[dim](default: {default_val!r}, current: {current_val!r})[/dim]",
                                default=True,
                            ):
                                current_ref[level[-1]] = default_val

                default_config: Config = Config(default_ok=True)
                restore(default_config)
                config.write()
                return

        console.print(
            f"setting default values for the run configuration at [italic]{config.path.absolute()!s}[/italic]"  # type: ignore[union-attr]
        )
        console.print(
            'these defaults can be reconfigured later with the [italic]"config"[/italic] subcommand'
        )
        console.print(
            "consult the subcommand help `submit --help` how these settings "
            + "can be overridden for each submission"
        )

        new_policy: ExecutionPolicy = ExecutionPolicyPrompt.ask(
            "policy",
            choices=list(str(p) for p in ExecutionPolicy),
            default=config["exe"]["policy"],
        )
        config["exe"]["policy"] = new_policy
        console.print(f"[dim]policy = {config['exe']['policy']!r}[/dim]")

        new_order: Order = OrderPrompt.ask(
            "order", choices=list(str(o) for o in Order), default=config["run"]["order"]
        )
        config["run"]["order"] = new_order
        console.print(f"[dim]order = {config['run']['order']!r}[/dim]")

        while True:
            new_target_rel_acc: float = FloatPrompt.ask(
                "target relative accuracy", default=config["run"]["target_rel_acc"]
            )
            if new_target_rel_acc > 0.0:
                break
            console.print("please enter a positive value")
        config["run"]["target_rel_acc"] = new_target_rel_acc
        console.print(f"[dim]target_rel_acc = {config['run']['target_rel_acc']!r}[/dim]")

        while True:
            new_job_max_runtime: float = TimeIntervalPrompt.ask(
                'maximum runtime for individual jobs with optional units {s[default],m,h,d,w} e.g. "1h 10m"',
                default=config["run"]["job_max_runtime"],
            )
            if new_job_max_runtime > 0.0:
                break
            console.print("please enter a positive value")
        config["run"]["job_max_runtime"] = new_job_max_runtime
        console.print(f"[dim]job_max_runtime = {config['run']['job_max_runtime']!r}s[/dim]")

        new_job_fill_max_runtime: bool = Confirm.ask(
            "attempt to exhaust the maximum runtime for each job?",
            default=config["run"]["job_fill_max_runtime"],
        )
        config["run"]["job_fill_max_runtime"] = new_job_fill_max_runtime
        console.print(f"[dim]job_fill_max_runtime = {config['run']['job_fill_max_runtime']!r}[/dim]")

        while True:
            new_jobs_max_total: int = IntPrompt.ask(
                "maximum number of jobs", default=config["run"]["jobs_max_total"]
            )
            if new_jobs_max_total >= 0:
                break
            console.print("please enter a non-negative value")
        config["run"]["jobs_max_total"] = new_jobs_max_total
        console.print(f"[dim]jobs_max_total = {config['run']['jobs_max_total']!r}[/dim]")

        max_concurrent_msg: str
        max_concurrent_def: int
        if config["exe"]["policy"] == ExecutionPolicy.LOCAL:
            max_concurrent_msg = f"maximum number of concurrent jobs [CPU count: {cpu_count}]"
            max_concurrent_def = min(cpu_count, config["run"]["jobs_max_concurrent"])
        else:
            max_concurrent_msg = "maximum number of concurrent jobs"
            max_concurrent_def = config["run"]["jobs_max_concurrent"]
        while True:
            new_jobs_max_concurrent: int = IntPrompt.ask(max_concurrent_msg, default=max_concurrent_def)
            if new_jobs_max_concurrent > 0:
                break
            console.print("please enter a positive value")
        config["run"]["jobs_max_concurrent"] = new_jobs_max_concurrent
        console.print(f"[dim]jobs_max_concurrent = {config['run']['jobs_max_concurrent']!r}[/dim]")

        # @todo policy settings

        # > common cluster settings
        _configure_cluster_settings(config, console)

        # > executor templates
        _configure_exe_template(config, console)
        if config["exe"]["policy"] == ExecutionPolicy.HYPERQUEUE:
            _configure_hq(config, console)

        config.write()

    # >-----
    # > common settings & DBInit task
    channels: dict
    select_channels: list = []
    skip_channels: list = []
    db_init: DBInit | None = None
    nactive_part: int = -1
    nactive_job: int = -1
    nfailed_job: int = -1

    if args.action in ["submit", "doctor", "finalize"]:
        config = _load_config(args.run_path)
        channels = config["process"].pop("channels")

        # > CLI overrides: persistent overwrite --> config
        if nnlojet_exe is not None:
            config["exe"]["path"] = nnlojet_exe
        match args.action:
            case "submit":
                if args.policy is not None:
                    config["exe"]["policy"] = args.policy
                if args.order is not None:
                    config["run"]["order"] = args.order
                if args.target_rel_acc is not None:
                    config["run"]["target_rel_acc"] = args.target_rel_acc
                if args.job_max_runtime is not None:
                    config["run"]["job_max_runtime"] = args.job_max_runtime
                if args.jobs_max_total is not None:
                    config["run"]["jobs_max_total"] = args.jobs_max_total
                if args.jobs_max_concurrent is not None:
                    config["run"]["jobs_max_concurrent"] = args.jobs_max_concurrent
                if args.seed_offset is not None:
                    config["run"]["seed_offset"] = args.seed_offset
                if args.warmup is False:
                    # > `--no-warmup`: accept existing grids, skip the warmup QC
                    # > for this submission (not persisted)
                    config["warmup"]["skip_qc"] = True
                if args.live_monitor is not None:
                    config["ui"]["monitor"] = args.live_monitor
                if args.log_level is not None:
                    config["ui"]["log_level"] = args.log_level
                if args.channels is not None:
                    for ch in args.channels:
                        if matches := [
                            key
                            for key in channels
                            if key.upper() == ch.upper() or key.upper().startswith(ch.upper() + "_")
                        ]:
                            select_channels.extend(matches)
                        else:
                            console.print(f" > --channels:  channel {ch!r} did not match, skipping")
                    if not select_channels:
                        console.print(f'no channels selected with "{args.channels}", exiting')
                        sys.exit(0)
                if args.skip_channels is not None:
                    for ch in args.skip_channels:
                        if matches := [
                            key
                            for key in channels
                            if key.upper() == ch.upper() or key.upper().startswith(ch.upper() + "_")
                        ]:
                            skip_channels.extend(matches)
                        else:
                            console.print(f" > --skip-channels:  channel {ch!r} did not match, skipping")
                # > fail early instead of in every executor batch (CLI overrides are not persisted)
                if missing := config.missing_policy_settings():
                    sys.exit(
                        f"policy {str(config['exe']['policy']).lower()} is not configured for this run, "
                        + f"missing: {', '.join(missing)}\n"
                        + f'set it up with "nnlojet-run config {args.run_path}" first'
                    )
                if (warmup_exe := config["exe"].get("warmup_path")) and not os.access(warmup_exe, os.X_OK):
                    sys.exit(f"invalid executable for warmup runs: {warmup_exe}")
                exe_cls = Executor.get_cls(config["exe"]["policy"])
                if exe_cls.template_fields:
                    policy_name: str = str(config["exe"]["policy"]).lower()
                    template: str = config["exe"]["policy_settings"][f"{policy_name}_template"]
                    try:
                        exe_cls.check_template(config.path / template)  # type: ignore[operator]
                    except ValueError as exc:
                        sys.exit(f"{policy_name} template {template}: {exc}")
                if config["exe"]["policy"] == ExecutionPolicy.HYPERQUEUE:
                    if shutil.which("hq") is None:
                        sys.exit("hyperqueue: the hq command is not in PATH")
                    _, node_time = hq_server.parse_template(config.path / template)  # type: ignore[operator]
                    # > a node has less than its full time left once its hq worker has started
                    if config["run"]["job_max_runtime"] > node_time - HQ_NODE_TIME_MARGIN:
                        sys.exit(
                            f"hyperqueue: job_max_runtime ({config['run']['job_max_runtime']}s) must be "
                            + f"at least {HQ_NODE_TIME_MARGIN // 60} minutes shorter than the time limit "
                            + f"of a node ({node_time}s, --time in {template}): otherwise no run could start"
                        )
            case "doctor":
                # > no monitor needed for doctor
                config["ui"]["monitor"] = False
            case "finalize":
                # > merge settings
                if args.trim_threshold is not None:
                    config["merge"]["trim_threshold"] = args.trim_threshold
                if args.trim_max_fraction is not None:
                    config["merge"]["trim_max_fraction"] = args.trim_max_fraction
                if args.k_scan_nsteps is not None:
                    config["merge"]["k_scan_nsteps"] = args.k_scan_nsteps
                if args.k_scan_maxdev_steps is not None:
                    config["merge"]["k_scan_maxdev_steps"] = args.k_scan_maxdev_steps
                # > no monitor needed for finalize
                config["ui"]["monitor"] = False
                console.print(config["merge"])

        # > create the master Init task that also defines the `run_tag` for this execution round
        sav_monitor: bool = config["ui"]["monitor"]
        config["ui"]["monitor"] = False
        db_init = DBInit(
            config=config,  # override in "submit" action with `config`
            channels=channels,
            select_channels=select_channels,
            skip_channels=skip_channels,
            run_tag=time.time(),
            order=config["run"]["order"],
        )
        config["ui"]["monitor"] = sav_monitor

        # > make sure that the DB is initialised
        luigi_result = luigi.build(
            [db_init],
            worker_scheduler_factory=WorkerSchedulerFactory(),
            detailed_summary=True,
            workers=1,
            local_scheduler=True,
            log_level="WARNING",
        )  # 'WARNING', 'INFO', 'DEBUG''
        if not luigi_result:
            sys.exit("DBInit failed")

        # > clear any old logs as well as jobs that were not assigned a run path
        with db_init.session as session:
            # > clear log(?), indicate new submission
            last_log = session.scalars(select(Log).order_by(Log.id.desc())).first()
            if last_log:
                console.print(f"last log: {last_log!r}")
                if last_log.level in [LogLevel.SIG_COMP, LogLevel.SIG_SUB] or Confirm.ask(
                    "clear log?", default=True
                ):
                    for log in session.scalars(select(Log)):
                        session.delete(log)
                    db_init._safe_commit(session)
            db_init._logger(session, args.action, level=LogLevel.SIG_SUB)
            # > clear pre-dispatched jobs
            console.print("purge all jobs that never started...")
            for job in session.scalars(select(Job)):
                if job.rel_path is None:
                    # > jobs that were not assigned a run path can be safely removed
                    # > should be jobs in the `QUEUED` status
                    console.print(f" > {job!r}")
                    assert job.status in [JobStatus.QUEUED, JobStatus.DISPATCHED, JobStatus.FAILED]
                    session.delete(job)
            db_init._safe_commit(session)

        # > do a passive `DBRessurect` on active/failed jobs to update the DB according to the file system
        # > we include FAILED, because resurecction will also update FAILED jobs if data is found on disk
        # > we only need a list of run paths and DBResurrect does the rest
        recover_jobs: dict = {}
        with db_init.session as session:
            for job in session.scalars(
                select(Job).where(Job.status.in_([*JobStatus.active_list(), JobStatus.FAILED]))
            ):
                if job.rel_path is None:
                    console.print(f" > active w/o path?! {job!r}")
                    continue
                recover_jobs[job.id] = job.to_dict()  # save original state for recovery
                job.status = JobStatus.RECOVER  # mark for recovery
            db_init._safe_commit(session)
        # > launch resurrection jobs
        # > (the way we construct it, guanranteed that `recover_jobs` not empty <=> passive mode)
        luigi_result = luigi.build(
            [
                db_init.clone(
                    DBResurrect,
                    rel_path=rp,
                    recover_jobs={k: v for k, v in recover_jobs.items() if v.get("rel_path") == rp},
                )
                for rp in {jd["rel_path"] for jd in recover_jobs.values()}
            ],
            worker_scheduler_factory=WorkerSchedulerFactory(),
            detailed_summary=True,
            workers=1,
            local_scheduler=True,
            log_level="WARNING",
        )  # 'WARNING', 'INFO', 'DEBUG''
        if not luigi_result:
            sys.exit("DBResurrect failed")

        # > clean up failed jobs
        failed_jobs: dict = {}
        with db_init.session as session:
            for job in session.scalars(select(Job).where(Job.status.in_([JobStatus.FAILED]))):
                if job.rel_path is None:
                    console.print(f" > failed w/o path?! {job!r}")
                    continue
                failed_jobs[job.id] = job.to_dict()  # store full job entry
        if failed_jobs:
            console.print(f"there are {len(failed_jobs)} [bold][red]FAILED[/red][/bold] jobs in the database")
            if Confirm.ask("remove them from the database?", default=True):
                # > launch job deletion tasks
                luigi_result = luigi.build(
                    [db_init.clone(DBRemoveJob, job_id=job_id) for job_id in failed_jobs],
                    worker_scheduler_factory=WorkerSchedulerFactory(),
                    detailed_summary=True,
                    workers=1,
                    local_scheduler=True,
                    log_level="WARNING",
                )  # 'WARNING', 'INFO', 'DEBUG''
                if not luigi_result:
                    sys.exit("DBRemoveJob failed")

        # > collect job statistics
        with db_init.session as session:
            nactive_part = session.scalar(select(func.count(Part.id)).where(Part.active.is_(True))) or 0
            nactive_job = (
                session.scalar(select(func.count(Job.id)).where(Job.status.in_(JobStatus.active_list()))) or 0
            )
            nfailed_job = (
                session.scalar(select(func.count(Job.id)).where(Job.status.in_([JobStatus.FAILED]))) or 0
            )
        console.print(f"active parts: {nactive_part}")
        if nactive_part == 0:
            console.print("[red]calculation has no active part?![/red]")
            sys.exit(0)
        console.print(f"active jobs: {nactive_job}")
        console.print(f"failed jobs: {nfailed_job}")

    # sys.exit(0)

    # >-----
    if args.action == "submit":
        if db_init is None:
            raise ValueError("DBInit is not initialized")

        # > resurrect active jobs that did not terminate properly in a past run
        resurrect_jobs: dict = {}
        with db_init.session as session:
            for job in session.scalars(select(Job).where(Job.status.in_(JobStatus.active_list()))):
                if job.rel_path is None:
                    console.print(f" > active w/o path?! {job!r}")
                    continue
                resurrect_jobs[job.id] = job.to_dict()  # store full job entry
        if resurrect_jobs:
            console.print(
                f"there are {len(resurrect_jobs)} [bold][green]ACTIVE[/green][/bold] jobs in the database"
            )
            if Confirm.ask("attempt to recover/restart them?", default=True):
                # > hq runs are tracked through the run's hq server, which only a hyperqueue submit starts
                hq: ExecutionPolicy = ExecutionPolicy.HYPERQUEUE
                hq_jobs: bool = any(job["policy"] == hq for job in resurrect_jobs.values())
                if hq_jobs and config["exe"]["policy"] != hq:
                    sys.exit("active hyperqueue jobs can only be recovered with --policy hyperqueue")
            elif Confirm.ask("remove them from the database?", default=False):
                # > launch job deletion tasks
                luigi_result = luigi.build(
                    [db_init.clone(DBRemoveJob, job_id=job_id) for job_id in resurrect_jobs],
                    worker_scheduler_factory=WorkerSchedulerFactory(),
                    detailed_summary=True,
                    workers=1,
                    local_scheduler=True,
                    log_level="WARNING",
                )  # 'WARNING', 'INFO', 'DEBUG''
                if not luigi_result:
                    sys.exit("DBRemoveJob failed")
                resurrect_jobs = {}
            else:
                # > leaving ACTIVE jobs untouched would stall dispatch & merge on them
                sys.exit("cannot submit with unresolved ACTIVE jobs: recover or remove them")

        # > explicit warmup skip: `--no-warmup` set `warmup.skip_qc`
        if args.warmup is False:
            console.print("skip warmup QC (--no-warmup): accept existing grids")
            with db_init.session as session:
                parts_with_warmup: set[int] = set(
                    session.scalars(
                        select(Job.part_id)
                        .where(Job.mode == ExecutionMode.WARMUP)
                        .where(Job.status.in_(JobStatus.success_list()))
                        .distinct()
                    )
                )
                missing_warmup: list[str] = [
                    pt.name
                    for pt in session.scalars(select(Part).where(Part.active.is_(True)))
                    if pt.id not in parts_with_warmup
                ]
            if missing_warmup:
                console.print(
                    " > no successful warmup yet (one warmup step will still run): "
                    + ", ".join(missing_warmup)
                )

        # > explicit warmup restart: re-open the warmup phase for parts
        # > whose QC criteria fail under the current configuration.
        if args.warmup:
            with db_init.session as session:
                seed_parts: list[tuple[int, str]] = [
                    (pt.id, pt.name) for pt in session.scalars(select(Part).where(Part.active.is_(True)))
                ]
            console.print("re-open warmup phase (--warmup)...")
            for part_id, part_name in seed_parts:
                preprod = cast(PreProduction, db_init.clone(PreProduction, config=config, part_id=part_id))
                outcome = preprod.seed_warmup_restart()
                if isinstance(outcome, WarmupRestartSeeded):
                    console.print(f" > {part_name}: warmup re-opened [dim](job_id = {outcome.job.id})[/dim]")
                elif isinstance(outcome, WarmupRestartPending):
                    console.print(
                        f" > {part_name}: warmup already pending" + f" [dim](job_id = {outcome.job.id})[/dim]"
                    )
                else:
                    console.print(
                        f" > {part_name}: QC already satisfied [dim]({outcome.flags})[/dim] —"
                        + " adjust the warmup config to extend the warmup"
                    )

        # > determine resources and dynamic job settings
        jobs_max: int = min(config["run"]["jobs_max_concurrent"], config["run"]["jobs_max_total"])
        # > a resurrected cluster batch claims `jobs_concurrent == njobs` for its
        # > *entire* original batch (the executor sizes itself from
        # > `len(ExeData["jobs"])`, including batch members that already
        # > terminated); a pool smaller than that can never schedule it and the
        # > workflow hangs -> grow the pool to fit (recovery deliberately takes
        # > precedence over the configured `jobs_max_concurrent` cap)
        jobs_concurrent: int = jobs_max
        if resurrect_jobs:
            max_resurrect_batch = _max_resurrect_batch_size(Path(config["run"]["path"]), resurrect_jobs)
            if max_resurrect_batch > jobs_max:
                console.print(
                    f"[yellow]resurrected batch of {max_resurrect_batch} jobs "
                    + f"exceeds the concurrency limit {jobs_max}: "
                    + "expanding the pool for this submission[/yellow]"
                )
                jobs_concurrent = max_resurrect_batch
        console.print(f"# CPU cores: {cpu_count}")
        local_ncores: int = jobs_max + 1 if config["exe"]["policy"] == ExecutionPolicy.LOCAL else cpu_count
        # > CLI override
        if args.local_cores is not None:
            local_ncores = max(2, args.local_cores)

        nworkers: int = max(cpu_count, nactive_part) + 1
        config["run"]["jobs_batch_size"] = submission_batch_size(config, nactive_part)

        console.print(f"# workers: {nworkers}")
        console.print(f"# batch size: {config['run']['jobs_batch_size']}")

        # > increase limit on #files to accommodate potentially large #workers we spawn
        try:
            resource.setrlimit(resource.RLIMIT_NOFILE, (10 * nworkers, resource.RLIM_INFINITY))
        except ValueError as err:
            console.print(f"failed to increase RLIMIT_NOFILE: {err}")

        # > HyperQueue: start or reuse the run's hq server and its node queue
        if config["exe"]["policy"] == ExecutionPolicy.HYPERQUEUE:
            hq_dir: Path = hq_server.server_dir(config.path)  # type: ignore[arg-type]
            # > all hq calls (also in the executors) reach the run's server
            os.environ["HQ_SERVER_DIR"] = str(hq_dir.absolute())
            hq_template: Path = config.path / config["exe"]["policy_settings"]["hyperqueue_template"]  # type: ignore[operator]
            sbatch_args, node_time = hq_server.parse_template(hq_template)
            try:
                started: bool = hq_server.start(config.path)  # type: ignore[arg-type]
                differ: bool = hq_server.add_queue(
                    sbatch_args, node_time, config["exe"]["policy_settings"]["hyperqueue_max_nodes"]
                )
            except RuntimeError as exc:
                sys.exit(f"hyperqueue: {exc}")
            console.print(f"hq server {'started' if started else 'running'} in {hq_dir}")
            if differ:
                console.print(
                    "[yellow]the hq node queue keeps its old settings: "
                    + "stop the hq server (see below) and submit again to use the current ones[/yellow]"
                )
            console.print(
                "it keeps running when dokan stops and stops when the calculation is done; "
                + f"to stop it and release all nodes: HQ_SERVER_DIR={hq_dir.absolute()} hq server stop"
            )

        # > actually submit the root task to run NNLOJET and spawn the monitor
        # > pass config since it changed w.r.t. db_init
        luigi_result = luigi.build(
            [
                db_init.clone(Entry, config=config, resurrect_jobs=resurrect_jobs),
                db_init.clone(Monitor, config=config),
            ],
            worker_scheduler_factory=WorkerSchedulerFactory(
                # @todo properly set resources according to config
                resources={
                    "local_ncores": local_ncores,
                    "jobs_concurrent": jobs_concurrent,
                    "DBTask": nactive_part + 2,
                    "DBDispatch": 1,
                },
                cache_task_completion=False,  # needed for MergePart
                check_complete_on_run=False,
                check_unfulfilled_deps=True,
                wait_interval=0.1,
            ),
            detailed_summary=True,
            workers=nworkers,
            local_scheduler=True,
            log_level="WARNING",
        )  # 'WARNING', 'INFO', 'DEBUG''
        if not getattr(luigi_result, "scheduling_succeeded", True):
            console.print(luigi_result.summary_text)  # type: ignore[union-attr]

        # > HyperQueue: release the nodes once the calculation is done
        if config["exe"]["policy"] == ExecutionPolicy.HYPERQUEUE:
            if db_init.clone(Entry, config=config, resurrect_jobs=resurrect_jobs).complete():
                try:
                    hq_server.stop(config.path)  # type: ignore[arg-type]
                    console.print("hq server stopped, all nodes released")
                except RuntimeError as exc:
                    console.print(f"[red]{exc}[/red]")
            else:
                console.print(
                    "calculation not done: the hq server keeps running; to stop it: "
                    + f"HQ_SERVER_DIR={hq_dir.absolute()} hq server stop"
                )

        # console.print("\n" + luigi_result.one_line_summary)
        # console.print(luigi_result.status)
        # console.print(luigi_result.summary_text)

    # >-----
    if args.action == "doctor":
        if db_init is None:
            raise ValueError("DBInit is not initialized")

        # > CLI overrides
        scan_dir: bool = args.scan_dir if args.scan_dir is not None else False

        raw_dir: Path = db_init._local("raw")
        exe_dir_pat = re.compile(r"^s\d+(?:-\d+)?$")
        rel_paths_disk: set[str] = set()
        for dirpath, dirnames, _filenames in os.walk(raw_dir):
            for d in dirnames:
                if exe_dir_pat.fullmatch(d):
                    full_path: Path = Path(dirpath) / d
                    rel_path: str = str(full_path.relative_to(db_init._local()))
                    if full_path.is_dir() and not any(full_path.iterdir()):
                        console.print(f"delete empty directory: {rel_path}")
                        full_path.rmdir()
                        continue
                    rel_paths_disk.add(rel_path)

        # > populate jobs and deal with unknown paths
        rel_paths_db: set[str] = set()
        rel_paths_db_missing: set[str] = set()
        with db_init.session as session:
            for job in session.scalars(select(Job).where(Job.rel_path.is_not(None)).order_by(Job.rel_path)):
                if (
                    job.rel_path is None
                    or job.rel_path in rel_paths_db
                    or job.rel_path in rel_paths_db_missing
                ):
                    continue
                if job.rel_path in rel_paths_disk:
                    rel_paths_db.add(job.rel_path)
                else:
                    rel_paths_db_missing.add(job.rel_path)

            # > clean up jobs with paths that do not exist on disk
            if rel_paths_db_missing:
                console.print(
                    f"there are {len(rel_paths_db_missing)} paths in the database that do not exist on disk:"
                )
                for rp in rel_paths_db_missing:
                    console.print(f" > {rp}")
                if Confirm.ask("remove jobs with these paths from the database?", default=True):
                    for rp in rel_paths_db_missing:
                        for job in session.scalars(select(Job).where(Job.rel_path == rp)):
                            console.print(f" > removing {job!r}")
                            session.delete(job)
                    db_init._safe_commit(session)

        # > helper to split up paths in batches
        def pop_batch(items: set, batch_size: int):
            assert batch_size > 0
            while items:
                yield {items.pop() for _ in range(min(batch_size, len(items)))}

        # > process jobs in batches
        # @todo allow `-j` flag for user to pick?
        luigi_result = luigi.build(
            [
                db_init.clone(DBDoctor, rel_paths=list(chunk_jobs), scan_dir=scan_dir)
                for chunk_jobs in pop_batch(
                    rel_paths_disk, len(rel_paths_disk) // min(cpu_count, nactive_part) + 1
                )
            ],
            worker_scheduler_factory=WorkerSchedulerFactory(
                resources={
                    "local_ncores": cpu_count,
                    "DBTask": min(cpu_count, nactive_part) + 1,
                }
            ),
            detailed_summary=True,
            workers=cpu_count + 1,
            local_scheduler=True,
            log_level="WARNING",
        )  # 'WARNING', 'INFO', 'DEBUG''
        if not luigi_result:
            sys.exit("DBDoctor failed")

    # >-----
    if args.action == "finalize":
        if db_init is None:
            raise ValueError("DBInit is not initialized")

        # > CLI overrides
        skip_grids: bool = args.skip_grids if args.skip_grids is not None else False
        local_ncores: int = max(2, args.local_cores) if args.local_cores is not None else cpu_count

        if args.reset:
            result_dir: Path = db_init._local("result")
            if result_dir.exists() and Confirm.ask(
                f"[red]reset[/red] confirm deletion of: [italic]{result_dir}[/italic]", default=True
            ):
                shutil.rmtree(result_dir)
            with db_init.session as session:
                for part in session.scalars(select(Part)):
                    part.timestamp = 0.0
                    part.Ttot = 0.0
                    part.ntot = 0
                    part.result = 0.0
                    part.error = float("inf")
                for job in session.scalars(select(Job)):
                    if job.status == JobStatus.MERGED:
                        job.status = JobStatus.DONE
                db_init._safe_commit(session)
            sys.exit(0)

        # > launch the finalization task
        mrg_final = MergeFinal(
            reset_tag=time.time(),
            config=config,
            run_tag=time.time(),
            grids=(not skip_grids),
        )
        with mrg_final.session as session:
            mrg_final._logger(session, "finalize", level=LogLevel.SIG_FINI)

        luigi_result = luigi.build(
            [mrg_final],
            worker_scheduler_factory=WorkerSchedulerFactory(
                resources={
                    # @todo allow `-j` flag for user to pick?
                    "local_ncores": local_ncores,
                    "DBTask": cpu_count + 1,
                },
                cache_task_completion=False,
                check_complete_on_run=False,
                check_unfulfilled_deps=True,
                wait_interval=0.1,
            ),
            detailed_summary=True,
            workers=local_ncores + 1,
            local_scheduler=True,
            log_level="WARNING",
        )  # 'WARNING', 'INFO', 'DEBUG''
        if not luigi_result:
            sys.exit("Final failed")


if __name__ == "__main__":
    main()
