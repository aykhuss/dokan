"""HyperQueue

implementation of the backend for ExecutionPolicy.HYPERQUEUE

A batch is one HyperQueue (hq) job whose tasks are the NNLOJET runs, with the
seeds as task IDs. The `hq` command reaches the run's hq server through
`HQ_SERVER_DIR` (see `server.py`).
"""

import json
import string
import subprocess
import time
from pathlib import Path
from typing import NamedTuple

from ..._types import GenericPath
from ...db._loglevel import LogLevel
from .._executor import Executor
from . import server


class HyperQueueTemplateFields(NamedTuple):
    """`${name}` placeholders available in a HyperQueue task template."""

    exe: str
    job_path: str
    ncores: int
    input_files: str


class HyperQueueExec(Executor):
    template_fields = HyperQueueTemplateFields._fields
    _file_sh: str = "job.sh"

    @property
    def resources(self):  # type: ignore
        return {"jobs_concurrent": self.njobs}

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.hq_template: Path = Path(
            self.exe_data["policy_settings"].get("hyperqueue_template", self.templates()[0])
        )
        self.file_sh: Path = self.exe_data.path / self._file_sh
        self.njobs: int = len(self.exe_data["jobs"])
        self.nactive: int = self.njobs  # decrements as hq tasks complete

    @staticmethod
    def templates() -> list[GenericPath]:
        return [Path(__file__).parent.resolve() / "hyperqueue.template"]

    @classmethod
    def check_template(cls, path: GenericPath) -> None:
        """Raise ValueError if the template would not render or has unusable `#SBATCH` lines."""
        super().check_template(path)
        server.parse_template(path)

    @staticmethod
    def _active_count(stdout: str) -> int | None:
        """Count waiting and running tasks in `hq --output-mode=json job info` output.

        An empty list means hq does not know the job (e.g. it finished before an hq
        server restart, which drops finished jobs): 0. Returns None for output that
        cannot be parsed.
        """
        try:
            jobs = json.loads(stdout)
            if not isinstance(jobs, list):
                return None
            if not jobs:
                return 0
            stats: dict = jobs[0]["info"]["task_stats"]
            return int(stats["waiting"]) + int(stats["running"])
        except (ValueError, KeyError, TypeError, IndexError):
            return None

    def _decrease_active_resources(self, n_active: int) -> None:
        """Release Luigi resources for tasks that hq no longer reports as active."""
        n_completed = self.nactive - n_active
        if n_completed > 0:
            self.decrease_running_resources({"jobs_concurrent": n_completed})  # type: ignore[attr-defined]
            self.nactive = n_active

    def exe(self):
        settings: dict = self.exe_data["policy_settings"]

        # > recovery mode
        if settings.get("hyperqueue_id", 0) > 0:
            self._track_job()
            return

        # > populate the task template file
        fields = HyperQueueTemplateFields(
            exe=self.exe_data["exe"],
            job_path=str(self.exe_data.path.absolute()),
            ncores=settings.get("hyperqueue_ncores", 1),
            input_files=", ".join(self.exe_data["input_files"]),
        )
        with open(self.hq_template) as t, open(self.file_sh, "w") as f:
            f.write(string.Template(t.read()).substitute(fields._asdict()))

        # > tasks only start on workers with at least `max_runtime` left and stop after `max_runtime`
        hq_submit_cmd: list[str] = [
            "hq",
            "--output-mode=quiet",
            "submit",
            "--name=" + "/".join(self.exe_data.path.parts[-3:]),
            "--array=" + ",".join(str(job["seed"]) for job in self.exe_data["jobs"].values()),
            f"--cpus={fields.ncores}",
            f"--time-request={int(settings['max_runtime'])}s",
            f"--time-limit={int(settings['max_runtime'])}s",
            f"--cwd={fields.job_path}",
            "--stdout=%{CWD}/job.s%{TASK_ID}.out",
            "--stderr=%{CWD}/job.s%{TASK_ID}.err",
            "bash",
            str(self.file_sh.absolute()),
        ]

        hq_id: int = -1  # init failed state
        for _ in range(settings["hyperqueue_nretry"]):
            hq_submit = subprocess.run(hq_submit_cmd, capture_output=True, text=True)
            if hq_submit.returncode == 0 and hq_submit.stdout.strip().isdigit():
                hq_id = int(hq_submit.stdout.strip())
                settings["hyperqueue_id"] = hq_id
                self.exe_data.write()
                break
            self._logger(
                f"HyperQueueExec failed to submit job {self.exe_data.path}:\n"
                + f"{hq_submit.stdout}\n"
                + f"{hq_submit.stderr}",
                LogLevel.INFO,
            )
            time.sleep(settings["hyperqueue_retry_delay"])

        if hq_id < 0:
            self._logger(f"HyperQueueExec failed to submit job {self.exe_data.path}", LogLevel.WARN)
            return  # failed job

        self._track_job()

    def _track_job(self):
        settings: dict = self.exe_data["policy_settings"]
        hq_id: int = settings["hyperqueue_id"]
        poll_time: float = settings["hyperqueue_poll_time"]
        nretry: int = max(1, int(settings["hyperqueue_nretry"]))
        retry_delay: float = settings["hyperqueue_retry_delay"]

        while True:
            time.sleep(poll_time)

            for iretry in range(nretry):
                # > an unknown job id prints an empty list: parse stdout regardless of the exit code
                hq_info = subprocess.run(
                    ["hq", "--output-mode=json", "job", "info", str(hq_id)],
                    capture_output=True,
                    text=True,
                )
                n_active = self._active_count(hq_info.stdout)
                if n_active is not None:
                    self._decrease_active_resources(n_active)
                    if n_active == 0:
                        return  # all tasks terminated: output scanning decides per job
                    break

                detail = f"hq stdout:\n{hq_info.stdout}\nhq stderr:\n{hq_info.stderr}"
                if iretry + 1 >= nretry:
                    # > give up tracking: release resources, output scanning decides per job
                    self._logger(
                        "HyperQueueExec failed to determine job status, giving up tracking"
                        + f" [dim](hq_id={hq_id}, attempts={nretry})[/dim]:\n"
                        + detail,
                        LogLevel.WARN,
                    )
                    self._decrease_active_resources(0)
                    return
                self._logger(
                    f"HyperQueueExec failed to query job [dim](hq_id={hq_id})[/dim]:\n" + detail,
                    LogLevel.INFO,
                )
                time.sleep(retry_delay * 1.5**iretry)  # exponential backoff
