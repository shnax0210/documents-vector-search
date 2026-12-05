import codecs
import itertools
import subprocess
import threading
from abc import ABC, abstractmethod
from datetime import datetime, timezone
from typing import Callable


class JobAlreadyRunningError(Exception):
    pass


class BaseJobRunner(ABC):
    @abstractmethod
    def start(self, operation_name: str, argv: list[str], env: dict[str, str]) -> dict: ...

    @abstractmethod
    def list_jobs(self) -> list[dict]: ...

    @abstractmethod
    def get_job(self, job_id: str) -> dict | None: ...

    @abstractmethod
    def cancel(self, job_id: str) -> dict | None: ...


class JobRunner(BaseJobRunner):
    def __init__(self, command_prefix: list[str], cwd: str, on_finish: Callable[[dict], None]):
        self.__command_prefix = command_prefix
        self.__cwd = cwd
        self.__on_finish = on_finish
        self.__jobs = {}
        self.__processes = {}
        self.__cancelled_ids = set()
        self.__ids = itertools.count(1)
        self.__lock = threading.Lock()

    def start(self, operation_name: str, argv: list[str], env: dict[str, str]) -> dict:
        with self.__lock:
            # ponytail: one running job at a time, because two jobs on the same collection corrupt it and every job loads embedding models. Add a lock per collection to lift it.
            running_ids = [job["id"] for job in self.__jobs.values() if job["status"] == "running"]
            if running_ids:
                raise JobAlreadyRunningError(f"Job '{running_ids[0]}' is already running. Wait until it finishes or cancel it.")

            process = subprocess.Popen([*self.__command_prefix, operation_name, *argv], cwd=self.__cwd, env=env,
                                       stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
            job_id = str(next(self.__ids))
            self.__processes[job_id] = process
            self.__jobs[job_id] = {
                "id": job_id,
                "operation": operation_name,
                "argv": argv,
                "status": "running",
                "exitCode": None,
                "startedAt": self.__now(),
                "finishedAt": None,
                "log": [],
            }
            job = self.__public(self.__jobs[job_id], include_log=True)

        threading.Thread(target=self.__follow, args=(job_id, process), daemon=True).start()
        return job

    def list_jobs(self) -> list[dict]:
        with self.__lock:
            return [self.__public(job, include_log=False) for job in reversed(self.__jobs.values())]

    def get_job(self, job_id: str) -> dict | None:
        with self.__lock:
            job = self.__jobs.get(job_id)
            return self.__public(job, include_log=True) if job else None

    def cancel(self, job_id: str) -> dict | None:
        with self.__lock:
            job = self.__jobs.get(job_id)
            if not job:
                return None

            if job["status"] == "running":
                self.__cancelled_ids.add(job_id)
                self.__processes[job_id].terminate()
            return self.__public(job, include_log=True)

    def __follow(self, job_id: str, process: subprocess.Popen) -> None:
        decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
        with process:
            for chunk in iter(lambda: process.stdout.read1(65536), b""):
                self.__append_log(job_id, decoder.decode(chunk))
            self.__append_log(job_id, decoder.decode(b"", final=True))

        with self.__lock:
            job = self.__jobs[job_id]
            job["status"] = self.__status(process.returncode, job_id in self.__cancelled_ids)
            job["exitCode"] = process.returncode
            job["finishedAt"] = self.__now()
            del self.__processes[job_id]
            finished_job = self.__public(job, include_log=False)

        self.__on_finish(finished_job)

    def __append_log(self, job_id: str, text: str) -> None:
        with self.__lock:
            self.__jobs[job_id]["log"].append(text)

    def __status(self, exit_code: int, cancel_requested: bool) -> str:
        if exit_code == 0:
            return "succeeded"
        return "cancelled" if cancel_requested else "failed"

    def __public(self, job: dict, include_log: bool) -> dict:
        public_job = {key: value for key, value in job.items() if key != "log"}
        if include_log:
            public_job["log"] = "".join(job["log"])
        return public_job

    def __now(self) -> str:
        return datetime.now(timezone.utc).isoformat()
