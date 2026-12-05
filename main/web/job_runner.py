import codecs
import itertools
import json
import os
import subprocess
import threading
from abc import ABC, abstractmethod
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable


class JobAlreadyRunningError(Exception):
    pass


class BaseJobRunner(ABC):
    @abstractmethod
    def start(self, operation_name: str, argv: list[str], env: dict[str, str]) -> dict: ...

    @abstractmethod
    def restart(self, job_id: str, env: dict[str, str]) -> dict | None: ...

    @abstractmethod
    def list_jobs(self) -> list[dict]: ...

    @abstractmethod
    def get_job(self, job_id: str) -> dict | None: ...

    @abstractmethod
    def cancel(self, job_id: str) -> dict | None: ...


class JobRunner(BaseJobRunner):
    def __init__(self, command_prefix: list[str], cwd: str, jobs_path: str, on_finish: Callable[[dict], None]):
        self.__command_prefix = command_prefix
        self.__cwd = cwd
        self.__jobs_path = Path(jobs_path)
        self.__on_finish = on_finish
        self.__jobs = self.__load_jobs()
        self.__processes = {}
        self.__cancelled_ids = set()
        self.__ids = itertools.count(max(map(int, self.__jobs), default=0) + 1)
        self.__lock = threading.Lock()

    def start(self, operation_name: str, argv: list[str], env: dict[str, str]) -> dict:
        with self.__lock:
            # ponytail: one running job at a time, because two jobs on the same collection corrupt it and every job loads embedding models. Add a lock per collection to lift it.
            running_ids = [job["id"] for job in self.__jobs.values() if job["status"] == "running"]
            if running_ids:
                raise JobAlreadyRunningError(f"Job '{running_ids[0]}' is already running. Wait until it finishes or cancel it.")

            job_id = str(next(self.__ids))
            self.__job_path(job_id).mkdir(parents=True, exist_ok=True)
            self.__log_path(job_id).touch()
            process = subprocess.Popen([*self.__command_prefix, operation_name, *argv], cwd=self.__cwd, env=env,
                                       stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
            self.__processes[job_id] = process
            self.__jobs[job_id] = {
                "id": job_id,
                "operation": operation_name,
                "argv": argv,
                "status": "running",
                "exitCode": None,
                "startedAt": self.__now(),
                "finishedAt": None,
            }
            self.__save(self.__jobs[job_id])
            job = dict(self.__jobs[job_id])

        threading.Thread(target=self.__follow, args=(job_id, process), daemon=True).start()
        return self.__with_log(job)

    def restart(self, job_id: str, env: dict[str, str]) -> dict | None:
        with self.__lock:
            job = self.__jobs.get(job_id)
        if not job:
            return None
        return self.start(job["operation"], job["argv"], env)

    def list_jobs(self) -> list[dict]:
        with self.__lock:
            return [dict(job) for job in reversed(self.__jobs.values())]

    def get_job(self, job_id: str) -> dict | None:
        with self.__lock:
            job = self.__jobs.get(job_id)
            job = dict(job) if job else None
        return self.__with_log(job) if job else None

    def cancel(self, job_id: str) -> dict | None:
        with self.__lock:
            job = self.__jobs.get(job_id)
            if not job:
                return None

            if job["status"] == "running":
                self.__cancelled_ids.add(job_id)
                self.__processes[job_id].terminate()
            job = dict(job)
        return self.__with_log(job)

    def __follow(self, job_id: str, process: subprocess.Popen) -> None:
        decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
        with process, open(self.__log_path(job_id), "a", encoding="utf-8") as log:
            for chunk in iter(lambda: process.stdout.read1(65536), b""):
                log.write(decoder.decode(chunk))
                log.flush()
            log.write(decoder.decode(b"", final=True))

        with self.__lock:
            job = self.__jobs[job_id]
            job["status"] = self.__status(process.returncode, job_id in self.__cancelled_ids)
            job["exitCode"] = process.returncode
            job["finishedAt"] = self.__now()
            del self.__processes[job_id]
            self.__save(job)
            finished_job = dict(job)

        self.__on_finish(finished_job)

    def __load_jobs(self) -> dict[str, dict]:
        jobs = sorted((json.loads(path.read_text(encoding="utf-8")) for path in self.__jobs_path.glob("*/job.json")), key=lambda job: int(job["id"]))
        for job in jobs:
            if job["status"] == "running":
                job["status"] = "interrupted"
                self.__save(job)
        return {job["id"]: job for job in jobs}

    def __save(self, job: dict) -> None:
        temporary_path = self.__job_path(job["id"]) / "job.json.tmp"
        temporary_path.write_text(json.dumps(job, indent=2), encoding="utf-8")
        os.replace(temporary_path, self.__job_path(job["id"]) / "job.json")

    def __with_log(self, job: dict) -> dict:
        return job | {"log": self.__log_path(job["id"]).read_text(encoding="utf-8")}

    def __job_path(self, job_id: str) -> Path:
        return self.__jobs_path / job_id

    def __log_path(self, job_id: str) -> Path:
        return self.__job_path(job_id) / "log.txt"

    def __status(self, exit_code: int, cancel_requested: bool) -> str:
        if exit_code == 0:
            return "succeeded"
        return "cancelled" if cancel_requested else "failed"

    def __now(self) -> str:
        return datetime.now(timezone.utc).isoformat()
