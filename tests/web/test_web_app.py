import argparse
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
from starlette.testclient import TestClient

from main.cli.create_files_operation import CreateFilesOperation
from main.web.operation_forms import build_argv
from main.web.web_app import TOKEN_NAMES, build_web_app

FILES_PATH = Path(__file__).parents[1] / "integration" / "data" / "files"
INDEXERS = ["indexer_SqlLiteBM25", "indexer_SqlLiteVector__embeddings_BAAI_slash_bge-small-en-v1.5"]
SEARCHER_OPTIONS = {"rrf_k": 60, "candidate_pool_size": 100, "reranker_model": None, "reranker_top_n": 50}
JOB_TIMEOUT_SECONDS = 600


def __build_client(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> TestClient:
    monkeypatch.chdir(tmp_path)
    return TestClient(build_web_app(SEARCHER_OPTIONS))


def __wait_for_job(client: TestClient, job_id: str) -> dict:
    deadline = time.monotonic() + JOB_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        job = client.get(f"/api/jobs/{job_id}").json()
        if job["status"] != "running":
            return job
        time.sleep(1)
    raise TimeoutError(f"Job '{job_id}' did not finish in {JOB_TIMEOUT_SECONDS} s")


def test_build_argv_round_trips_create_files_values():
    operation = CreateFilesOperation()
    values = {"basePath": "files", "failFast": True, "includePatterns": [".*\\.txt", ".*\\.pdf"], "chunkSize": 500}
    parser = argparse.ArgumentParser()
    operation.configure(parser)

    parsed = vars(parser.parse_args(build_argv(operation, values)))

    assert {name: parsed[name] for name in values} == values


def test_tokens_never_return_values(monkeypatch: pytest.MonkeyPatch, tmp_path: Path):
    for name in TOKEN_NAMES:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("CONF_TOKEN", "env-secret")
    client = __build_client(monkeypatch, tmp_path)

    put_response = client.put("/api/tokens", json={"JIRA_TOKEN": "put-secret"})
    get_response = client.get("/api/tokens")

    for response in (put_response, get_response):
        assert "secret" not in response.text
        assert {token["name"]: token["isSet"] for token in response.json()} == {name: name in ("CONF_TOKEN", "JIRA_TOKEN") for name in TOKEN_NAMES}


def test_jobs_survive_restart_and_can_be_restarted(monkeypatch: pytest.MonkeyPatch, tmp_path: Path):
    client = __build_client(monkeypatch, tmp_path)
    job = client.post("/api/jobs", json={"operation": "update", "values": {"collection": "missing"}}).json()
    finished_job = __wait_for_job(client, job["id"])
    restarted_client = __build_client(monkeypatch, tmp_path)

    listed_jobs = restarted_client.get("/api/jobs").json()
    restarted_job = restarted_client.post(f"/api/jobs/{job['id']}/restart").json()

    assert finished_job["status"] == "failed" and finished_job["log"]
    assert listed_jobs == [{key: value for key, value in finished_job.items() if key != "log"}]
    assert restarted_client.get(f"/api/jobs/{job['id']}").json() == finished_job
    assert (restarted_job["id"], restarted_job["operation"], restarted_job["argv"]) == ("2", "update", ["--collection=missing"])
    assert __wait_for_job(restarted_client, "2")["status"] == "failed"


def test_create_files_job_builds_searchable_collection(monkeypatch: pytest.MonkeyPatch, tmp_path: Path):
    client = __build_client(monkeypatch, tmp_path)

    job = client.post("/api/jobs", json={"operation": "create-files", "values": {"basePath": str(FILES_PATH), "collection": "web-files", "indexers": INDEXERS}}).json()
    finished_job = __wait_for_job(client, job["id"])

    assert finished_job["status"] == "succeeded", finished_job["log"]
    collections = client.get("/api/collections").json()
    assert [collection["name"] for collection in collections] == ["web-files"]
    assert collections[0]["createdTime"] == collections[0]["manifest"]["createdTime"]

    with ThreadPoolExecutor(max_workers=4) as executor:
        responses = list(executor.map(lambda _: client.post("/api/search", json={"collection": "web-files", "query": "application theme"}), range(8)))

    for response in responses:
        assert response.status_code == 200, response.text
        assert "docs/guide.pdf" in {result["id"] for result in response.json()["results"]}
        assert not any("title" in result for result in response.json()["results"])
