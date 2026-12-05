import asyncio
import json
import logging
import re
import runpy
import shutil
import sys
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Callable, Iterator
from urllib.parse import urlparse

import pytest
import requests
from mcp import ClientSession
from mcp.client.stdio import StdioServerParameters, stdio_client

from main.evaluation.evaluator import METRIC_NAMES

DVS_PATH = Path(__file__).parents[2] / "dvs.py"
DATA_PATH = Path(__file__).parent / "data"
EVALUATION_SCENARIOS_PATH = DATA_PATH / "evaluations" / "files" / "scenarios"

INDEXERS = [
    "indexer_SqlLiteVector__embeddings_BAAI_slash_bge-small-en-v1.5",
    "indexer_SqlLiteBM25",
    "indexer_ChromaDb__embeddings_sentence-transformers_slash_all-MiniLM-L6-v2",
]
RERANKER_MODEL = "cross-encoder/ms-marco-MiniLM-L-6-v2"

FAKE_CREDENTIALS = {
    "CONF_TOKEN": "test-token",
    "JIRA_TOKEN": "test-token",
    "ATLASSIAN_EMAIL": "user@example.com",
    "ATLASSIAN_TOKEN": "test-token",
}


@dataclass(frozen=True)
class FakeSearchEndpoint:
    path: str
    data_file: str
    build_response: Callable[[list], dict]
    comments_path: re.Pattern | None = None


FAKE_SEARCH_ENDPOINTS = [
    FakeSearchEndpoint("/rest/api/content/search", "confluence.json",
                       lambda items: {"results": items, "totalSize": len(items), "_links": {}},
                       re.compile(r"/rest/api/content/(\w+)/child/comment")),
    FakeSearchEndpoint("/wiki/rest/api/search", "confluence_cloud.json",
                       lambda items: {"results": items, "totalSize": len(items), "_links": {}},
                       re.compile(r"/wiki/rest/api/content/(\w+)/child/comment")),
    FakeSearchEndpoint("/rest/api/latest/search", "jira.json", lambda items: {"issues": items, "total": len(items)}),
    FakeSearchEndpoint("/rest/api/3/search/jql", "jira_cloud.json", lambda items: {"issues": items, "isLast": True}),
]


class FakeAtlassianApi:
    def __init__(self, endpoints: list[FakeSearchEndpoint], data_path: Path):
        self.__endpoints = endpoints
        self.__data = {endpoint.path: json.loads((data_path / endpoint.data_file).read_text(encoding="utf-8")) for endpoint in endpoints}
        self.__items = {path: list(data["items"]) for path, data in self.__data.items()}

    def publish_new_items(self, search_path: str) -> None:
        self.__items[search_path].extend(self.__data[search_path]["newItems"])

    def get(self, url: str, **kwargs) -> SimpleNamespace:
        body = self.__build_body(urlparse(url).path)
        return SimpleNamespace(ok=True, json=lambda: body)

    def __build_body(self, path: str) -> dict:
        for endpoint in self.__endpoints:
            if path == endpoint.path:
                return endpoint.build_response(self.__items[path])

            comments_match = endpoint.comments_path.fullmatch(path) if endpoint.comments_path else None
            if comments_match:
                comments = self.__data[endpoint.path]["comments"][comments_match[1]]
                return {"results": comments, "start": 0, "size": len(comments), "_links": {}}

        raise AssertionError(f"Unexpected request to fake Atlassian API: {path}")


@dataclass(frozen=True)
class Workspace:
    path: Path
    api: FakeAtlassianApi


@dataclass(frozen=True)
class Source:
    collection: str
    create_args: tuple[str, ...]
    document_id: str
    new_document_id: str
    fetched_text: str
    query: str
    filter: str
    add_new_document: Callable[[Workspace], None]
    number_of_documents: int = 2


SOURCES = [
    Source(collection="confluence",
           create_args=("create-confluence", "--url", "https://confluence.example.com", "--cql", "space = TEST"),
           document_id="1001",
           new_document_id="1003",
           fetched_text="the steps also work on a fresh laptop",
           query="install the application",
           filter='space = "TEST"',
           add_new_document=lambda workspace: workspace.api.publish_new_items("/rest/api/content/search")),
    Source(collection="confluence-cloud",
           create_args=("create-confluence", "--url", "https://example.atlassian.net", "--cql", "space = TEST"),
           document_id="2001",
           new_document_id="2003",
           fetched_text="the steps also work on a fresh laptop",
           query="install the application",
           filter='space = "TEST"',
           add_new_document=lambda workspace: workspace.api.publish_new_items("/wiki/rest/api/search")),
    Source(collection="jira",
           create_args=("create-jira", "--url", "https://jira.example.com", "--jql", "project = TEST"),
           document_id="TEST-1",
           new_document_id="TEST-3",
           fetched_text="The pipeline runs in about five minutes.",
           query="build pipeline",
           filter='project = "TEST"',
           add_new_document=lambda workspace: workspace.api.publish_new_items("/rest/api/latest/search")),
    Source(collection="jira-cloud",
           create_args=("create-jira", "--url", "https://example.atlassian.net", "--jql", "project = TEST"),
           document_id="TEST-1",
           new_document_id="TEST-3",
           fetched_text="The pipeline runs in about five minutes.",
           query="build pipeline",
           filter='project = "TEST"',
           add_new_document=lambda workspace: workspace.api.publish_new_items("/rest/api/3/search/jql")),
    Source(collection="files",
           create_args=("create-files", "--basePath", "files"),
           document_id="docs/guide.pdf",
           new_document_id="docs/release.txt",
           fetched_text="change the application theme",
           query="application theme",
           filter='folder1 = "docs"',
           add_new_document=lambda workspace: (workspace.path / "files" / "docs" / "release.txt").write_text("Version 1.0 is released.", encoding="utf-8"),
           number_of_documents=3),
]


def __run_dvs(*argv: str) -> None:
    with pytest.MonkeyPatch.context() as monkeypatch:
        monkeypatch.setattr(sys, "argv", [str(DVS_PATH), *argv])
        runpy.run_path(str(DVS_PATH), run_name="__main__")


def __create_collection(source: Source, collection: str) -> None:
    __run_dvs(*source.create_args, "--collection", collection, "--indexers", *INDEXERS)


def __read_manifest(collection: str) -> dict:
    return json.loads(Path("data/collections", collection, "manifest.json").read_text(encoding="utf-8"))


def __read_document_ids(collection: str) -> set[str]:
    documents_path = Path("data/collections", collection, "documents")
    return {path.relative_to(documents_path).as_posix().removesuffix(".json") for path in documents_path.rglob("*.json")}


def __read_logged_result(caplog: pytest.LogCaptureFixture, prefix: str) -> dict:
    message = next(record.getMessage() for record in reversed(caplog.records) if record.getMessage().startswith(prefix))
    return json.loads(message.removeprefix(prefix))


def __fetch(caplog: pytest.LogCaptureFixture, collection: str, document_id: str) -> dict:
    caplog.set_level(logging.INFO)
    __run_dvs("fetch", "--collection", collection, "--id", document_id, "--format", "json")
    return __read_logged_result(caplog, "Fetch result:\n")


def __evaluate(*min_scores: str) -> None:
    __run_dvs("evaluate", "--collection", "files", "--scenarios", str(EVALUATION_SCENARIOS_PATH), *[argument for min_score in min_scores for argument in ("--minScore", min_score)])


def __read_evaluation_report_path(caplog: pytest.LogCaptureFixture) -> Path:
    prefix = "Evaluation report: "
    return Path(next(record.getMessage() for record in reversed(caplog.records) if record.getMessage().startswith(prefix)).removeprefix(prefix))


def __call_mcp_tools(workspace_path: Path, server_args: list[str], calls: list[tuple[str, dict]]) -> list[dict]:
    async def call_all():
        server = StdioServerParameters(command=sys.executable, args=[str(DVS_PATH), *server_args], cwd=workspace_path)
        async with stdio_client(server) as (read, write), ClientSession(read, write) as session:
            await session.initialize()
            return [await session.call_tool(name, arguments) for name, arguments in calls]

    results = asyncio.run(call_all())
    assert not any(result.isError for result in results), results
    return [json.loads(result.content[0].text) for result in results]


@pytest.fixture(scope="module")
def workspace(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Workspace]:
    path = tmp_path_factory.mktemp("workspace")
    shutil.copytree(DATA_PATH / "files", path / "files")
    workspace = Workspace(path=path, api=FakeAtlassianApi(FAKE_SEARCH_ENDPOINTS, DATA_PATH))

    with pytest.MonkeyPatch.context() as monkeypatch:
        monkeypatch.chdir(path)
        for name, value in FAKE_CREDENTIALS.items():
            monkeypatch.setenv(name, value)
        monkeypatch.setattr(requests, "get", workspace.api.get)

        for source in SOURCES:
            __create_collection(source, source.collection)

        yield workspace


@pytest.mark.parametrize("source", SOURCES, ids=lambda source: source.collection)
def test_create_builds_collection(workspace: Workspace, source: Source):
    assert __read_manifest(source.collection)["numberOfDocuments"] == source.number_of_documents


@pytest.mark.parametrize("source", SOURCES, ids=lambda source: source.collection)
def test_search_returns_results(workspace: Workspace, source: Source, caplog: pytest.LogCaptureFixture):
    caplog.set_level(logging.INFO)
    __run_dvs("search", "--collection", source.collection, "--query", source.query, "--filter", source.filter, "--format", "json")

    result_ids = {result["id"] for result in __read_logged_result(caplog, "Search results:\n")["results"]}

    assert source.document_id in result_ids
    assert result_ids <= __read_document_ids(source.collection)


def test_search_with_reranker_returns_results(workspace: Workspace, caplog: pytest.LogCaptureFixture):
    caplog.set_level(logging.INFO)
    source = SOURCES[0]
    __run_dvs("search", "--collection", source.collection, "--query", source.query, "--reranker", RERANKER_MODEL, "--format", "json")

    result = __read_logged_result(caplog, "Search results:\n")

    assert result["reranker"] == RERANKER_MODEL
    assert source.document_id in {document["id"] for document in result["results"]}


@pytest.mark.parametrize("source", SOURCES, ids=lambda source: source.collection)
def test_fetch_returns_document(workspace: Workspace, source: Source, caplog: pytest.LogCaptureFixture):
    document = __fetch(caplog, source.collection, source.document_id)

    assert document["id"] == source.document_id
    assert source.fetched_text in document["text"]


@pytest.mark.parametrize("source", SOURCES, ids=lambda source: source.collection)
def test_update_indexes_new_document(workspace: Workspace, source: Source, caplog: pytest.LogCaptureFixture):
    collection = f"{source.collection}-update"
    __create_collection(source, collection)
    source.add_new_document(workspace)

    __run_dvs("update", "--collection", collection)

    assert __read_manifest(collection)["numberOfDocuments"] == source.number_of_documents + 1
    assert __fetch(caplog, collection, source.new_document_id)["id"] == source.new_document_id


def test_mcp_serves_all_collections(workspace: Workspace):
    searches = [("search_in_collection", {"collection": source.collection, "query": source.query, "filter": source.filter}) for source in SOURCES]
    fetches = [("fetch_from_collection", {"collection": source.collection, "id": source.document_id}) for source in SOURCES]

    results = __call_mcp_tools(workspace.path, ["mcp", "--format", "json"], searches + fetches)

    assert all(search_result["results"] for search_result in results[:len(SOURCES)])
    assert [fetch_result["id"] for fetch_result in results[len(SOURCES):]] == [source.document_id for source in SOURCES]


def test_mcp_single_serves_collection(workspace: Workspace):
    source = SOURCES[0]
    calls = [("search_in_confluence", {"query": source.query}), ("fetch_from_confluence", {"id": source.document_id})]

    search_result, fetch_result = __call_mcp_tools(workspace.path, ["mcp-single", "--collection", source.collection, "--format", "json"], calls)

    assert search_result["results"]
    assert fetch_result["id"] == source.document_id


def test_evaluate_writes_reports(workspace: Workspace, caplog: pytest.LogCaptureFixture):
    caplog.set_level(logging.INFO)
    __evaluate("recall=0.5", "phraseRecall=0.5")

    report_path = __read_evaluation_report_path(caplog)
    report = json.loads((report_path / "report.json").read_text(encoding="utf-8"))
    metrics = {metric["name"]: metric for metric in report["metrics"]}
    extraction = next(scenario for scenario in report["scenarios"] if scenario["id"] == "extraction-guide")

    assert report["passed"]
    assert len(report["scenarios"]) == 4
    assert list(metrics) == METRIC_NAMES
    assert metrics["recall"]["mean"] == pytest.approx(2 / 3)
    assert metrics["phraseRecall"]["mean"] == pytest.approx(2 / 3)
    assert extraction["missingPhrases"] == ["reset the password"]
    assert json.dumps(report["scenariosPath"]) in (report_path / "report.html").read_text(encoding="utf-8")


def test_evaluate_fails_below_min_score(workspace: Workspace, caplog: pytest.LogCaptureFixture):
    caplog.set_level(logging.INFO)
    with pytest.raises(SystemExit) as exit_info:
        __evaluate("recall=1")

    assert exit_info.value.code == 1
    assert not json.loads((__read_evaluation_report_path(caplog) / "report.json").read_text(encoding="utf-8"))["passed"]
