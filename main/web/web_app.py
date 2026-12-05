import asyncio
import json
import logging
import os
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Callable

from starlette.applications import Starlette
from starlette.exceptions import HTTPException
from starlette.requests import Request
from starlette.responses import FileResponse, JSONResponse
from starlette.routing import Route

from main.cli.cli_operations import build_cli_operations
from main.core.collections_catalog import list_collections
from main.factories.fetch_collection_factory import create_collection_fetcher
from main.factories.search_collection_factory import create_collection_searcher
from main.web.job_runner import JobAlreadyRunningError, JobRunner
from main.web.operation_forms import build_argv, describe_operation

TOKEN_NAMES = ["CONF_TOKEN", "CONF_LOGIN", "CONF_PASSWORD", "JIRA_TOKEN", "JIRA_LOGIN", "JIRA_PASSWORD", "ATLASSIAN_EMAIL", "ATLASSIAN_TOKEN"]

JOB_OPERATION_NAMES = ["create-confluence", "create-jira", "create-files", "update", "evaluate"]

INDEX_HTML_PATH = Path(__file__).resolve().parent / "static" / "index.html"

DVS_SCRIPT_PATH = Path(__file__).resolve().parents[2] / "dvs.py"

JOBS_BASE_PATH = "./data/jobs"


def build_web_app(searcher_options: dict) -> Starlette:
    operations = {operation.name(): operation for operation in build_cli_operations() if operation.name() in JOB_OPERATION_NAMES}
    tokens = {name: os.environ[name] for name in TOKEN_NAMES if os.environ.get(name)}
    searcher_cache = {}
    searcher_cache_lock = threading.Lock()
    # ponytail: one search thread, because cached searchers hold SQLite connections that work only in the thread that opened them. Cache searchers per thread to run searches in parallel.
    search_executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="dvs-search")

    def clear_searcher_cache(finished_job: dict) -> None:
        with searcher_cache_lock:
            searcher_cache.clear()

    def get_or_create_searcher(collection_name: str):
        with searcher_cache_lock:
            if collection_name not in searcher_cache:
                searcher_cache[collection_name] = create_collection_searcher(collection_name=collection_name, **searcher_options)
            return searcher_cache[collection_name]

    job_runner = JobRunner(command_prefix=[sys.executable, str(DVS_SCRIPT_PATH)], cwd=os.getcwd(), jobs_path=JOBS_BASE_PATH, on_finish=clear_searcher_cache)

    def token_states() -> list[dict]:
        return [{"name": name, "isSet": name in tokens} for name in TOKEN_NAMES]

    def index(request: Request) -> FileResponse:
        return FileResponse(INDEX_HTML_PATH)

    def get_collections(request: Request) -> JSONResponse:
        return JSONResponse(list_collections())

    def get_tokens(request: Request) -> JSONResponse:
        return JSONResponse(token_states())

    async def put_tokens(request: Request) -> JSONResponse:
        body = await __read_json_object(request)

        unknown_names = sorted(set(body) - set(TOKEN_NAMES))
        if unknown_names:
            raise HTTPException(400, f"Unknown tokens: {', '.join(unknown_names)}. Supported: {', '.join(TOKEN_NAMES)}")
        if not all(isinstance(value, str) for value in body.values()):
            raise HTTPException(400, "Token values must be strings")

        for name, value in body.items():
            if value:
                tokens[name] = value
            else:
                tokens.pop(name, None)
        return JSONResponse(token_states())

    def get_operations(request: Request) -> JSONResponse:
        return JSONResponse([{"name": name, "help": operations[name].help(), "fields": describe_operation(operations[name])} for name in JOB_OPERATION_NAMES])

    async def post_job(request: Request) -> JSONResponse:
        body = await __read_json_object(request)

        operation = operations.get(body.get("operation"))
        if not operation:
            raise HTTPException(400, f"Unknown operation '{body.get('operation')}'. Supported: {', '.join(JOB_OPERATION_NAMES)}")

        values = body.get("values") or {}
        if not isinstance(values, dict):
            raise HTTPException(400, "'values' must be an object")

        try:
            argv = build_argv(operation, values)
        except ValueError as error:
            raise HTTPException(400, str(error)) from error

        return JSONResponse(start_job(lambda env: job_runner.start(operation.name(), argv, env)))

    def restart_job(request: Request) -> JSONResponse:
        job_id = request.path_params["id"]
        return JSONResponse(__require_job(start_job(lambda env: job_runner.restart(job_id, env)), job_id))

    def start_job(start: Callable[[dict[str, str]], dict | None]) -> dict | None:
        env = {name: value for name, value in os.environ.items() if name not in TOKEN_NAMES} | tokens | {"PYTHONUNBUFFERED": "1"}
        try:
            return start(env)
        except JobAlreadyRunningError as error:
            raise HTTPException(409, str(error)) from error

    def get_jobs(request: Request) -> JSONResponse:
        return JSONResponse(job_runner.list_jobs())

    def get_job(request: Request) -> JSONResponse:
        return JSONResponse(__require_job(job_runner.get_job(request.path_params["id"]), request.path_params["id"]))

    def cancel_job(request: Request) -> JSONResponse:
        return JSONResponse(__require_job(job_runner.cancel(request.path_params["id"]), request.path_params["id"]))

    async def search(request: Request) -> JSONResponse:
        body = await __read_json_object(request)

        collection = __require_collection(body.get("collection"))
        query = body.get("query") or ""
        filter = body.get("filter") or None
        if not query and not filter:
            raise HTTPException(400, "At least one of 'query' or 'filter' must be provided")

        max_number_of_documents = __positive_int_body_value(body, "maxNumberOfDocuments", 10)
        max_number_of_chunks = __positive_int_body_value(body, "maxNumberOfChunks", max_number_of_documents * 3)

        def search_in_collection() -> dict:
            return get_or_create_searcher(collection).search(query,
                                                             max_number_of_chunks=max_number_of_chunks,
                                                             max_number_of_documents=max_number_of_documents,
                                                             include_matched_chunks_content=True,
                                                             filter=filter)

        return JSONResponse(await asyncio.get_running_loop().run_in_executor(search_executor, search_in_collection))

    def fetch_document(request: Request) -> JSONResponse:
        fetcher = create_collection_fetcher(collection_name=__require_collection(request.path_params["name"]))
        return JSONResponse(fetcher.fetch(id=request.path_params["id"],
                                          start_line=__int_query_param(request, "startLine", 1),
                                          end_line=__int_query_param(request, "endLine", 200)))

    return Starlette(
        routes=[
            Route("/", index),
            Route("/api/collections", get_collections),
            Route("/api/collections/{name}/documents/{id:path}", fetch_document),
            Route("/api/tokens", get_tokens, methods=["GET"]),
            Route("/api/tokens", put_tokens, methods=["PUT"]),
            Route("/api/operations", get_operations),
            Route("/api/jobs", get_jobs, methods=["GET"]),
            Route("/api/jobs", post_job, methods=["POST"]),
            Route("/api/jobs/{id}", get_job),
            Route("/api/jobs/{id}/cancel", cancel_job, methods=["POST"]),
            Route("/api/jobs/{id}/restart", restart_job, methods=["POST"]),
            Route("/api/search", search, methods=["POST"]),
        ],
        exception_handlers={HTTPException: __handle_http_error, Exception: __handle_server_error},
    )


async def __read_json_object(request: Request) -> dict:
    try:
        body = await request.json()
    except json.JSONDecodeError as error:
        raise HTTPException(400, f"Request body is not valid JSON: {error}") from error

    if not isinstance(body, dict):
        raise HTTPException(400, "Request body must be a JSON object")
    return body


def __require_collection(name) -> str:
    available_names = [collection["name"] for collection in list_collections()]
    if name not in available_names:
        raise HTTPException(400, f"Collection '{name}' not found. Available: {', '.join(available_names)}")
    return name


def __require_job(job: dict | None, job_id: str) -> dict:
    if not job:
        raise HTTPException(404, f"Job '{job_id}' not found")
    return job


def __positive_int_body_value(body: dict, name: str, default: int) -> int:
    value = body.get(name)
    if value in (None, ""):
        return default
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise HTTPException(400, f"'{name}' must be a positive integer, got {value!r}")
    return value


def __int_query_param(request: Request, name: str, default: int) -> int:
    value = request.query_params.get(name)
    if value is None:
        return default
    if not value.lstrip("-").isdigit():
        raise HTTPException(400, f"Query parameter '{name}' must be an integer, got '{value}'")
    return int(value)


async def __handle_http_error(request: Request, error: HTTPException) -> JSONResponse:
    return JSONResponse({"error": error.detail}, status_code=error.status_code)


async def __handle_server_error(request: Request, error: Exception) -> JSONResponse:
    logging.error(f"Request {request.method} {request.url.path} failed", exc_info=error)
    return JSONResponse({"error": f"{type(error).__name__}: {error}"}, status_code=500)
