import argparse

import uvicorn

from main.cli.base_cli_operation import BaseCliOperation
from main.cli.cli_arguments import add_searcher_arguments, build_searcher_options


class WebOperation(BaseCliOperation):
    def name(self) -> str:
        return "web"

    def help(self) -> str:
        return "Run a local web UI to set tokens, create and update collections, and search"

    def configure(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("--host", required=False, default="127.0.0.1",
                            help="Host to bind (default: 127.0.0.1). 0.0.0.0 exposes the tokens and jobs to the network without authentication.")
        parser.add_argument("-p", "--port", required=False, type=int, default=8080, help="Port to bind (default: 8080)")

        add_searcher_arguments(parser)

    def run(self, args: dict) -> None:
        from main.web.web_app import build_web_app

        uvicorn.run(build_web_app(build_searcher_options(args)), host=args["host"], port=args["port"])
