import argparse
import logging
import sys
from datetime import datetime
from pathlib import Path

from main.cli.base_cli_operation import BaseCliOperation
from main.cli.cli_arguments import add_collection_argument, add_indexes_argument, add_searcher_arguments, build_searcher_options
from main.evaluation.evaluation_report import write_report
from main.evaluation.evaluator import METRIC_NAMES, evaluate, load_scenarios
from main.factories.fetch_collection_factory import create_collection_fetcher
from main.factories.search_collection_factory import create_collection_searcher
from main.utils.formatting import format_object


class EvaluateOperation(BaseCliOperation):
    def name(self) -> str:
        return "evaluate"

    def help(self) -> str:
        return "Evaluate search and text extraction quality of a collection with YAML scenarios"

    def configure(self, parser: argparse.ArgumentParser) -> None:
        add_collection_argument(parser)

        parser.add_argument("-s", "--scenarios", required=False, default=None,
                            help="Folder with *.yaml scenarios (default: ./data/evaluations/{collection}/scenarios)")
        parser.add_argument("-m", "--minScore", required=False, action="append", default=[], type=self.__parse_min_score, metavar="NAME=VALUE",
                            help=f"Min mean score of a metric, can be repeated (e.g. --minScore recall=0.8 --minScore phraseRecall=0.8). Metrics: {', '.join(METRIC_NAMES)}")

        add_indexes_argument(parser)
        add_searcher_arguments(parser)

    def run(self, args: dict) -> None:
        scenarios_path = args["scenarios"] or f"./data/evaluations/{args['collection']}/scenarios"
        scenarios = load_scenarios(scenarios_path)
        searcher = create_collection_searcher(collection_name=args["collection"], index_names=args["indexes"], **build_searcher_options(args))
        fetcher = create_collection_fetcher(collection_name=args["collection"])

        payload = evaluate(searcher, fetcher, scenarios, scenarios_path, dict(args["minScore"]))

        report_path = Path("./data/evaluations", args["collection"], "reports", datetime.now().strftime("%Y%m%d-%H%M%S-%f"))
        write_report(payload, report_path)

        logging.info(f"Evaluation metrics:\n{format_object(payload['metrics'], 'json_with_indent')}")
        logging.info(f"Evaluation report: {report_path}")

        if not payload["passed"]:
            sys.exit(1)

    @staticmethod
    def __parse_min_score(value: str) -> tuple[str, float]:
        name, _, score = value.partition("=")
        if name not in METRIC_NAMES:
            raise argparse.ArgumentTypeError(f"Unknown metric in '{value}', expected NAME=VALUE where NAME is one of: {', '.join(METRIC_NAMES)}")
        if not 0 <= float(score) <= 1:
            raise argparse.ArgumentTypeError(f"Score in '{value}' should be between 0 and 1")

        return name, float(score)
