import argparse

from main.cli.base_cli_operation import BaseCliOperation


def describe_operation(operation: BaseCliOperation) -> list[dict]:
    return [{
        "dest": action.dest,
        "option": __long_option(action),
        "help": action.help,
        "default": action.default,
        "required": action.required,
        "choices": list(action.choices) if action.choices else None,
        "kind": __kind(action),
    } for action in __actions(operation).values()]


def build_argv(operation: BaseCliOperation, values: dict) -> list[str]:
    actions = __actions(operation)

    unknown_fields = sorted(set(values) - set(actions))
    if unknown_fields:
        raise ValueError(f"Unknown fields for operation '{operation.name()}': {', '.join(unknown_fields)}")

    argv = []
    for dest, value in values.items():
        argv.extend(__to_argv(actions[dest], value))
    return argv


def __actions(operation: BaseCliOperation) -> dict[str, argparse.Action]:
    parser = argparse.ArgumentParser(add_help=False)
    operation.configure(parser)
    return {action.dest: action for action in parser._actions}


def __long_option(action: argparse.Action) -> str:
    return next(option for option in action.option_strings if option.startswith("--"))


def __kind(action: argparse.Action) -> str:
    if isinstance(action, argparse._StoreTrueAction):
        return "flag"
    if action.nargs in ("+", "*") or isinstance(action, argparse._AppendAction):
        return "list"
    if action.nargs == "?":
        return "optionalValue"
    if action.type is int:
        return "int"
    return "text"


def __to_argv(action: argparse.Action, value) -> list[str]:
    option = __long_option(action)
    kind = __kind(action)

    if value is None:
        return []
    if kind == "flag":
        return [option] if __require_type(action, value, bool) else []
    if kind == "list":
        return __list_to_argv(action, option, __require_type(action, value, list))
    if kind == "optionalValue" and value == "":
        return [option]
    if value == "":
        return []
    return [f"{option}={value}"]


def __list_to_argv(action: argparse.Action, option: str, values: list) -> list[str]:
    if not values:
        return []
    if isinstance(action, argparse._AppendAction):
        return [f"{option}={value}" for value in values]
    return [option, *map(str, values)]


def __require_type(action: argparse.Action, value, expected_type: type):
    if not isinstance(value, expected_type):
        raise ValueError(f"Field '{action.dest}' expects {expected_type.__name__}, got {type(value).__name__}")
    return value
