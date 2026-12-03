def add_title_prefix(title: str | None, text: str) -> str:
    return f"{title}\n\n{text}" if title else text


def remove_title_prefix(title: str | None, text: str) -> str:
    return text.removeprefix(f"{title}\n\n") if title else text
