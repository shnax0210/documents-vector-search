import json
import os
from datetime import datetime, timezone

COLLECTIONS_BASE_PATH = "./data/collections"

COLLECTION_TYPE_MAP = {
    "confluence": "confluence",
    "confluenceCloud": "confluence",
    "jira": "jira",
    "jiraCloud": "jira",
    "localFiles": "files",
}


def list_collections() -> list[dict]:
    if not os.path.isdir(COLLECTIONS_BASE_PATH):
        return []

    collections = []
    for name in sorted(os.listdir(COLLECTIONS_BASE_PATH)):
        collection_path = os.path.join(COLLECTIONS_BASE_PATH, name)
        manifest_path = os.path.join(collection_path, "manifest.json")

        if not os.path.isfile(manifest_path):
            continue

        manifest = __read_json_file(manifest_path)
        collections.append({
            "name": name,
            "type": __collection_type(name, manifest),
            "createdTime": manifest.get("createdTime") or __folder_birth_time(collection_path),
            "manifest": manifest,
        })
    return collections


def __collection_type(name: str, manifest: dict) -> str:
    reader_type = manifest.get("reader", {}).get("type", "")
    collection_type = COLLECTION_TYPE_MAP.get(reader_type)

    if not collection_type:
        raise ValueError(f"Unknown reader type '{reader_type}' for collection '{name}' in manifest.json. Supported types: {COLLECTION_TYPE_MAP}")

    return collection_type


def __folder_birth_time(path: str) -> str | None:
    birth_time = getattr(os.stat(path), "st_birthtime", None)
    if birth_time is None:
        return None
    return datetime.fromtimestamp(birth_time, timezone.utc).isoformat()


def __read_json_file(path: str) -> dict:
    with open(path, "r", encoding="utf-8") as file:
        return json.load(file)
