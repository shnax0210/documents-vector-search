import sqlite3
import json
import os
import numpy as np
from typing import List, Tuple, Optional

from main.indexes.filter_parser import parse_filter
from main.indexes.sql_filter_converter import convert_filter_to_sql
from main.indexes.indexers.base_indexer import BaseIndexer
from main.utils.title_prefix import remove_title_prefix


class SqlliteIndexer(BaseIndexer):
    __DB_FILE_NAME = "bm25.db"
    __TITLE_RANK = "bm25(documents, 0.0, 5.0, 1.0)"
    __CONTENT_RANK = "bm25(documents)"
    __PUNCTUATION = "?,.!:;()'\""
    __STOPWORDS = frozenset("""
        a an the and or of to in on for with by at from as into about over under via vs
        is are was were be been being do does did done have has had can could should would will shall may might must
        how what who whom whose which when where why
        i me my we our us you your he she it its they them their this that these those there here
        get gets getting
    """.split())

    def __init__(self, name: str, storage_path: str, serialized_data: Optional[bytes] = None):
        self.name = name
        self.__storage_path = storage_path
        self.__db_path = os.path.join(storage_path, self.__DB_FILE_NAME)
        self.__conn = None
        self.__has_title_column = False

        if serialized_data is not None:
            self.__migrate_legacy_data(serialized_data)

    def is_persistent_storage(self) -> bool:
        return True

    def get_name(self) -> str:
        return self.name

    def index_texts(self, ids: np.ndarray, texts: List[str], items_metadata: list[dict] = None, titles: list[str] = None) -> None:
        conn = self.__get_conn()
        titles = titles or [None] * len(texts)
        if self.__has_title_column:
            rows = [(str(int(id_val)), title or "", remove_title_prefix(title, text)) for id_val, text, title in zip(ids, texts, titles)]
            conn.executemany("INSERT INTO documents(doc_id, title, content) VALUES (?, ?, ?)", rows)
        else:
            rows = [(str(int(id_val)), text) for id_val, text in zip(ids, texts)]
            conn.executemany("INSERT INTO documents(doc_id, content) VALUES (?, ?)", rows)

        if items_metadata:
            metadata_rows = [(str(int(id_val)), json.dumps(meta)) for id_val, meta in zip(ids, items_metadata)]
            conn.executemany(
                "INSERT OR REPLACE INTO metadata(doc_id, data) VALUES (?, ?)", metadata_rows
            )

        conn.commit()

    def remove_ids(self, ids: np.ndarray) -> None:
        str_ids = [str(int(id_val)) for id_val in ids]
        batch_size = 500
        for i in range(0, len(str_ids), batch_size):
            batch = str_ids[i:i + batch_size]
            placeholders = ",".join("?" * len(batch))
            self.__get_conn().execute(
                f"DELETE FROM documents WHERE doc_id IN ({placeholders})", batch
            )
            self.__get_conn().execute(
                f"DELETE FROM metadata WHERE doc_id IN ({placeholders})", batch
            )
        self.__get_conn().commit()

    def serialize(self) -> bytes:
        raise NotImplementedError("SqlliteIndexer uses persistent storage, serialization is not needed")

    def search(self, text: str, number_of_results: int = 10, filter: Optional[str] = None) -> Tuple[np.ndarray, np.ndarray]:
        conn = self.__get_conn()
        query = self.__prepare_query(text)
        rank = self.__TITLE_RANK if self.__has_title_column else self.__CONTENT_RANK
        filter_expression = parse_filter(filter)

        if filter_expression:
            where_clause, filter_params = convert_filter_to_sql(filter_expression)
            cursor = conn.execute(
                f"SELECT doc_id, {rank} as score "
                "FROM documents "
                "WHERE documents MATCH ? "
                f"AND doc_id IN (SELECT doc_id FROM metadata WHERE {where_clause}) "
                f"ORDER BY {rank} "
                "LIMIT ?",
                (query, *filter_params, number_of_results)
            )
        else:
            cursor = conn.execute(
                f"SELECT doc_id, {rank} as score "
                "FROM documents "
                "WHERE documents MATCH ? "
                f"ORDER BY {rank} "
                "LIMIT ?",
                (query, number_of_results)
            )

        results = cursor.fetchall()

        if not results:
            return np.array([[]]), np.array([[]])

        ids = [int(row[0]) for row in results]
        scores = [row[1] for row in results]

        return np.array([scores]), np.array([ids])

    def get_size(self) -> int:
        cursor = self.__get_conn().execute("SELECT COUNT(*) FROM documents")
        return cursor.fetchone()[0]

    def support_metadata(self) -> bool:
        return True

    def __get_conn(self):
        if self.__conn is None:
            os.makedirs(self.__storage_path, exist_ok=True)
            db_exists = os.path.exists(self.__db_path)
            self.__conn = sqlite3.connect(self.__db_path)
            if not db_exists:
                self.__conn.execute(
                    "CREATE VIRTUAL TABLE documents USING fts5(doc_id UNINDEXED, title, content, tokenize='porter unicode61')"
                )
                self.__conn.execute(
                    "CREATE TABLE metadata (doc_id TEXT PRIMARY KEY, data JSON)"
                )
                self.__conn.commit()
            self.__has_title_column = "title" in [row[1] for row in self.__conn.execute("PRAGMA table_info(documents)")]
        return self.__conn

    def __migrate_legacy_data(self, serialized_data: bytes):
        os.makedirs(self.__storage_path, exist_ok=True)
        with open(self.__db_path, "wb") as f:
            f.write(serialized_data)
        conn = self.__get_conn()
        cursor = conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='metadata'"
        )
        if cursor.fetchone() is None:
            conn.execute(
                "CREATE TABLE metadata (doc_id TEXT PRIMARY KEY, data JSON)"
            )
            conn.commit()

    def __prepare_query(self, text: str) -> str:
        words = text.split()
        keywords = [word for word in words if word.strip(self.__PUNCTUATION).lower() not in self.__STOPWORDS] or words
        if not keywords:
            return '""'
        columns = "{title content}" if self.__has_title_column else "content"
        return " OR ".join(f'{columns} : "' + word.replace('"', '""') + '"' for word in keywords)
