from main.sources.confluence.confluence_document_converter import ConfluenceDocumentConverter
from main.splitter.text_splitter import TextSplitter

DOCUMENT = {
    "page": {
        "id": "1",
        "title": "Install",
        "ancestors": [{"title": "Home"}],
        "body": {"storage": {"value": "<p>First paragraph about the setup.</p><p>Second paragraph about the laptop.</p>"}},
        "history": {"createdDate": "2026-01-01T00:00:00.000Z", "createdBy": {"username": "User"}},
        "version": {"when": "2026-01-02T00:00:00.000Z"},
        "space": {"key": "TEST"},
        "_links": {"self": "https://confluence.example.com/rest/api/content/1", "webui": "/pages/1"},
    },
    "comments": [],
}


def test_every_body_chunk_has_title_prefix():
    document = ConfluenceDocumentConverter(TextSplitter(chunk_size=40, chunk_overlap=0)).convert(DOCUMENT)[0]
    chunks = [chunk["indexedData"] for chunk in document["chunks"]]

    assert document["title"] == "Home -> Install"
    assert chunks[0] == "Home -> Install"
    assert chunks[1:] == ["Home -> Install\n\nFirst paragraph about the setup.", "Home -> Install\n\nSecond paragraph about the laptop."]
