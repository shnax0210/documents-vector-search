import os

from bs4 import BeautifulSoup
from main.sources.base_document_converter import BaseDocumentConverter
from main.splitter.base_text_splitter import BaseTextSplitter
from main.utils.title_prefix import add_title_prefix


class ConfluenceDocumentConverter(BaseDocumentConverter):
    def __init__(self, text_splitter: BaseTextSplitter):
        self.__text_splitter = text_splitter

    def get_details(self) -> dict:
        return {
            "splitter": self.__text_splitter.get_details(),
        }

    def convert(self, document) -> list[dict]:
        return [{
            "id": document["page"]['id'],
            "url": self.__build_url(document["page"]),
            "title": self.__build_path_of_titles(document["page"]),
            "metadata": {
                "createdAt": document["page"]['history']['createdDate'],
                "createdBy": self.__get_user_email(document["page"]['history']['createdBy']),
                "lastModifiedAt": document["page"]['version']['when'],
                #"lastModifiedBy": self.__get_user_email(document["page"]['version']['by']),
                "space": document["page"]['space']['key'],
            },
            "text": self.__build_document_text(document),
            "chunks": self.__split_to_chunks(document)
        }]
    
    def __build_document_text(self, document):
        title = self.__build_path_of_titles(document["page"])
        body_and_comments = self.__fetch_body_and_comments(document)

        return self.__convert_to_text([title, body_and_comments])

    def __split_to_chunks(self, document):
        title = self.__build_path_of_titles(document["page"])
        chunks = [{
                "indexedData": title,
            }]
        
        body_and_comments = self.__fetch_body_and_comments(document)
        
        if body_and_comments:
            for chunk in self.__text_splitter.split_text(body_and_comments):
                chunks.append({
                    "indexedData": add_title_prefix(title, chunk)
                })
            
        return chunks
    
    def __fetch_body_and_comments(self, document):
        body = self.__get_cleaned_body(document["page"])
        comments = [self.__get_cleaned_body(comment) for comment in document["comments"]]

        return self.__convert_to_text([body] + comments)

    def __convert_to_text(self, elements, delimiter="\n\n"):
        return delimiter.join([element for element in elements if element])

    def __get_cleaned_body(self, document):
        document_text_html = document["body"]["storage"]["value"]
        if not document_text_html:
            return ""
        
        soup = BeautifulSoup(document_text_html, "html.parser")
        return soup.get_text(separator=os.linesep, strip=True) 

    def __build_path_of_titles(self, document):
        page_title = [document['title']] if 'title' in document else []
        return " -> ".join([ ancestor["title"] for ancestor in document['ancestors'] if "title" in ancestor ] + page_title)
    
    def __build_url(self, page):
        base_url = page['_links']['self'].split("/rest/api/")[0]
        return f"{base_url}{page['_links']['webui']}"
    
    def __get_user_email(self, user):
        if user and 'username' in user:
            return user['username'].lower()
        if user and 'displayName' in user:
            return user['displayName']
        return None