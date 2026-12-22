"""What the pipeline needs to know about CourtListener (https://www.courtlistener.com), API version 4."""

# The address to put in the Airflow HTTP connection, and the two endpoints used.
BASE_URL = "https://www.courtlistener.com/api/rest/v4"
ENDPOINT = "opinions/"
DETAIL_ENDPOINT = "opinions/{api_id}/"

# Our document's fields, and the field of a CourtListener opinion each comes from.
# A field mapped to "" has no source on the opinion itself and is stored empty:
# the court and the case's title belong to the opinion's cluster and docket.
COURT_LISTENER_MAPPING = {
    "metadata": {
        "api_id": "id",
        "api_resource_url": "resource_uri",
        "api_date_modified": "date_modified",
        "court_from": "",
        "citations": "opinions_cited",
        "created": "date_created",
        "pages": "page_count",
        "document_type": "type",
        "case_type": "",
    },
    "content": {"document_title": "", "document_text": "plain_text"},
}

# The fields of an opinion that, together, identify it. Our own id is worked out from these.
COURT_LISTENER_KEY_LIST = ["resource_uri", "id"]
