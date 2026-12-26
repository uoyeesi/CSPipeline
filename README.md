# CSPipeline

[![Tests](https://github.com/uoyeesi/CSPipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/uoyeesi/CSPipeline/actions/workflows/ci.yml)

CSPipeline is a small ETL pipeline for moving data from an API into a database, built on [Apache Airflow](https://airflow.apache.org). It was written to keep a copy of the court opinions on [CourtListener](https://www.courtlistener.com) up to date: each day it asks what has changed, and loads the changed opinions into MongoDB in one common shape.

It began in 2021 as a team project in a software engineering course, written by eight of us. All eight names are in the [LICENSE](LICENSE), and the original is at [drsooch/CS410-Pipeline](https://github.com/drsooch/CS410-Pipeline). This repository is my 2026 update of it. Airflow and CourtListener's API had both moved on, so it no longer ran. It is now brought up to both, with its faults fixed and tests added. [CHANGES.md](CHANGES.md) says what changed and why.

## How it works

![The pipeline as Airflow draws it: one task, a check, then five pairs of tasks side by side](images/CourtListenerGraph.png)

The picture is from the 2021 project, and the shape is the same today. There are three stages.

1. **Paging.** One task asks the API what changed in the last day. The answer comes a page at a time, each page saying where the next is. The task walks every page, takes the ids from each, and deals them out to a number of batches, five in the picture.
2. **Extract.** One task for each batch fetches its ids, one request an id, and queues each response.
3. **Transform.** One task for each batch turns its responses into documents in our own shape, and saves them.

Between the first stage and the rest sits a check. If paging found nothing new, every task after it is skipped.

The queues between the stages are collections in MongoDB, so a task that stops for any reason leaves its unfinished work where the next attempt will find it.

## Try it without installing anything

The pipeline itself is plain Python. This runs all three stages on this computer, against a made-up API, with everything kept in memory. It needs no Airflow, no MongoDB and no network:

```
> python -m cspipeline.demo
CSPipeline demo. A made-up API with 47 opinions, 10 to a page. Nothing here uses the network.

1. Paging    5 pages read. 47 ids queued in 5 batches: 10, 10, 9, 9, 9.
2. Extract   batch 1: 10 fetched
             batch 2: 10 fetched
             batch 3: 9 fetched
             batch 4: 9 fetched
             batch 5: 8 fetched, 1 set aside
3. Transform batch 1: 10 documents
             batch 2: 10 documents
             batch 3: 9 documents
             batch 4: 9 documents
             batch 5: 8 documents

Result       46 documents saved. 1 set aside:
               1010 (extract): The API says it is gone (status 404).
             The queues are empty. 52 requests made.

One of the documents:
{
  "metadata": {
    "api_id": 1001,
    "api_resource_url": "https://api.example.test/v4/opinions/1001/",
    "api_date_modified": "2026-12-01T14:30:00-08:00",
    "court_from": "",
    "citations": [],
    "created": "2026-11-01T09:00:00-08:00",
    "pages": 3,
    "document_type": "010combined",
    "case_type": "",
    "retrieved": "2026-12-22T02:21:42.428417+00:00"
  },
  "content": {
    "document_title": "",
    "document_text": "Sample opinion 1001. This text is made up for testing and is not a court's."
  },
  "_id": "a0e0bd79-f6d2-592f-af05-77cc255a6422"
}
```

The stages are the same code the Airflow tasks run. Only the API and the database are stand-ins. On Windows, `py` works in place of `python`.

Real APIs limit how many requests they take. With `--rate-limit`, the made-up one does too, and a stopped task carries on from its queue:

```
> python -m cspipeline.demo --rate-limit 30
CSPipeline demo. A made-up API with 47 opinions, 10 to a page. Nothing here uses the network.

1. Paging    5 pages read. 47 ids queued in 5 batches: 10, 10, 9, 9, 9.
2. Extract   batch 1: 10 fetched
             batch 2: 10 fetched
             batch 3: stopped. The API said to slow down. 5 done in batch Demo3; 4 still queued.
                      Airflow tries the task again after a wait. The limit has eased:
             batch 3: 4 more fetched
             batch 4: 9 fetched
             batch 5: 8 fetched, 1 set aside
3. Transform batch 1: 10 documents
             batch 2: 10 documents
...
```

## The document it produces

Every source is turned into this one shape. A mapping says which field of the source each field comes from; `cspipeline/courtlistener/defaults.py` has the one for CourtListener.

- **\_id**: our own id, worked out from the fields that identify the source record, so the same record always gets the same id.
- **metadata**: data about the source document.
  - **api\_id**: the id the API gives it.
  - **api\_resource\_url**: a direct link to it.
  - **api\_date\_modified**: when it last changed.
  - **court\_from**: the issuing court.
  - **citations**: the documents it cites, where the source lists them.
  - **created**: when it was first created.
  - **retrieved**: when we fetched it.
  - **pages**: the number of pages.
  - **document\_type**: what kind of document it is.
  - **case\_type**: what type of case it was written for.
- **content**: the document itself.
  - **document\_title**
  - **document\_text**

## Run it on Airflow

It is written for Airflow 3 and tested on 3.4.1, with the HTTP and MongoDB providers. It keeps to imports that Airflow 2.7 and later also have, but it is not tested there.

```
pip install "apache-airflow==3.4.1" apache-airflow-providers-http apache-airflow-providers-mongo --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-3.12.txt"
pip install .
```

Then give Airflow two connections:

| Connection id | Type | What to put in it |
| --- | --- | --- |
| `default_api` | HTTP | Host `https://www.courtlistener.com/api/rest/v4`, and in Extra, `{"Authorization": "Token <your token>"}`. Airflow sends what is in Extra as headers. |
| `default_mongo` | MongoDB | Where your MongoDB is. The pipeline uses a database named `courts`. |

And put one of the files from [examples](examples) in Airflow's dags folder:

| File | What it is |
| --- | --- |
| `court_listener_static.py` | The daily pipeline, written out task by task. |
| `court_listener_built.py` | The same pipeline, built by one call to `court_listener_dag()`. |
| `court_listener_bulk_init.py` | A first load from opinions already saved as files, which makes no requests. |

[docker/README.md](docker/README.md) does all of this with Docker, step by step: it builds an image with the package in it, adds a MongoDB and the two connections, and runs the pipeline.

### CourtListener's limits

A free CourtListener account may make 5 requests a minute, 50 an hour and 125 a day, and every request needs a token. The pipeline makes one request for each page of the listing and one for each opinion, so a free account can load about a hundred opinions a day. That is enough to see it work. Keeping a complete copy needs a larger allowance, which a Free Law Project membership can give.

Three settings keep a run inside the limits. The examples are set for a free account:

| Setting | What it does | For a free account |
| --- | --- | --- |
| `number_of_batches` | How many extract tasks ask at the same time. | 1 |
| `request_pause` | Seconds each task waits between requests. | 13 |
| `max_items` | The most opinions to queue in one run. | 40 |

When an API says to slow down, it usually says for how long. For a short wait, up to `rate_limit_wait` seconds (90 in the examples), the task waits and carries on from where it was. For a long one it stops, Airflow tries it again later, and nothing already queued is lost.

## The parts

Everything here can be imported from `cspipeline`, as in 2021.

| Name | What it is |
| --- | --- |
| `APIPagingOperator` | The paging task. It is given the endpoint and four small functions that read the API's answers: `parser` (the ids on a page), `check_more` (is there another page?), `next_page` (where is it?) and, optionally, `response_count` (how many results?). |
| `APISinglePageOperator` | The same, for an API that lists everything in one answer. |
| `NoDataOperator` | The check after paging. It is Airflow's own ShortCircuitOperator with the question filled in. |
| `extract` | The function an extract task calls, with its batch's id. |
| `transform` | The function a transform task calls, with its batch's id, the mapping and the unique keys. |
| `local_batch`, `local_transform` | The same two steps for responses saved as files. |
| `construct_paging_dag` | Builds the whole DAG for any API from those pieces. |
| `court_listener_dag` | Builds it for CourtListener, with everything filled in. |

### Using it for another API

Write the four functions for that API, a mapping and the list of fields that identify a record, and hand them to `construct_paging_dag`:

```python
from cspipeline import construct_paging_dag

dag = construct_paging_dag(
    dag_id="Books_Daily",
    paging_kwargs={
        "endpoint": "books/",
        "parser": lambda page: [book["isbn"] for book in page["items"]],
        "check_more": lambda page: page["next"] is not None,
        "next_page": lambda page: page["next"],
        "http_conn_id": "books_api",
        "mongo_conn_id": "default_mongo",
    },
    key_map={"metadata": {"api_id": "isbn"}, "content": {"document_title": "title", "document_text": "summary"}},
    key_list=["isbn"],
    schedule="@daily",
    extract_kwargs={"endpoint": "books/{api_id}/"},
)
```

In a mapping, a source field is named by its key, wherever it sits in the response. When a key appears more than once, a dotted path such as `"publisher.name"` says which one.

## Decisions worth pointing out

- **The logic is apart from Airflow.** `cspipeline/core` is plain Python that imports no Airflow, no MongoDB and no HTTP library. It is given a function that makes requests and a store that holds the queues. The Airflow operators are a thin layer over it. That is what lets the whole pipeline run in the demo and in the tests.
- **A task takes one item at a time from its queue.** If it stops part way, for any reason, what it had not taken is still queued, and the next attempt carries on from there.
- **Doing anything twice changes nothing.** A page read twice queues its ids once. A record fetched twice keeps one response. A document transformed twice replaces itself, because its id is worked out from the record.
- **Nothing is retried for ever.** An id that fails is tried three times and then set aside in a `failed` collection with the reason. One that the API says is gone is set aside at once.
- **Being told to slow down is not a failure.** No record is blamed for it and nothing is lost. See the limits above.
- **Batches are dealt in turn**, 1, 2, 3 and round again. That needs no total up front, which matters now that CourtListener no longer gives one in its answers.
- **A next page is only followed back to the same site.** An API's answer cannot send the pipeline, and the token it carries, somewhere else.

## Tests

```
pip install requests
python -m unittest
```

The pipeline needs nothing installed. The tests use `requests` to make real requests to a web server they start on this computer.

| Tests | What they check |
| --- | --- |
| `test_mapping.py` | Finding a field whatever order the keys come in, building a document, and ids that never collide. |
| `test_store.py` | One set of rules for a store, run against the in-memory store and the MongoDB store. |
| `test_paging.py` | Every id queued once, across pages, retries and both forms of the API's total. |
| `test_extract.py` | Records that are gone, that fail and recover, that never work, and a rate limit. |
| `test_transform.py` | Documents saved and replaced, records that cannot be transformed, and loading from files. |
| `test_end_to_end.py` | The whole pipeline in memory and over real HTTP, and the demo. |
| `test_airflow_layer.py` | The DAG builders, the operators, the task functions and the example files. |
| `test_docker_files.py` | The Docker files agree with the code: versions, connection names and the database login. |
| `test_real_services.py` | The same tasks with the real Airflow hooks and a real MongoDB. |

Where Airflow is not installed, the tests of the Airflow layer run against stand-ins for it, and the tests that need a real MongoDB skip themselves. On GitHub, a second job installs Airflow, starts a MongoDB, and runs everything again with nothing standing in. That job fails if any test is skipped.

[docker/README.md](docker/README.md) has a step that runs these tests inside the Docker image, where Airflow is the real one.

## How it is put together

| Folder or file | What it is for |
| --- | --- |
| `cspipeline/core/` | The pipeline in plain Python: the three stages, the mapping, the batching, the stores and the request code. |
| `cspipeline/courtlistener/` | What the pipeline needs to know about CourtListener: its addresses, the mapping, and the functions that read its answers. |
| `cspipeline/operators/` | The Airflow operators and task functions. |
| `cspipeline/dag_creation/` | The two functions that build a whole DAG. |
| `cspipeline/sample.py`, `cspipeline/demo.py` | The made-up API, and the demo that runs on it. |
| `examples/` | DAG files to put in Airflow's dags folder. |
| `docker/` | A Dockerfile, what to add to Airflow's own Docker setup, and a step-by-step guide. |
| `outline/` | The team's design notes from 2021, kept as they were. |

## Limits

- With a free CourtListener account it loads a sample each day, not everything. See the limits above.
- `court_from`, `case_type` and `document_title` are stored empty for CourtListener. They belong to an opinion's cluster and docket, which would take further requests for each opinion.
- Each run lists what changed in the last day. An opinion that two runs both list is fetched twice, and saved once.
- Paging that is stopped by a long wait starts again from the first page. Within `max_items` that is a handful of requests.
- MongoDB is the only database. A store is five methods, so another could be added.

## Licence

MIT. See [LICENSE](LICENSE), which names all eight authors.
