"""The pipeline with nothing replaced: the real Airflow hooks, a real MongoDB, and real HTTP.

Everything else in the tests swaps the two Airflow connections for something
in memory. This file does not. It is the proof that the thin layer over Airflow
really fits Airflow.

It needs Airflow with its HTTP and Mongo providers installed, and the address
of a MongoDB in CSPIPELINE_TEST_MONGO_URI. GitHub Actions provides both. Where
either is missing, these tests are skipped. The API is still the made-up one,
served on this computer: CourtListener itself is never called by any test.
"""
import json
import os
import unittest
from urllib.parse import urlsplit

from cspipeline import courtlistener as cl

from . import REAL_AIRFLOW
from .server import LocalApi

MONGO_URI = os.environ.get("CSPIPELINE_TEST_MONGO_URI")
DATABASE = "cspipeline_real_services_test"


class Messages:
    def __init__(self):
        self.pushed = {}

    def xcom_push(self, key, value):
        self.pushed[key] = value

    def xcom_pull(self, task_ids=None, key=None):
        return self.pushed.get(key) if task_ids == "start_op" else None


@unittest.skipUnless(REAL_AIRFLOW and MONGO_URI,
                     "needs the real Airflow and a MongoDB at CSPIPELINE_TEST_MONGO_URI; GitHub Actions has both")
class RealHooksAndARealDatabase(unittest.TestCase):
    def setUp(self):
        import pymongo

        self.client = pymongo.MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
        self.client.drop_database(DATABASE)
        self.addCleanup(self.client.close)
        self.addCleanup(self.client.drop_database, DATABASE)

        # Airflow reads a connection from an environment variable named after its id.
        where = urlsplit(MONGO_URI)
        mongo = {"conn_type": "mongo", "host": where.hostname, "port": where.port or 27017}
        if where.username:
            mongo.update(login=where.username, password=where.password)
        os.environ["AIRFLOW_CONN_DEFAULT_MONGO"] = json.dumps(mongo)
        self.addCleanup(os.environ.pop, "AIRFLOW_CONN_DEFAULT_MONGO", None)
        self.addCleanup(os.environ.pop, "AIRFLOW_CONN_DEFAULT_API", None)

    def connect_api(self, api):
        # The token goes in the connection's extra, which the HTTP hook sends as a header.
        os.environ["AIRFLOW_CONN_DEFAULT_API"] = json.dumps(
            {"conn_type": "http", "host": api.base_url, "extra": {"Authorization": "Token made-up-token"}})

    def build(self, batches=2):
        from cspipeline.dag_creation import construct_paging_dag
        from cspipeline.dag_creation.courtlistener_dag import default_paging_args

        return construct_paging_dag(
            "RealServices", {**default_paging_args, "database": DATABASE}, cl.COURT_LISTENER_MAPPING, cl.COURT_LISTENER_KEY_LIST,
            number_of_batches=batches,
            extract_kwargs={"endpoint": cl.DETAIL_ENDPOINT, "database": DATABASE},
            transform_kwargs={"database": DATABASE})

    def test_the_built_dag_runs_task_by_task_and_ends_with_documents_in_mongodb(self):
        with LocalApi(opinions=23, page_size=10, gone=[1005]) as api:
            self.connect_api(api)
            dag = self.build()
            messages = Messages()

            queued = dag.get_task("start_op").execute({"ti": messages})
            after_paging = self.client[DATABASE]["ids_to_update"].count_documents({})
            for name in ("extract_op_1", "extract_op_2", "transform_op_1", "transform_op_2"):
                task = dag.get_task(name)
                task.python_callable(*task.op_args, **task.op_kwargs)
            headers = list(api.headers)

        database = self.client[DATABASE]
        self.assertEqual((queued, after_paging, messages.pushed), (23, 23, {}))
        self.assertEqual(database["court_documents"].count_documents({}), 22)
        self.assertEqual([f["api_id"] for f in database["failed"].find()], ["1005"])
        self.assertEqual(database["ids_to_update"].count_documents({}) + database["results_to_transform"].count_documents({}), 0)
        document = database["court_documents"].find_one({"metadata.api_id": 1001})
        self.assertEqual(document["content"]["document_text"], "Sample opinion 1001. This text is made up for testing and is not a court's.")
        self.assertEqual(len(headers), 3 + 23)
        self.assertTrue(all(h.get("Authorization") == "Token made-up-token" for h in headers),
                        "the token in the connection's extra went with every request")

    def test_running_it_twice_leaves_the_same_documents(self):
        with LocalApi(opinions=12, page_size=5) as api:
            self.connect_api(api)
            for _ in range(2):
                dag = self.build(batches=1)
                dag.get_task("start_op").execute({"ti": Messages()})
                for name in ("extract_op_1", "transform_op_1"):
                    task = dag.get_task(name)
                    task.python_callable(*task.op_args, **task.op_kwargs)

        self.assertEqual(self.client[DATABASE]["court_documents"].count_documents({}), 12)

    def test_nothing_new_leaves_the_skip_message_and_the_check_stops_the_rest(self):
        with LocalApi(opinions=0) as api:
            self.connect_api(api)
            dag = self.build()
            messages = Messages()

            queued = dag.get_task("start_op").execute({"ti": messages})

        gate = dag.get_task("no_data")
        self.assertEqual((queued, messages.pushed), (0, {"skip": True}))
        self.assertFalse(gate.python_callable(ti=messages, task=gate))
        self.assertTrue(gate.python_callable(ti=Messages(), task=gate))


if __name__ == "__main__":
    unittest.main()
