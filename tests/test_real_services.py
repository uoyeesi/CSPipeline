"""The pipeline with nothing replaced: the real Airflow hooks, a real MongoDB, and real HTTP.

Everything else in the tests swaps the two Airflow connections for something
in memory. This file does not. It is the proof that the thin layer over Airflow
really fits Airflow.

It needs Airflow with its HTTP and Mongo providers installed, and the address
of a MongoDB in CSPIPELINE_TEST_MONGO_URI. GitHub Actions provides both, and so
does the Docker setup in this repository. Where either is missing, these tests
are skipped. The API is still the made-up one, served on this computer:
CourtListener itself is never called by any test.

The tests keep to a database of their own and delete it afterwards. They never
touch `courts`, where the pipeline keeps its documents.
"""
import json
import os
import re
import unittest
from pathlib import Path
from urllib.parse import parse_qsl, unquote, urlsplit

from cspipeline import courtlistener as cl

from . import REAL_AIRFLOW
from .server import LocalApi

MONGO_URI = os.environ.get("CSPIPELINE_TEST_MONGO_URI")
DATABASE = "cspipeline_real_services_test"


def airflow_connection_for(mongo_uri: str) -> dict:
    """The Airflow connection that reaches the same MongoDB as an address such as
    mongodb://user:password@host:27017/?authSource=admin

    The options after the ? matter. A login that belongs to the admin database
    is refused without authSource=admin, and that is the login the Docker setup has.
    """
    where = urlsplit(mongo_uri)
    connection = {"conn_type": "mongo", "host": where.hostname, "port": where.port or 27017}
    if where.username:
        connection.update(login=unquote(where.username), password=unquote(where.password or ""))
    options = dict(parse_qsl(where.query))
    if options:
        connection["extra"] = options
    return connection


class TheConnectionMadeFromAnAddress(unittest.TestCase):
    """These run everywhere. They check the one piece of this file that can be checked without Airflow."""

    def test_a_plain_address_as_on_github(self):
        self.assertEqual(airflow_connection_for("mongodb://localhost:27017"),
                         {"conn_type": "mongo", "host": "localhost", "port": 27017})

    def test_no_port_means_the_usual_one(self):
        self.assertEqual(airflow_connection_for("mongodb://db.example.test")["port"], 27017)

    def test_a_login_and_its_options_are_kept(self):
        made = airflow_connection_for("mongodb://app:p%40ss%3Aword@db.example.test:27018/?authSource=admin&tls=true")

        self.assertEqual(made, {"conn_type": "mongo", "host": "db.example.test", "port": 27018, "login": "app",
                                "password": "p@ss:word", "extra": {"authSource": "admin", "tls": "true"}})

    def test_the_docker_setups_address_gives_exactly_the_connection_its_worker_uses(self):
        # So running these tests against the Docker setup's MongoDB tests the very connection the pipeline runs on.
        override = Path(__file__).resolve().parent.parent.joinpath("docker", "docker-compose.override.yaml").read_text(encoding="utf-8")
        the_workers = json.loads(re.search(r"AIRFLOW_CONN_DEFAULT_MONGO: '(.*)'", override).group(1))

        self.assertEqual(airflow_connection_for("mongodb://root:rootpassword@mongo:27017/?authSource=admin"), the_workers)


class Messages:
    def __init__(self):
        self.pushed = {}

    def xcom_push(self, key, value):
        self.pushed[key] = value

    def xcom_pull(self, task_ids=None, key=None):
        return self.pushed.get(key) if task_ids == "start_op" else None


@unittest.skipUnless(REAL_AIRFLOW and MONGO_URI,
                     "needs the real Airflow, and a MongoDB whose address is in CSPIPELINE_TEST_MONGO_URI")
class RealHooksAndARealDatabase(unittest.TestCase):
    def setUp(self):
        import pymongo

        self.client = pymongo.MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
        self.client.drop_database(DATABASE)
        self.addCleanup(self.client.close)
        self.addCleanup(self.client.drop_database, DATABASE)

        # Airflow reads a connection from an environment variable named after its id.
        os.environ["AIRFLOW_CONN_DEFAULT_MONGO"] = json.dumps(airflow_connection_for(MONGO_URI))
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
