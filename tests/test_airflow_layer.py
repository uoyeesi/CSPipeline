"""The Airflow layer: the DAG builders, the operators and the task functions.

Where Airflow is installed these use it. Where it is not, they use the
stand-ins in fake_airflow.py, which prove this project's own code hangs
together but not that it matches Airflow. The connections are replaced in both
cases: test_real_services.py is where real hooks meet a real database.
"""
import json
import os
import runpy
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import cspipeline
from cspipeline import courtlistener as cl
from cspipeline._airflow import DAG, BaseOperator, PythonOperator, ShortCircuitOperator
from cspipeline.core.errors import RequestFailed
from cspipeline.core.http import Reply
from cspipeline.core.store import DOCUMENTS, FAILED, IDS, LOCAL, RESULTS, MemoryStore
from cspipeline.dag_creation import construct_paging_dag, court_listener_dag
from cspipeline.dag_creation.courtlistener_dag import default_paging_args
from cspipeline.operators import (APIPagingOperator, APISinglePageOperator, NoDataOperator, extract, local_batch,
                                  local_transform, transform)
from cspipeline.sample import SampleApi

from . import REAL_AIRFLOW

ROOT = Path(__file__).resolve().parent.parent
START = __import__("datetime").datetime(2021, 1, 1, tzinfo=__import__("datetime").timezone.utc)


class Messages:
    """Stands in for the task instance: remembers what tasks tell each other."""

    def __init__(self):
        self.pushed = {}

    def xcom_push(self, key, value):
        self.pushed[key] = value

    def xcom_pull(self, task_ids=None, key=None):
        return self.pushed.get((task_ids, key))


class Fetcher:
    """What the HTTP hook adapter returns: a fetch function that knows its base address."""

    def __init__(self, api):
        self.api, self.base_url = api, api.base_url

    def __call__(self, endpoint, params=None):
        return self.api(endpoint, params)


class ClosableStore(MemoryStore):
    closed = 0

    def close(self):
        self.closed += 1


class WithConnectionsReplaced(unittest.TestCase):
    """Gives every test a made-up API and an in-memory store in place of the two Airflow connections."""

    def setUp(self):
        self.api = SampleApi(opinions=23, page_size=10)
        self.store = ClosableStore()
        self.asked_for = {}

        def http_fetcher(http_conn_id, headers=None, options=None, pause=0.0, rate_limit_wait=0.0):
            self.asked_for["http"] = dict(http_conn_id=http_conn_id, headers=headers, options=options, pause=pause,
                                          rate_limit_wait=rate_limit_wait)
            return Fetcher(self.api)

        def mongo_store(mongo_conn_id, database="courts"):
            self.asked_for["mongo"] = dict(mongo_conn_id=mongo_conn_id, database=database)
            return self.store

        for name, replacement in (("http_fetcher", http_fetcher), ("mongo_store", mongo_store)):
            patcher = mock.patch(f"cspipeline.operators._hooks.{name}", replacement)
            patcher.start()
            self.addCleanup(patcher.stop)

    def paging(self, kind=APIPagingOperator, dag_id="Daily", **changes):
        settings = dict(task_id="start_op", endpoint=cl.ENDPOINT, parser=cl.parser, response_count=cl.response_count,
                        response_valid=cl.response_valid, query_builder=cl.daily_query, number_of_batches=5,
                        http_conn_id="default_api", mongo_conn_id="default_mongo", batch_name=dag_id)
        if kind is APIPagingOperator:
            settings.update(check_more=cl.check_more, next_page=cl.next_page)
        settings.update(changes)
        return kind(dag=DAG(dag_id=dag_id, schedule=None, start_date=START), **settings)


class BuildingTheDag(unittest.TestCase):
    def edges(self, dag):
        return sorted((task.task_id, below) for task in dag.task_dict.values() for below in task.downstream_task_ids)

    def test_the_general_builder_builds_the_whole_pipeline(self):
        # The fault this replaces: it failed the moment it was called, because its own
        # tasks were given the names of the functions they were meant to call.
        dag = construct_paging_dag("Daily", dict(default_paging_args), cl.COURT_LISTENER_MAPPING, cl.COURT_LISTENER_KEY_LIST)

        self.assertEqual(dag.dag_id, "Daily")
        self.assertEqual(sorted(dag.task_dict), sorted(
            ["start_op", "no_data"] + [f"extract_op_{n}" for n in range(1, 6)] + [f"transform_op_{n}" for n in range(1, 6)]))
        self.assertEqual(self.edges(dag), sorted(
            [("start_op", "no_data")] + [("no_data", f"extract_op_{n}") for n in range(1, 6)]
            + [(f"extract_op_{n}", f"transform_op_{n}") for n in range(1, 6)]))

    def test_the_courtlistener_builder_builds_it_with_courtlistener_settings(self):
        # The fault this replaces: it called the general builder with names it does not have.
        dag = court_listener_dag()

        self.assertEqual(dag.dag_id, "CourtListener_Daily")
        self.assertEqual(len(dag.task_dict), 12)
        start = dag.task_dict["start_op"]
        self.assertIsInstance(start, APIPagingOperator)
        self.assertEqual((start.endpoint, start.batch_name, start.number_of_batches), ("opinions/", "CourtListener_Daily", 5))
        self.assertIs(start.parser, cl.parser)
        self.assertIs(start.query_builder, cl.daily_query)
        self.assertEqual((start.http_conn_id, start.mongo_conn_id), ("default_api", "default_mongo"))
        self.assertEqual(start.rate_limit_wait, 90, "long enough to wait out CourtListener's per-minute limit")

    def test_each_extract_and_transform_task_is_given_its_own_batch(self):
        dag = court_listener_dag(number_of_batches=3)

        for number in (1, 2, 3):
            pull, shape = dag.task_dict[f"extract_op_{number}"], dag.task_dict[f"transform_op_{number}"]
            self.assertIsInstance(pull, PythonOperator)
            self.assertIs(pull.python_callable, extract)
            self.assertEqual(list(pull.op_args), [f"CourtListener_Daily{number}"])
            self.assertEqual(pull.op_kwargs["endpoint"], "opinions/{api_id}/")
            self.assertIs(shape.python_callable, transform)
            self.assertEqual(list(shape.op_args), [f"CourtListener_Daily{number}", cl.COURT_LISTENER_MAPPING, cl.COURT_LISTENER_KEY_LIST])

    def test_everything_handed_to_the_python_tasks_is_plain_data(self):
        # Airflow stores a copy of these arguments with the DAG. A function among them would be
        # stored as text with a memory address in it, different each time the file is read.
        for dag in (court_listener_dag(dag_id="PlainData"),
                    court_listener_dag(dag_id="PlainDataFree", number_of_batches=1, request_pause=13, max_items=40)):
            for task in dag.task_dict.values():
                if isinstance(task, PythonOperator) and not isinstance(task, ShortCircuitOperator):
                    self.assertEqual(json.loads(json.dumps([list(task.op_args), dict(task.op_kwargs)])),
                                     [list(task.op_args), dict(task.op_kwargs)], task.task_id)

    def test_the_number_of_batches_decides_the_number_of_tasks(self):
        for batches in (1, 2, 8):
            dag = court_listener_dag(dag_id=f"Sized{batches}", number_of_batches=batches)
            self.assertEqual(len(dag.task_dict), 2 + 2 * batches)
            self.assertEqual(dag.task_dict["start_op"].number_of_batches, batches)

    def test_the_connections_named_for_the_first_task_are_used_by_the_others(self):
        dag = court_listener_dag(dag_id="OtherConnections", paging_args={"http_conn_id": "my_api", "mongo_conn_id": "my_mongo"})

        self.assertEqual(dag.task_dict["start_op"].http_conn_id, "my_api")
        self.assertEqual(dag.task_dict["extract_op_1"].op_kwargs["http_conn_id"], "my_api")
        self.assertEqual(dag.task_dict["extract_op_1"].op_kwargs["mongo_conn_id"], "my_mongo")
        self.assertEqual(dag.task_dict["transform_op_1"].op_kwargs, {"mongo_conn_id": "my_mongo"})

    def test_settings_for_a_free_account_reach_every_task_that_makes_requests(self):
        dag = court_listener_dag(dag_id="FreeAccount", number_of_batches=1, request_pause=13, max_items=40)

        start = dag.task_dict["start_op"]
        self.assertEqual((start.request_pause, start.max_items), (13, 40))
        self.assertEqual(dag.task_dict["extract_op_1"].op_kwargs["request_pause"], 13)
        self.assertEqual(dag.task_dict["extract_op_1"].op_kwargs["rate_limit_wait"], 90)

    def test_building_one_dag_does_not_change_the_defaults_for_the_next(self):
        before = dict(default_paging_args)

        court_listener_dag(dag_id="First", paging_args={"endpoint": "clusters/"}, max_items=5)
        second = court_listener_dag(dag_id="Second")

        self.assertEqual(default_paging_args, before)
        self.assertEqual((second.task_dict["start_op"].endpoint, second.task_dict["start_op"].max_items), ("opinions/", None))

    def test_a_number_of_batches_inside_the_paging_settings_cannot_disagree_with_the_dags(self):
        dag = construct_paging_dag("Agree", {**default_paging_args, "number_of_batches": 9}, cl.COURT_LISTENER_MAPPING,
                                   cl.COURT_LISTENER_KEY_LIST, number_of_batches=2)

        self.assertEqual((dag.task_dict["start_op"].number_of_batches, len(dag.task_dict)), (2, 6))

    def test_the_no_data_check_sits_between_paging_and_everything_else(self):
        dag = court_listener_dag(dag_id="Gate", number_of_batches=2)
        gate = dag.task_dict["no_data"]

        self.assertIsInstance(gate, NoDataOperator)
        self.assertIsInstance(gate, ShortCircuitOperator, "it is Airflow's own short-circuit, not a copy of it")
        self.assertEqual(gate.upstream_task_id, "start_op")
        self.assertEqual(set(gate.upstream_task_ids), {"start_op"})


class ThePagingOperators(WithConnectionsReplaced):
    def test_it_queues_every_id_and_says_how_many(self):
        messages = Messages()

        count = self.paging().execute({"ti": messages})

        self.assertEqual(count, 23)
        self.assertEqual(self.store.count(IDS), 23)
        self.assertEqual([self.store.count(IDS, f"Daily{n}") for n in range(1, 6)], [5, 5, 5, 4, 4])
        self.assertEqual(messages.pushed, {}, "there is work to do, so no skip message")

    def test_with_nothing_new_it_leaves_the_skip_message(self):
        self.api = SampleApi(opinions=0)
        messages = Messages()

        count = self.paging().execute({"ti": messages})

        self.assertEqual((count, self.store.count(IDS)), (0, 0))
        self.assertEqual(messages.pushed, {"skip": True})

    def test_the_single_page_operator_reads_one_page(self):
        count = self.paging(kind=APISinglePageOperator).execute({"ti": Messages()})

        self.assertEqual((count, self.api.requests), (10, 1))

    def test_the_connection_ids_and_request_settings_reach_the_hooks(self):
        self.paging(http_conn_id="my_api", mongo_conn_id="my_mongo", header={"X-Test": "1"}, options={"timeout": 5},
                    request_pause=13, rate_limit_wait=90, database="elsewhere").execute({"ti": Messages()})

        self.assertEqual(self.asked_for["http"], dict(http_conn_id="my_api", headers={"X-Test": "1"}, options={"timeout": 5},
                                                      pause=13, rate_limit_wait=90))
        self.assertEqual(self.asked_for["mongo"], dict(mongo_conn_id="my_mongo", database="elsewhere"))

    def test_the_store_is_closed_whether_paging_works_or_not(self):
        self.paging().execute({"ti": Messages()})
        self.assertEqual(self.store.closed, 1)

        self.api = SampleApi(opinions=23, limit=0)
        with self.assertRaises(Exception):
            self.paging(dag_id="Again").execute({"ti": Messages()})
        self.assertEqual(self.store.closed, 2)

    def test_without_a_batch_name_the_dags_id_is_used(self):
        self.paging(dag_id="NamedByDag", batch_name=None).execute({"ti": Messages()})

        self.assertEqual({e["batch_id"][:-1] for e in self.store.all(IDS)}, {"NamedByDag"})

    def test_a_limit_on_items_is_respected(self):
        self.assertEqual(self.paging(max_items=7).execute({"ti": Messages()}), 7)

    def test_they_are_airflow_operators(self):
        for kind in (APIPagingOperator, APISinglePageOperator):
            self.assertTrue(issubclass(kind, BaseOperator))


class TheNoDataCheck(unittest.TestCase):
    def gate(self, **settings):
        dag = DAG(dag_id=f"Gate{len(settings)}{id(self)}", schedule=None, start_date=START)
        first = PythonOperator(task_id="start_op", python_callable=lambda: None, dag=dag)
        other = PythonOperator(task_id="other_start", python_callable=lambda: None, dag=dag)
        gate = NoDataOperator(task_id="no_data", dag=dag, **settings)
        first >> gate
        other >> gate
        return gate

    def messages(self, **skips):
        messages = Messages()
        messages.pushed = {(task_id, "skip"): value for task_id, value in skips.items()}
        return messages

    def test_work_found_lets_the_tasks_downstream_run(self):
        gate = self.gate(upstream_task_id="start_op")

        self.assertTrue(gate.python_callable(ti=self.messages(), task=gate))

    def test_the_skip_message_stops_them(self):
        gate = self.gate(upstream_task_id="start_op")

        self.assertFalse(gate.python_callable(ti=self.messages(start_op=True), task=gate))

    def test_only_the_task_it_was_told_to_watch_counts(self):
        gate = self.gate(upstream_task_id="start_op")

        self.assertTrue(gate.python_callable(ti=self.messages(other_start=True), task=gate))

    def test_told_nothing_it_watches_every_task_directly_upstream(self):
        gate = self.gate()

        self.assertTrue(gate.python_callable(ti=self.messages(), task=gate))
        self.assertFalse(gate.python_callable(ti=self.messages(other_start=True), task=gate))
        self.assertFalse(gate.python_callable(ti=self.messages(start_op=True), task=gate))


class TheTaskFunctions(WithConnectionsReplaced):
    def test_paging_then_extract_then_transform_ends_with_documents(self):
        self.api = SampleApi(opinions=23, page_size=10, gone=[1004])
        self.paging(number_of_batches=2).execute({"ti": Messages()})

        fetched = [extract(f"Daily{n}", endpoint=cl.DETAIL_ENDPOINT, response_valid=cl.response_valid) for n in (1, 2)]
        shaped = [transform(f"Daily{n}", cl.COURT_LISTENER_MAPPING, cl.COURT_LISTENER_KEY_LIST) for n in (1, 2)]

        self.assertEqual((sum(fetched), sum(shaped)), (22, 22))
        self.assertEqual((self.store.count(DOCUMENTS), self.store.count(FAILED)), (22, 1))
        self.assertEqual(self.store.count(IDS) + self.store.count(RESULTS), 0)
        self.assertEqual(self.store.closed, 5, "each task closed its connection")

    def test_the_built_dags_own_tasks_do_the_same_when_called_in_order(self):
        dag = court_listener_dag(dag_id="RunInOrder", number_of_batches=2, rate_limit_wait=0)
        tasks = dag.task_dict

        tasks["start_op"].execute({"ti": Messages()})
        for name in ("extract_op_1", "extract_op_2", "transform_op_1", "transform_op_2"):
            tasks[name].python_callable(*tasks[name].op_args, **tasks[name].op_kwargs)

        self.assertEqual(sorted(d["metadata"]["api_id"] for d in self.store.all(DOCUMENTS)), list(range(1001, 1024)))

    def test_extract_passes_its_settings_on(self):
        self.store.put(IDS, [{"api_id": "1001", "batch_id": "D1", "attempts": 0}])

        extract("D1", http_conn_id="my_api", mongo_conn_id="my_mongo", request_pause=13, rate_limit_wait=90,
                header={"X-Test": "1"}, database="elsewhere")

        self.assertEqual(self.asked_for["http"], dict(http_conn_id="my_api", headers={"X-Test": "1"}, options=None, pause=13,
                                                      rate_limit_wait=90))
        self.assertEqual(self.asked_for["mongo"], dict(mongo_conn_id="my_mongo", database="elsewhere"))

    def test_extract_only_ever_uses_get(self):
        with self.assertRaisesRegex(ValueError, "only ever fetched with GET, not POST"):
            extract("D1", method="POST")

    def test_transform_uses_the_connection_it_is_given(self):
        # The fault this replaces: the connection was named with an argument the Mongo hook no
        # longer has, so it was silently ignored and Airflow's default connection used instead.
        transform("D1", cl.COURT_LISTENER_MAPPING, cl.COURT_LISTENER_KEY_LIST, mongo_conn_id="my_mongo")

        self.assertEqual(self.asked_for["mongo"], dict(mongo_conn_id="my_mongo", database="courts"))

    def test_the_store_is_closed_when_a_task_function_fails(self):
        with self.assertRaises(ValueError):
            transform("D1", {}, [])

        self.assertEqual(self.store.closed, 1)

    def test_loading_from_files(self):
        with tempfile.TemporaryDirectory() as folder:
            for number, opinion in list(self.api.opinions.items())[:6]:
                Path(folder, f"{number}.json").write_text(json.dumps(opinion), encoding="utf-8")

            queued = local_batch("files_", 4, 2, folder)
            shaped = [local_transform(f"files_{n}", cl.COURT_LISTENER_MAPPING, cl.COURT_LISTENER_KEY_LIST) for n in (1, 2)]

        self.assertEqual((queued, shaped, self.store.count(DOCUMENTS), self.store.count(LOCAL)), (6, [4, 2], 6, 0))


# These test the two adapters against the stand-in hooks, so they only exist where the stand-ins
# are in use. With the real Airflow, test_real_services.py tests the same adapters against the real hooks.
if not REAL_AIRFLOW:
    class TheHookAdapters(unittest.TestCase):
        def setUp(self):
            from . import fake_airflow
            from .fake_mongo import FakeClient

            self.client = FakeClient()
            fake_airflow.HttpHook.connections = {"default_api": {"host": "https://api.example.test/v4",
                                                                 "extra": {"Authorization": "Token made-up-token"}}}
            fake_airflow.MongoHook.clients = {"default_mongo": self.client}

        def test_the_http_adapter_takes_the_address_and_headers_from_the_connection(self):
            from cspipeline.operators._hooks import http_fetcher

            fetch = http_fetcher("default_api", headers={"X-Test": "1"}, options={"verify": False}, pause=13, rate_limit_wait=90)

            self.assertEqual(fetch.base_url, "https://api.example.test/v4")
            self.assertEqual((fetch.session.headers["Authorization"], fetch.session.headers["X-Test"]), ("Token made-up-token", "1"))
            self.assertEqual((fetch.pause, fetch.rate_limit_wait, fetch.options["verify"], fetch.options["timeout"]), (13, 90, False, 30.0))

        def test_the_mongo_adapter_uses_the_database_named_and_closes_the_client(self):
            from cspipeline.operators._hooks import mongo_store

            store = mongo_store("default_mongo", "courts")
            store.put(IDS, [{"api_id": "1", "batch_id": "D1"}])
            store.close()

            self.assertEqual(self.client["courts"]["ids_to_update"].count_documents({}), 1)
            self.assertTrue(self.client.closed)

        def test_a_connection_that_does_not_exist_is_an_error_not_a_silent_default(self):
            from cspipeline.operators._hooks import http_fetcher, mongo_store

            with self.assertRaises(LookupError):
                http_fetcher("no_such_api")
            with self.assertRaises(LookupError):
                mongo_store("no_such_mongo")


class TheExampleFiles(unittest.TestCase):
    def dags_in(self, name):
        made = runpy.run_path(str(ROOT / "examples" / name))
        return {value.dag_id: value for value in made.values() if isinstance(value, DAG)}

    def test_the_hand_written_example_defines_the_daily_pipeline(self):
        dags = self.dags_in("court_listener_static.py")

        self.assertEqual(list(dags), ["CourtListener_Daily"])
        tasks = dags["CourtListener_Daily"].task_dict
        self.assertEqual(sorted(tasks), ["extract_op_1", "no_data", "start_op", "transform_op_1"])
        self.assertEqual((tasks["start_op"].request_pause, tasks["start_op"].max_items, tasks["start_op"].number_of_batches), (13, 40, 1))
        self.assertEqual(set(tasks["no_data"].downstream_task_ids), {"extract_op_1"})
        self.assertEqual(set(tasks["extract_op_1"].downstream_task_ids), {"transform_op_1"})

    def test_the_built_example_defines_the_same_pipeline_in_one_call(self):
        dags = self.dags_in("court_listener_built.py")

        self.assertEqual(list(dags), ["CourtListener_Daily_Built"])
        self.assertEqual(sorted(dags["CourtListener_Daily_Built"].task_dict), ["extract_op_1", "no_data", "start_op", "transform_op_1"])

    def test_the_examples_hand_only_plain_data_to_their_python_tasks(self):
        for name in ("court_listener_static.py", "court_listener_built.py", "court_listener_bulk_init.py"):
            for dag in self.dags_in(name).values():
                for task in dag.task_dict.values():
                    if isinstance(task, PythonOperator) and not isinstance(task, ShortCircuitOperator):
                        json.dumps([list(task.op_args), dict(task.op_kwargs)])     # raises if anything is not plain data

    def test_the_bulk_example_defines_one_batching_task_and_twelve_transforms(self):
        dags = self.dags_in("court_listener_bulk_init.py")

        tasks = dags["CourtListener_BulkInit"].task_dict
        self.assertEqual(len(tasks), 13)
        self.assertEqual(set(tasks["batching_op"].downstream_task_ids), {f"transform_op_{n}" for n in range(1, 13)})
        self.assertEqual(list(tasks["transform_op_7"].op_args)[0], "local_batch_7")


class ThePackage(unittest.TestCase):
    def test_the_old_names_still_come_straight_from_the_package(self):
        from cspipeline import operators

        self.assertIs(cspipeline.APIPagingOperator, operators.APIPagingOperator)
        self.assertIs(cspipeline.NoDataOperator, NoDataOperator)
        self.assertIs(cspipeline.construct_paging_dag, construct_paging_dag)
        self.assertIs(cspipeline.court_listener_dag, court_listener_dag)
        self.assertTrue(callable(cspipeline.extract) and callable(cspipeline.transform) and callable(cspipeline.local_batch))
        self.assertIs(cspipeline.parser, cl.parser)
        self.assertEqual(cspipeline.COURT_LISTENER_KEY_LIST, ["resource_uri", "id"])
        for name in cspipeline.__all__:
            self.assertTrue(hasattr(cspipeline, name), name)

    def test_a_name_it_does_not_have_is_an_ordinary_error(self):
        with self.assertRaises(AttributeError):
            cspipeline.no_such_thing

    def test_without_airflow_the_core_and_the_demo_still_work_and_the_rest_says_why_not(self):
        # A fresh Python with nothing standing in for Airflow.
        code = ("import sys, cspipeline, cspipeline.core.paging, cspipeline.courtlistener, cspipeline.demo\n"
                "try:\n    import airflow\n    print('HAS AIRFLOW')\nexcept ImportError:\n"
                "    try:\n        import cspipeline.operators\n        print('IMPORTED')\n"
                "    except ImportError as problem:\n        print('REFUSED:', problem)\n"
                "print('demo:', cspipeline.demo.main(['--opinions', '3', '--gone', '0'], out=open(__import__('os').devnull, 'w')))")
        ran = subprocess.run([sys.executable, "-c", code], cwd=ROOT, capture_output=True, text=True, encoding="utf-8",
                             env={**os.environ, "PYTHONIOENCODING": "utf-8"})

        self.assertEqual(ran.returncode, 0, ran.stderr)
        self.assertIn("demo: 0", ran.stdout)
        if "HAS AIRFLOW" not in ran.stdout:
            self.assertIn("REFUSED: cspipeline.operators and cspipeline.dag_creation need Apache Airflow", ran.stdout)


if __name__ == "__main__":
    unittest.main()
