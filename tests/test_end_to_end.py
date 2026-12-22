"""The whole pipeline, start to finish: in memory, and over real HTTP on this computer."""
import io
import unittest

import requests

from cspipeline import courtlistener as cl
from cspipeline.core.batching import batch_id
from cspipeline.core.errors import PipelineError, RateLimited, RequestFailed
from cspipeline.core.extract import extract_batch
from cspipeline.core.http import SessionFetcher
from cspipeline.core.paging import collect_ids
from cspipeline.core.store import DOCUMENTS, FAILED, IDS, RESULTS, MemoryStore
from cspipeline.core.transform import transform_batch
from cspipeline.demo import main as demo
from cspipeline.sample import SampleApi

from .server import LocalApi


def run_pipeline(fetch, store, base_url, batches=5, name="Daily"):
    """The three stages in order, as the DAG runs them. Returns the paging result."""
    found = collect_ids(fetch, cl.ENDPOINT, store, batch_name=name, number_of_batches=batches, parser=cl.parser,
                        query=cl.daily_query(), response_count=cl.response_count, check_more=cl.check_more,
                        next_page=cl.next_page, response_valid=cl.response_valid, base_url=base_url)
    for number in range(1, batches + 1):
        extract_batch(batch_id(name, number), fetch, store, response_valid=cl.response_valid)
        transform_batch(batch_id(name, number), cl.COURT_LISTENER_MAPPING, cl.COURT_LISTENER_KEY_LIST, store)
    return found


class InMemory(unittest.TestCase):
    def test_every_opinion_the_api_lists_becomes_a_document(self):
        api, store = SampleApi(opinions=47), MemoryStore()

        run_pipeline(api, store, api.base_url)

        self.assertEqual(sorted(d["metadata"]["api_id"] for d in store.all(DOCUMENTS)), list(range(1001, 1048)))
        self.assertEqual((store.count(IDS), store.count(RESULTS), store.count(FAILED)), (0, 0, 0))
        self.assertEqual(api.requests, 5 + 47, "one request a page and one a record")

    def test_for_any_number_of_opinions_pages_and_batches_nothing_is_lost(self):
        for opinions in (0, 1, 2, 9, 10, 11, 37, 100):
            for page_size in (1, 7, 10, 50):
                for batches in (1, 2, 5, 8):
                    if opinions / page_size > 60:
                        continue
                    with self.subTest(opinions=opinions, page_size=page_size, batches=batches):
                        api, store = SampleApi(opinions=opinions, page_size=page_size), MemoryStore()
                        run_pipeline(api, store, api.base_url, batches=batches)
                        self.assertEqual(store.count(DOCUMENTS), opinions)
                        self.assertEqual(store.count(IDS) + store.count(RESULTS) + store.count(FAILED), 0)

    def test_every_record_ends_up_either_saved_or_set_aside_with_a_reason(self):
        api = SampleApi(opinions=60, gone=[1003, 1040], broken=[1010], not_json=[1020], flaky={1030: 2, 1031: 1})
        store = MemoryStore()

        run_pipeline(api, store, api.base_url)

        saved = {d["metadata"]["api_id"] for d in store.all(DOCUMENTS)}
        aside = {int(f["api_id"]): f["reason"] for f in store.all(FAILED)}
        self.assertEqual(sorted(aside), [1003, 1010, 1020, 1040])
        self.assertEqual(saved | set(aside), set(range(1001, 1061)))
        self.assertFalse(saved & set(aside))
        self.assertTrue({1030, 1031} <= saved, "the ones that failed at first and then worked are saved")
        self.assertEqual(store.count(IDS) + store.count(RESULTS), 0)

    def test_running_it_twice_gives_the_same_documents_not_twice_as_many(self):
        api, store = SampleApi(opinions=30), MemoryStore()
        run_pipeline(api, store, api.base_url)
        first = {d["_id"]: d["content"] for d in store.all(DOCUMENTS)}

        run_pipeline(api, store, api.base_url)

        self.assertEqual({d["_id"]: d["content"] for d in store.all(DOCUMENTS)}, first)
        self.assertEqual(store.count(DOCUMENTS), 30)

    def test_a_changed_opinion_replaces_its_document(self):
        api, store = SampleApi(opinions=5), MemoryStore()
        run_pipeline(api, store, api.base_url)
        api.opinions[1003]["plain_text"] = "Corrected text."

        run_pipeline(api, store, api.base_url)

        documents = {d["metadata"]["api_id"]: d for d in store.all(DOCUMENTS)}
        self.assertEqual((len(documents), documents[1003]["content"]["document_text"]), (5, "Corrected text."))

    def test_a_rate_limit_stops_the_work_and_the_same_tasks_finish_it_later(self):
        api, store = SampleApi(opinions=40, limit=25), MemoryStore()
        collect_ids(api, cl.ENDPOINT, store, batch_name="Daily", number_of_batches=2, parser=cl.parser, check_more=cl.check_more,
                    next_page=cl.next_page, base_url=api.base_url)
        stops = 0
        for number in (1, 2):
            while True:
                try:
                    extract_batch(batch_id("Daily", number), api, store)
                    break
                except RateLimited:
                    stops += 1
                    api.reset_limit()       # time passes
            transform_batch(batch_id("Daily", number), cl.COURT_LISTENER_MAPPING, cl.COURT_LISTENER_KEY_LIST, store)

        self.assertGreaterEqual(stops, 1)
        self.assertEqual((store.count(DOCUMENTS), store.count(FAILED), store.count(IDS)), (40, 0, 0))
        fetched = [address for address in api.asked if "/opinions/1" in address]
        self.assertEqual(len(fetched) - stops, 40, "apart from the requests that were refused, each record was fetched once")

    def test_two_pipelines_can_share_one_store(self):
        api, store = SampleApi(opinions=12), MemoryStore()

        run_pipeline(api, store, api.base_url, batches=2, name="First")
        run_pipeline(api, store, api.base_url, batches=3, name="Second")

        self.assertEqual(store.count(DOCUMENTS), 12, "the same opinions, so the same documents")


class OverHttp(unittest.TestCase):
    """The same, with real requests to a web server on this computer."""

    def test_the_whole_pipeline(self):
        with LocalApi(opinions=33, page_size=10, gone=[1005]) as api:
            fetch, store = SessionFetcher(requests.Session(), api.base_url), MemoryStore()

            found = run_pipeline(fetch, store, api.base_url)

        self.assertEqual((found.pages, found.items), (4, 33))
        self.assertEqual(store.count(DOCUMENTS), 32)
        self.assertEqual([f["api_id"] for f in store.all(FAILED)], ["1005"])
        document = next(d for d in store.all(DOCUMENTS) if d["metadata"]["api_id"] == 1001)
        self.assertEqual(document["metadata"]["api_resource_url"], f"{api.base_url}/opinions/1001/")

    def test_the_sessions_headers_go_with_every_request(self):
        # This is how the token reaches CourtListener: as a header on the session.
        with LocalApi(opinions=12, page_size=5) as api:
            session = requests.Session()
            session.headers.update({"Authorization": "Token made-up-token"})
            run_pipeline(SessionFetcher(session, api.base_url), MemoryStore(), api.base_url, batches=2)

        self.assertEqual(len(api.headers), 3 + 12)
        self.assertTrue(all(h.get("Authorization") == "Token made-up-token" for h in api.headers))

    def test_the_first_request_carries_the_query_and_the_rest_follow_the_next_page(self):
        with LocalApi(opinions=25, page_size=10) as api:
            collect_ids(SessionFetcher(requests.Session(), api.base_url), cl.ENDPOINT, MemoryStore(), batch_name="D",
                        number_of_batches=1, parser=cl.parser, query={"date_modified__gte": "2026-12-20T00:00:00+00:00", "fields": "id"},
                        check_more=cl.check_more, next_page=cl.next_page, base_url=api.base_url)
            asked = list(api.sample.asked)

        self.assertIn("date_modified__gte=2026-12-20T00%3A00%3A00%2B00%3A00", asked[0])
        self.assertEqual([("cursor=10" in a, "cursor=20" in a) for a in asked[1:]], [(True, False), (False, True)])
        self.assertTrue(all("date_modified__gte" in a for a in asked), "the API carries the query into its next links")

    def test_a_reply_has_the_status_the_json_and_how_long_to_wait(self):
        with LocalApi(opinions=3, limit=1) as api:
            fetch = SessionFetcher(requests.Session(), api.base_url)
            first, second = fetch("opinions/1001/"), fetch("opinions/1002/")

        self.assertEqual((first.status, first.data["id"], first.retry_after), (200, 1001, None))
        self.assertEqual((second.status, second.retry_after, second.status_code), (429, 60.0, 429))

    def test_a_body_that_is_not_json_gives_no_data(self):
        with LocalApi(opinions=3, not_json=[1001]) as api:
            reply = SessionFetcher(requests.Session(), api.base_url)("opinions/1001/")

        self.assertEqual((reply.status, reply.data), (200, None))

    def test_no_answer_at_all_is_a_failed_request(self):
        with LocalApi(opinions=1) as api:
            dead = api.base_url          # nothing listens here once the block ends
        fetch = SessionFetcher(requests.Session(), dead, timeout=2)

        with self.assertRaisesRegex(RequestFailed, "No answer from http://127.0.0.1"):
            fetch("opinions/1001/")

    def test_a_next_page_on_another_site_is_refused_before_any_request_is_made(self):
        asked = []

        class Recording(requests.Session):
            def get(self, url, **kwargs):
                asked.append(url)
                return super().get(url, **kwargs)

        fetch = SessionFetcher(Recording(), "https://api.example.test/v4")

        with self.assertRaisesRegex(PipelineError, "will not be followed"):
            fetch("https://elsewhere.example/v4/opinions/?cursor=10")
        self.assertEqual(asked, [])

    def test_told_to_slow_down_for_a_short_while_it_waits_and_carries_on_from_the_same_page(self):
        # Without this, paging stopped by a per-minute limit would start again from page one, and never get past it.
        with LocalApi(opinions=47, page_size=10, limit=2) as api:
            waited = []

            def wait(seconds):              # in the test, waiting is instant, and the limit eases
                waited.append(seconds)
                api.sample.reset_limit()

            fetch = SessionFetcher(requests.Session(), api.base_url, rate_limit_wait=90, sleep=wait)
            store = MemoryStore()
            found = collect_ids(fetch, cl.ENDPOINT, store, batch_name="D", number_of_batches=1, parser=cl.parser,
                                check_more=cl.check_more, next_page=cl.next_page, base_url=api.base_url)
            pages_asked = [a for a in api.sample.asked if "/opinions/?" in a or a.endswith("/opinions/")]

        self.assertEqual((found.pages, found.items, store.count(IDS)), (5, 47, 47))
        self.assertEqual(waited, [60.0, 60.0], "it waited as long as the API asked, each time it was asked")
        self.assertEqual(len(pages_asked), 5 + 2, "the two refused requests were asked again; no page was read twice")

    def test_a_wait_longer_than_it_is_willing_to_wait_is_handed_back(self):
        with LocalApi(opinions=5, limit=1) as api:
            waited = []
            fetch = SessionFetcher(requests.Session(), api.base_url, rate_limit_wait=30, sleep=waited.append)
            fetch("opinions/1001/")
            reply = fetch("opinions/1002/")

        self.assertEqual((reply.status, reply.retry_after, waited), (429, 60.0, []))

    def test_an_api_that_keeps_saying_wait_is_not_waited_on_for_ever(self):
        with LocalApi(opinions=5, limit=0) as api:
            waited = []
            reply = SessionFetcher(requests.Session(), api.base_url, rate_limit_wait=90, sleep=waited.append)("opinions/1001/")

        self.assertEqual((reply.status, len(waited)), (429, 4))

    def test_it_waits_between_requests_when_asked_to_and_not_before_the_first(self):
        waits = []
        with LocalApi(opinions=4) as api:
            fetch = SessionFetcher(requests.Session(), api.base_url, pause=13, sleep=waits.append)
            for number in (1001, 1002, 1003):
                fetch(f"opinions/{number}/")

        self.assertEqual(waits, [13, 13])

    def test_the_timeout_and_other_options_reach_the_request(self):
        seen = {}

        class Recording(requests.Session):
            def get(self, url, **kwargs):
                seen.update(kwargs)
                return super().get(url, **kwargs)

        with LocalApi(opinions=1) as api:
            SessionFetcher(Recording(), api.base_url, timeout=7, options={"allow_redirects": False})("opinions/1001/")

        self.assertEqual((seen["timeout"], seen["allow_redirects"], seen["params"]), (7, False, None))


class TheDemo(unittest.TestCase):
    def run_demo(self, *arguments):
        out = io.StringIO()
        code = demo(list(arguments), out=out)
        return code, out.getvalue()

    def test_it_runs_the_pipeline_and_reports_each_stage(self):
        code, text = self.run_demo()

        self.assertEqual(code, 0)
        self.assertIn("1. Paging    5 pages read. 47 ids queued in 5 batches: 10, 10, 9, 9, 9.\n", text)
        self.assertIn("2. Extract   batch 1: 10 fetched\n", text)
        self.assertIn("             batch 5: 8 fetched, 1 set aside\n", text)
        self.assertIn("3. Transform batch 1: 10 documents\n", text)
        self.assertIn("Result       46 documents saved. 1 set aside:\n               1010 (extract): The API says it is gone (status 404).\n", text)
        self.assertIn("The queues are empty. 52 requests made.\n", text)
        self.assertIn('"document_text": "Sample opinion 1001.', text)

    def test_with_a_rate_limit_a_stopped_task_carries_on_and_nothing_is_lost(self):
        code, text = self.run_demo("--rate-limit", "30")

        self.assertEqual(code, 0)
        self.assertIn("batch 3: stopped. The API said to slow down. 5 done in batch Demo3; 4 still queued.\n", text)
        self.assertIn("Airflow tries the task again after a wait. The limit has eased:\n             batch 3: 4 more fetched\n", text)
        self.assertIn("Result       46 documents saved. 1 set aside:", text)
        self.assertIn("The queues are empty. 53 requests made.", text)

    def test_it_finishes_whatever_the_limit_as_long_as_the_listing_fits_in_it(self):
        for limit in (3, 4, 7, 100):
            code, text = self.run_demo("--rate-limit", str(limit), "--opinions", "23", "--batches", "3", "--gone", "0")
            self.assertIn("Result       23 documents saved. 0 set aside.", text, limit)

    def test_a_limit_smaller_than_the_listing_is_explained_not_looped_on(self):
        import contextlib

        complaint = io.StringIO()
        with self.assertRaises(SystemExit), contextlib.redirect_stderr(complaint):
            self.run_demo("--rate-limit", "2", "--opinions", "23")
        self.assertIn("the listing has 3 pages", complaint.getvalue())
        self.assertIn("--rate-limit must be at least 3", complaint.getvalue())

    def test_nothing_new_skips_the_other_stages(self):
        code, text = self.run_demo("--opinions", "0")

        self.assertIn("Nothing new, so the other two stages are skipped.", text)
        self.assertIn("Result       0 documents saved. 0 set aside.", text)
        self.assertNotIn("Extract", text)

    def test_records_that_never_work_are_named_in_the_result(self):
        code, text = self.run_demo("--opinions", "30", "--broken", "2", "--gone", "0")

        self.assertIn("Result       28 documents saved. 2 set aside:", text)
        self.assertEqual(text.count("Failed 3 times; the last time: status 500"), 2)

    def test_everything_it_prints_is_plain_ascii(self):
        for arguments in ((), ("--rate-limit", "9"), ("--opinions", "0"), ("--broken", "1")):
            self.assertTrue(self.run_demo(*arguments)[1].isascii())

    def test_wrong_numbers_are_refused(self):
        import contextlib

        for arguments in (("--batches", "0"), ("--opinions", "-1"), ("--rate-limit", "0"), ("--page-size", "0")):
            with self.assertRaises(SystemExit) as stopped, contextlib.redirect_stderr(io.StringIO()):
                self.run_demo(*arguments)
            self.assertEqual(stopped.exception.code, 2)


if __name__ == "__main__":
    unittest.main()
