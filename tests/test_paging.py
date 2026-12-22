"""The first stage: reading every page and queueing every id."""
import unittest

from cspipeline import courtlistener as cl
from cspipeline.core.errors import PipelineError, RateLimited, RequestFailed
from cspipeline.core.http import Reply, endpoint_for, join_url
from cspipeline.core.paging import collect_ids
from cspipeline.core.store import IDS, MemoryStore
from cspipeline.sample import SampleApi


def page(api, store, **changes):
    settings = dict(batch_name="Daily", number_of_batches=5, parser=cl.parser, query=cl.daily_query(),
                    response_count=cl.response_count, check_more=cl.check_more, next_page=cl.next_page,
                    response_valid=cl.response_valid, base_url=getattr(api, "base_url", ""))
    settings.update(changes)
    return collect_ids(api, cl.ENDPOINT, store, **settings)


class Paging(unittest.TestCase):
    def test_every_id_on_every_page_is_queued_exactly_once(self):
        api, store = SampleApi(opinions=47, page_size=10), MemoryStore()

        result = page(api, store)

        self.assertEqual((result.pages, result.items), (5, 47))
        self.assertEqual(sorted(int(e["api_id"]) for e in store.all(IDS)), list(range(1001, 1048)))
        self.assertEqual(api.requests, 5, "one request for each page, and no more")

    def test_the_ids_are_shared_evenly_between_the_batches(self):
        api, store = SampleApi(opinions=47), MemoryStore()

        result = page(api, store)

        self.assertEqual(result.per_batch, {"Daily1": 10, "Daily2": 10, "Daily3": 9, "Daily4": 9, "Daily5": 9})
        self.assertEqual([store.count(IDS, f"Daily{n}") for n in range(1, 6)], [10, 10, 9, 9, 9])

    def test_the_query_goes_with_the_first_request_only(self):
        api = SampleApi(opinions=25)

        page(api, MemoryStore(), query={"date_modified__gte": "2026-12-20", "fields": "id"})

        self.assertIn("date_modified__gte=2026-12-20", api.asked[0])
        self.assertTrue(all("cursor=" in address for address in api.asked[1:]), api.asked)
        self.assertEqual(len(api.asked), 3)

    def test_nothing_new_means_nothing_queued(self):
        api, store = SampleApi(opinions=0), MemoryStore()

        result = page(api, store)

        self.assertEqual((result.items, store.count(IDS), api.requests), (0, 0, 1))

    def test_it_works_whether_the_api_gives_the_total_as_a_number_or_as_an_address(self):
        # Version 3 of CourtListener's API gave a number. Version 4 gives an address to ask.
        for count_as_url in (False, True):
            with self.subTest(count_as_url=count_as_url):
                api, store = SampleApi(opinions=23, count_as_url=count_as_url), MemoryStore()
                self.assertEqual(page(api, store).items, 23)
                empty = SampleApi(opinions=0, count_as_url=count_as_url)
                self.assertEqual(page(empty, MemoryStore()).items, 0)

    def test_with_no_way_to_ask_for_more_it_reads_one_page(self):
        # The fault this replaces: the default "are there more?" could not be called at all.
        api, store = SampleApi(opinions=47, page_size=10), MemoryStore()

        result = page(api, store, check_more=None, next_page=None)

        self.assertEqual((result.pages, result.items, api.requests), (1, 10, 1))

    def test_a_page_that_fails_part_way_says_which_and_keeps_what_was_queued(self):
        # The fault this replaces: a failed later page was not checked, and crashed with a type error.
        api, store = SampleApi(opinions=47, page_size=10, limit=None), MemoryStore()
        calls = {"n": 0}

        def failing_on_the_third(endpoint, params=None):
            calls["n"] += 1
            return Reply(status=503) if calls["n"] == 3 else api(endpoint, params)

        with self.assertRaises(RequestFailed) as stopped:
            collect_ids(failing_on_the_third, cl.ENDPOINT, store, batch_name="Daily", number_of_batches=5, parser=cl.parser,
                        check_more=cl.check_more, next_page=cl.next_page, base_url=api.base_url)

        self.assertIn("Page 3", str(stopped.exception))
        self.assertIn("status 503", str(stopped.exception))
        self.assertIn("The 20 ids from earlier pages stay queued.", str(stopped.exception))
        self.assertEqual(store.count(IDS), 20)

    def test_running_it_again_after_a_failure_queues_nothing_twice(self):
        api, store = SampleApi(opinions=47, page_size=10), MemoryStore()
        page(api, store, max_items=25)      # as if the first attempt had stopped part way

        page(api, store)

        self.assertEqual(store.count(IDS), 47)
        self.assertEqual(len({e["api_id"] for e in store.all(IDS)}), 47)

    def test_a_first_request_that_fails_is_an_error(self):
        with self.assertRaisesRegex(RequestFailed, r"Page 1 \(opinions/\) came back with status 401"):
            page(lambda endpoint, params=None: Reply(status=401, data={"detail": "Authentication credentials were not provided."}),
                 MemoryStore())

    def test_an_answer_that_is_not_json_is_an_error(self):
        with self.assertRaisesRegex(RequestFailed, "an answer that was not JSON"):
            page(lambda endpoint, params=None: Reply(status=200, data=None), MemoryStore())

    def test_being_told_to_slow_down_is_its_own_kind_of_stop(self):
        api, store = SampleApi(opinions=47, page_size=10, limit=2), MemoryStore()

        with self.assertRaises(RateLimited) as stopped:
            page(api, store)

        self.assertEqual(stopped.exception.retry_after, 60)
        self.assertEqual(store.count(IDS), 20, "the two pages that were read stay queued")

    def test_a_limit_on_items_stops_the_paging_early(self):
        api, store = SampleApi(opinions=47, page_size=10), MemoryStore()

        result = page(api, store, max_items=25)

        self.assertEqual((result.items, store.count(IDS), api.requests), (25, 25, 3))

    def test_a_next_page_that_was_already_read_is_refused_rather_than_followed_for_ever(self):
        def always_the_same(endpoint, params=None):
            return Reply(status=200, data={"count": 5, "next": "https://api.example.test/v4/opinions/?cursor=10", "results": [{"id": 1}]})

        with self.assertRaisesRegex(PipelineError, "already read"):
            page(always_the_same, MemoryStore(), base_url="https://api.example.test/v4")

    def test_there_is_a_limit_on_pages(self):
        api = SampleApi(opinions=47, page_size=1)

        with self.assertRaisesRegex(PipelineError, "Stopped after 5 pages"):
            page(api, MemoryStore(), max_pages=5)

    def test_more_pages_but_no_way_to_find_them_is_an_error(self):
        with self.assertRaisesRegex(PipelineError, "no next_page function"):
            page(SampleApi(opinions=47), MemoryStore(), next_page=None)


class NextPageAddresses(unittest.TestCase):
    def test_a_path_is_used_as_it_is(self):
        self.assertEqual(endpoint_for("opinions/?cursor=20", "https://api.example.test/v4"), "opinions/?cursor=20")

    def test_a_whole_address_on_the_same_site_is_followed(self):
        address = "https://api.example.test/v4/opinions/?cursor=20"

        self.assertEqual(endpoint_for(address, "https://api.example.test/v4"), address)
        self.assertEqual(endpoint_for(address, "https://api.example.test/v4/"), address)

    def test_a_whole_address_on_another_site_is_refused(self):
        # A response must not be able to send the pipeline, and its token, somewhere else.
        for elsewhere in ("https://evil.example/v4/opinions/?cursor=20", "http://api.example.test/v4/opinions/",
                          "https://api.example.test:8443/v4/opinions/"):
            with self.subTest(elsewhere):
                with self.assertRaisesRegex(PipelineError, "will not be followed"):
                    endpoint_for(elsewhere, "https://api.example.test/v4")

    def test_the_base_and_an_endpoint_join_with_one_slash(self):
        for base, endpoint in (("https://x/v4", "opinions/"), ("https://x/v4/", "opinions/"), ("https://x/v4", "/opinions/"),
                               ("https://x/v4/", "/opinions/")):
            self.assertEqual(join_url(base, endpoint), "https://x/v4/opinions/")
        self.assertEqual(join_url("", "opinions/"), "opinions/")


if __name__ == "__main__":
    unittest.main()
