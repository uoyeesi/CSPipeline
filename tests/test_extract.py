"""The second stage: fetching each queued id."""
import unittest

from cspipeline.core.errors import RateLimited, RequestFailed
from cspipeline.core.extract import extract_batch
from cspipeline.core.http import Reply
from cspipeline.core.store import FAILED, IDS, RESULTS, MemoryStore
from cspipeline.sample import SampleApi


def queued(*numbers, batch="Daily1"):
    store = MemoryStore()
    store.put(IDS, [{"_id": f"Daily:{n}", "api_id": str(n), "batch_id": batch, "attempts": 0} for n in numbers])
    return store


class Extract(unittest.TestCase):
    def test_every_id_in_the_batch_is_fetched_and_its_response_queued(self):
        api, store = SampleApi(opinions=10), queued(1001, 1002, 1003)

        result = extract_batch("Daily1", api, store)

        self.assertEqual((result.done, result.set_aside), (3, 0))
        self.assertEqual(store.count(IDS), 0)
        results = {r["api_id"]: r for r in store.all(RESULTS)}
        self.assertEqual(sorted(results), ["1001", "1002", "1003"])
        self.assertEqual(results["1002"]["data"], api.opinions[1002])
        self.assertEqual(results["1002"]["batch_id"], "Daily1")
        self.assertEqual(sorted(api.asked), [f"https://api.example.test/v4/opinions/{n}/" for n in (1001, 1002, 1003)])

    def test_only_its_own_batch_is_touched(self):
        api, store = SampleApi(opinions=10), queued(1001, 1002)
        store.put(IDS, [{"api_id": "1003", "batch_id": "Daily2", "attempts": 0}])

        extract_batch("Daily1", api, store)

        self.assertEqual((store.count(IDS, "Daily1"), store.count(IDS, "Daily2"), store.count(RESULTS)), (0, 1, 2))

    def test_an_empty_batch_is_nothing_to_do(self):
        result = extract_batch("Daily1", SampleApi(), MemoryStore())

        self.assertEqual((result.done, result.set_aside), (0, 0))

    def test_the_endpoint_can_be_any_address_with_the_id_in_it(self):
        api, store = SampleApi(opinions=3), queued(1001)

        extract_batch("Daily1", api, store, endpoint="opinions/{api_id}")

        self.assertEqual(api.asked, ["https://api.example.test/v4/opinions/1001"])

    def test_a_record_that_is_gone_is_set_aside_at_once(self):
        api, store = SampleApi(opinions=10, gone=[1002]), queued(1001, 1002, 1003)

        result = extract_batch("Daily1", api, store)

        self.assertEqual((result.done, result.set_aside), (2, 1))
        failed = store.all(FAILED)
        self.assertEqual([(f["stage"], f["api_id"], f["batch_id"]) for f in failed], [("extract", "1002", "Daily1")])
        self.assertEqual(failed[0]["reason"], "The API says it is gone (status 404).")
        self.assertEqual(sum(address.endswith("/1002/") for address in api.asked), 1, "it was asked for once, not again")

    def test_a_record_that_fails_and_then_works_is_fetched(self):
        api, store = SampleApi(opinions=10, flaky={1002: 2}), queued(1001, 1002, 1003)

        result = extract_batch("Daily1", api, store)

        self.assertEqual((result.done, result.set_aside, store.count(FAILED)), (3, 0, 0))
        self.assertEqual(sum(address.endswith("/1002/") for address in api.asked), 3)

    def test_a_record_that_never_works_is_set_aside_after_three_attempts(self):
        # The fault this replaces: it was put back and fetched again without end.
        api, store = SampleApi(opinions=10, broken=[1002]), queued(1001, 1002, 1003)

        result = extract_batch("Daily1", api, store)

        self.assertEqual((result.done, result.set_aside), (2, 1))
        self.assertEqual(sum(address.endswith("/1002/") for address in api.asked), 3)
        failed = store.all(FAILED)[0]
        self.assertEqual((failed["api_id"], failed["attempts"]), ("1002", 3))
        self.assertEqual(failed["reason"], "Failed 3 times; the last time: status 500")
        self.assertEqual(store.count(IDS), 0, "nothing is left to go round again")

    def test_the_number_of_attempts_can_be_chosen(self):
        api, store = SampleApi(opinions=10, broken=[1001]), queued(1001)

        extract_batch("Daily1", api, store, max_attempts=5)

        self.assertEqual(api.requests, 5)

    def test_an_answer_that_is_not_json_counts_as_a_failure(self):
        # The fault this replaces: the message for this case printed its own placeholders, and said nothing about the error.
        api, store = SampleApi(opinions=10, not_json=[1001]), queued(1001)

        extract_batch("Daily1", api, store)

        self.assertEqual(store.all(FAILED)[0]["reason"], "Failed 3 times; the last time: an answer that was not a JSON object")

    def test_no_answer_at_all_counts_as_a_failure(self):
        def unreachable(endpoint, params=None):
            raise RequestFailed("No answer from https://api.example.test: connection refused")

        store = queued(1001)

        result = extract_batch("Daily1", unreachable, store)

        self.assertEqual(result.set_aside, 1)
        self.assertIn("connection refused", store.all(FAILED)[0]["reason"])

    def test_being_told_to_slow_down_loses_nothing(self):
        api, store = SampleApi(opinions=10, limit=2), queued(1001, 1002, 1003, 1004, 1005)

        with self.assertRaises(RateLimited) as stopped:
            extract_batch("Daily1", api, store)

        self.assertEqual(str(stopped.exception), "The API said to slow down. 2 done in batch Daily1; 3 still queued.")
        self.assertEqual(stopped.exception.retry_after, 60)
        self.assertEqual((store.count(RESULTS), store.count(IDS), store.count(FAILED)), (2, 3, 0))
        self.assertTrue(all(e["attempts"] == 0 for e in store.all(IDS)), "it does not count against any record")

    def test_the_next_attempt_carries_on_where_the_last_stopped(self):
        api, store = SampleApi(opinions=10, limit=2), queued(1001, 1002, 1003, 1004, 1005)
        with self.assertRaises(RateLimited):
            extract_batch("Daily1", api, store)
        api.reset_limit()
        api.limit = None

        result = extract_batch("Daily1", api, store)

        self.assertEqual(result.done, 3)
        self.assertEqual(sorted(r["api_id"] for r in store.all(RESULTS)), ["1001", "1002", "1003", "1004", "1005"])
        self.assertEqual(len(set(api.asked)), 5, "each record was fetched successfully once")

    def test_a_status_the_caller_accepts_is_accepted(self):
        def created(endpoint, params=None):
            return Reply(status=201, data={"id": 1})

        strict, lenient = queued(1), queued(1)
        extract_batch("Daily1", created, strict)
        extract_batch("Daily1", created, lenient, response_valid=lambda reply: 200 <= reply.status_code < 300)

        self.assertEqual((strict.count(RESULTS), lenient.count(RESULTS)), (0, 1))

    def test_fetching_the_same_record_twice_keeps_one_response(self):
        api, store = SampleApi(opinions=3), queued(1001)
        extract_batch("Daily1", api, store)
        store.put(IDS, [{"_id": "Daily:1001", "api_id": "1001", "batch_id": "Daily1", "attempts": 0}])

        extract_batch("Daily1", api, store)

        self.assertEqual(store.count(RESULTS), 1)


if __name__ == "__main__":
    unittest.main()
