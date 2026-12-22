"""The third stage: turning each response into a document. Also the same for saved files."""
import json
import os
import tempfile
import unittest

from cspipeline import courtlistener as cl
from cspipeline.core.store import DOCUMENTS, FAILED, LOCAL, RESULTS, MemoryStore
from cspipeline.core.transform import local_batch, local_transform, transform_batch
from cspipeline.sample import SampleApi

MAPPING, KEYS = cl.COURT_LISTENER_MAPPING, cl.COURT_LISTENER_KEY_LIST


def fetched(*numbers, batch="Daily1", api=None):
    api = api or SampleApi(opinions=50)
    store = MemoryStore()
    store.put(RESULTS, [{"_id": f"{batch}:{n}", "batch_id": batch, "api_id": str(n), "data": api.opinions[n], "attempts": 0}
                        for n in numbers])
    return store


class Transform(unittest.TestCase):
    def test_every_response_in_the_batch_becomes_a_document(self):
        store = fetched(1001, 1002, 1003)

        result = transform_batch("Daily1", MAPPING, KEYS, store, now=lambda: "2026-12-21T00:00:00+00:00")

        self.assertEqual((result.done, result.set_aside, store.count(RESULTS)), (3, 0, 0))
        documents = {d["metadata"]["api_id"]: d for d in store.all(DOCUMENTS)}
        self.assertEqual(sorted(documents), [1001, 1002, 1003])
        self.assertEqual(documents[1002]["content"]["document_text"], "Sample opinion 1002. This text is made up for testing and is not a court's.")
        self.assertEqual(documents[1002]["metadata"]["retrieved"], "2026-12-21T00:00:00+00:00")

    def test_the_time_retrieved_is_now_in_utc_unless_told_otherwise(self):
        store = fetched(1001)

        transform_batch("Daily1", MAPPING, KEYS, store)

        self.assertRegex(store.all(DOCUMENTS)[0]["metadata"]["retrieved"], r"^20\d\d-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d+)?\+00:00$")

    def test_only_fields_of_the_response_are_searched(self):
        # The fault this replaces: the whole queue entry was searched, so a field named
        # like one of the queue's own, such as batch_id, was taken from the wrong place.
        store = MemoryStore()
        store.put(RESULTS, [{"batch_id": "Daily1", "api_id": "1", "data": {"id": 1, "text": "x"}, "attempts": 0}])

        transform_batch("Daily1", {"number": "id", "batch": "batch_id", "tries": "attempts"}, ["id"], store)

        document = store.all(DOCUMENTS)[0]
        self.assertEqual((document["number"], document["batch"], document["tries"]), (1, "", ""))

    def test_transforming_the_same_record_again_replaces_it(self):
        api = SampleApi(opinions=5)
        store = fetched(1001, api=api)
        transform_batch("Daily1", MAPPING, KEYS, store, now=lambda: "first")
        changed = dict(api.opinions[1001], plain_text="The text was corrected.")
        store.put(RESULTS, [{"batch_id": "Daily1", "api_id": "1001", "data": changed, "attempts": 0}])

        transform_batch("Daily1", MAPPING, KEYS, store, now=lambda: "second")

        documents = store.all(DOCUMENTS)
        self.assertEqual(len(documents), 1)
        self.assertEqual((documents[0]["content"]["document_text"], documents[0]["metadata"]["retrieved"]),
                         ("The text was corrected.", "second"))

    def test_a_response_that_cannot_be_transformed_is_set_aside_after_three_attempts(self):
        # The fault this replaces: it was put back and tried again without end.
        store = fetched(1001, 1002)
        store.put(RESULTS, [{"batch_id": "Daily1", "api_id": "9", "data": {"plain_text": "no id and no address"}, "attempts": 0}])

        result = transform_batch("Daily1", MAPPING, KEYS, store)

        self.assertEqual((result.done, result.set_aside, store.count(RESULTS), store.count(DOCUMENTS)), (2, 1, 0, 2))
        failed = store.all(FAILED)[0]
        self.assertEqual((failed["stage"], failed["api_id"], failed["attempts"]), ("transform", "9", 3))
        self.assertIn("None of the unique keys (resource_uri, id) were found", failed["reason"])

    def test_records_without_their_unique_keys_do_not_overwrite_each_other(self):
        # The fault this replaces: each got the id made from nothing, the same one, and the last one won.
        store = MemoryStore()
        store.put(RESULTS, [{"batch_id": "Daily1", "api_id": str(n), "data": {"plain_text": f"text {n}"}, "attempts": 0} for n in range(4)])

        result = transform_batch("Daily1", MAPPING, KEYS, store)

        self.assertEqual((result.set_aside, store.count(DOCUMENTS), store.count(FAILED)), (4, 0, 4))

    def test_only_its_own_batch_is_touched(self):
        store = fetched(1001)
        store.put(RESULTS, [{"batch_id": "Daily2", "api_id": "1002", "data": {"id": 1002, "resource_uri": "u"}, "attempts": 0}])

        transform_batch("Daily1", MAPPING, KEYS, store)

        self.assertEqual((store.count(RESULTS, "Daily2"), store.count(DOCUMENTS)), (1, 1))

    def test_an_empty_mapping_or_no_unique_keys_is_refused_before_anything_is_taken(self):
        store = fetched(1001)

        with self.assertRaisesRegex(ValueError, "The mapping is empty."):
            transform_batch("Daily1", {}, KEYS, store)
        with self.assertRaisesRegex(ValueError, "The list of unique keys is empty."):
            transform_batch("Daily1", MAPPING, [], store)
        self.assertEqual(store.count(RESULTS), 1)


class FromFiles(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = folder.name
        self.api = SampleApi(opinions=60)

    def save(self, count, subfolder=""):
        os.makedirs(os.path.join(self.root, subfolder), exist_ok=True)
        for number in list(self.api.opinions)[:count]:
            with open(os.path.join(self.root, subfolder, f"{number}.json"), "w", encoding="utf-8") as file:
                json.dump(self.api.opinions[number], file)

    def test_every_file_is_queued_in_batches_of_the_size_asked_for(self):
        self.save(60)
        store = MemoryStore()

        queued = local_batch("local_batch_", 25, 12, self.root, store)

        self.assertEqual(queued, 60)
        self.assertEqual([store.count(LOCAL, f"local_batch_{n}") for n in (1, 2, 3, 4)], [25, 25, 10, 0])

    def test_after_the_last_batch_it_goes_back_to_the_first(self):
        self.save(50)
        store = MemoryStore()

        local_batch("b", 10, 2, self.root, store)

        self.assertEqual([store.count(LOCAL, "b1"), store.count(LOCAL, "b2")], [30, 20])

    def test_files_in_folders_inside_the_folder_are_found_too(self):
        self.save(3)
        self.save(2, subfolder=os.path.join("2021", "march"))
        store = MemoryStore()

        self.assertEqual(local_batch("b", 25, 1, self.root, store), 5)

    def test_queueing_the_same_folder_twice_queues_each_file_once(self):
        self.save(8)
        store = MemoryStore()
        local_batch("b", 25, 1, self.root, store)

        local_batch("b", 25, 1, self.root, store)

        self.assertEqual(store.count(LOCAL), 8)

    def test_each_file_becomes_a_document(self):
        self.save(7)
        store = MemoryStore()
        local_batch("b", 25, 1, self.root, store)

        result = local_transform("b1", MAPPING, KEYS, store)

        self.assertEqual((result.done, result.set_aside, store.count(LOCAL), store.count(DOCUMENTS)), (7, 0, 0, 7))
        self.assertEqual(sorted(d["metadata"]["api_id"] for d in store.all(DOCUMENTS)), list(range(1001, 1008)))

    def test_a_file_that_is_not_json_is_set_aside_and_the_rest_carry_on(self):
        # The fault this replaces: the error handler itself failed, so one bad file stopped the task.
        self.save(3)
        with open(os.path.join(self.root, "broken.json"), "w", encoding="utf-8") as file:
            file.write("{ this is not JSON")
        store = MemoryStore()
        local_batch("b", 25, 1, self.root, store)

        result = local_transform("b1", MAPPING, KEYS, store)

        self.assertEqual((result.done, result.set_aside), (3, 1))
        failed = store.all(FAILED)[0]
        self.assertTrue(failed["file_path"].endswith("broken.json"))
        self.assertEqual(failed["attempts"], 3)

    def test_a_file_that_has_vanished_is_set_aside(self):
        self.save(2)
        store = MemoryStore()
        local_batch("b", 25, 1, self.root, store)
        os.remove(os.path.join(self.root, "1001.json"))

        result = local_transform("b1", MAPPING, KEYS, store)

        self.assertEqual((result.done, result.set_aside), (1, 1))

    def test_a_file_with_characters_outside_english_is_read_as_utf8(self):
        opinion = dict(self.api.opinions[1001], plain_text="Señor Müller’s appeal — décision confirmée.")
        with open(os.path.join(self.root, "1001.json"), "w", encoding="utf-8") as file:
            json.dump(opinion, file, ensure_ascii=False)
        store = MemoryStore()
        local_batch("b", 25, 1, self.root, store)

        local_transform("b1", MAPPING, KEYS, store)

        self.assertEqual(store.all(DOCUMENTS)[0]["content"]["document_text"], "Señor Müller’s appeal — décision confirmée.")

    def test_sizes_below_one_are_refused(self):
        with self.assertRaises(ValueError):
            local_batch("b", 0, 1, self.root, MemoryStore())
        with self.assertRaises(ValueError):
            local_batch("b", 5, 0, self.root, MemoryStore())


class CourtListenerFunctions(unittest.TestCase):
    def test_the_daily_query_asks_for_the_last_day_in_an_order_that_can_be_paged(self):
        from datetime import datetime, timezone

        query = cl.daily_query(now=datetime(2026, 12, 21, 12, 0, tzinfo=timezone.utc))

        self.assertEqual(query, {"date_modified__gte": "2026-12-20T12:00:00+00:00", "order_by": "date_modified", "fields": "id"})
        self.assertRegex(cl.daily_query()["date_modified__gte"], r"^20\d\d-")

    def test_the_parser_takes_the_ids_from_a_page(self):
        self.assertEqual(cl.parser({"results": [{"id": 5}, {"id": 6}, {"no": "id"}, {"id": None}]}), [5, 6])
        self.assertEqual(cl.parser({"results": []}), [])
        self.assertEqual(cl.parser({}), [])
        self.assertEqual(cl.parser({"results": None}), [])

    def test_the_count_is_the_number_given_or_else_the_results_on_the_page(self):
        self.assertEqual(cl.response_count({"count": 2343, "results": [{"id": 1}]}), 2343)
        self.assertEqual(cl.response_count({"count": 0, "results": []}), 0)
        self.assertEqual(cl.response_count({"count": "https://www.courtlistener.com/api/rest/v4/opinions/?count=on", "results": [{"id": 1}, {"id": 2}]}), 2)
        self.assertEqual(cl.response_count({"count": "https://www.courtlistener.com/api/rest/v4/opinions/?count=on", "results": []}), 0)
        self.assertEqual(cl.response_count({}), 0)

    def test_there_is_more_when_there_is_a_next_page(self):
        self.assertTrue(cl.check_more({"next": "https://x/?cursor=abc"}))
        self.assertFalse(cl.check_more({"next": None}))
        self.assertFalse(cl.check_more({}))
        self.assertEqual(cl.next_page({"next": "https://x/?cursor=abc"}), "https://x/?cursor=abc")
        with self.assertRaisesRegex(ValueError, "no next page"):
            cl.next_page({"next": None})

    def test_any_2xx_status_is_valid(self):
        from cspipeline.core.http import Reply

        self.assertEqual([cl.response_valid(Reply(status=s)) for s in (199, 200, 204, 299, 300, 401, 429, 500)],
                         [False, True, True, True, False, False, False, False])

    def test_the_addresses_are_for_version_4(self):
        self.assertEqual((cl.BASE_URL, cl.ENDPOINT, cl.DETAIL_ENDPOINT),
                         ("https://www.courtlistener.com/api/rest/v4", "opinions/", "opinions/{api_id}/"))

    def test_the_mapping_is_the_documented_model(self):
        self.assertEqual(list(MAPPING), ["metadata", "content"])
        self.assertEqual(list(MAPPING["metadata"]), ["api_id", "api_resource_url", "api_date_modified", "court_from",
                                                     "citations", "created", "pages", "document_type", "case_type"])
        self.assertEqual(list(MAPPING["content"]), ["document_title", "document_text"])


if __name__ == "__main__":
    unittest.main()
