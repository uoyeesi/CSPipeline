"""The rules every store follows, run against each kind of store.

MemoryStore is tested as it is. MongoStore is tested twice: against a stand-in
for MongoDB that is always available, and against a real MongoDB when the
address of one is given in CSPIPELINE_TEST_MONGO_URI, as it is on GitHub.
"""
import os
import unittest

from cspipeline.core.batching import RoundRobin, batch_id
from cspipeline.core.store import DOCUMENTS, IDS, MemoryStore, MongoStore

from .fake_mongo import FakeClient

MONGO_URI = os.environ.get("CSPIPELINE_TEST_MONGO_URI")


class StoreContract:
    def make(self):
        raise NotImplementedError

    def setUp(self):
        self.store = self.make()
        self.addCleanup(self.store.close)

    def test_a_new_store_is_empty(self):
        self.assertEqual(self.store.count(IDS), 0)
        self.assertEqual(self.store.all(IDS), [])
        self.assertIsNone(self.store.take(IDS, "x1"))

    def test_what_is_put_can_be_counted_and_taken_once(self):
        self.store.put(IDS, [{"api_id": "7", "batch_id": "x1"}, {"api_id": "8", "batch_id": "x1"}, {"api_id": "9", "batch_id": "x2"}])

        self.assertEqual((self.store.count(IDS), self.store.count(IDS, "x1"), self.store.count(IDS, "x2")), (3, 2, 1))
        taken = [self.store.take(IDS, "x1"), self.store.take(IDS, "x1")]
        self.assertEqual(sorted(entry["api_id"] for entry in taken), ["7", "8"])
        self.assertIsNone(self.store.take(IDS, "x1"), "a batch that is used up gives nothing more")
        self.assertEqual((self.store.count(IDS), self.store.count(IDS, "x2")), (1, 1))

    def test_taking_from_one_batch_never_touches_another(self):
        self.store.put(IDS, [{"api_id": str(n), "batch_id": f"x{n % 3 + 1}"} for n in range(30)])

        while self.store.take(IDS, "x2") is not None:
            pass

        self.assertEqual((self.store.count(IDS, "x1"), self.store.count(IDS, "x2"), self.store.count(IDS, "x3")), (10, 0, 10))

    def test_a_document_with_an_id_replaces_the_one_that_had_it(self):
        self.store.put(DOCUMENTS, [{"_id": "abc", "text": "first", "extra": True}])
        self.store.put(DOCUMENTS, [{"_id": "abc", "text": "second"}, {"_id": "def", "text": "other"}])

        self.assertEqual(self.store.count(DOCUMENTS), 2)
        self.assertEqual({d["_id"]: d for d in self.store.all(DOCUMENTS)}["abc"], {"_id": "abc", "text": "second"})

    def test_something_taken_can_be_put_back_and_taken_again(self):
        self.store.put(IDS, [{"api_id": "7", "batch_id": "x1", "attempts": 0}])
        entry = self.store.take(IDS, "x1")
        entry["attempts"] += 1

        self.store.put(IDS, [entry])

        self.assertEqual(self.store.count(IDS, "x1"), 1)
        self.assertEqual(self.store.take(IDS, "x1")["attempts"], 1)

    def test_collections_are_kept_apart(self):
        self.store.put(IDS, [{"_id": "same", "batch_id": "x1"}])
        self.store.put(DOCUMENTS, [{"_id": "same", "batch_id": "x1"}])

        self.assertIsNotNone(self.store.take(IDS, "x1"))
        self.assertEqual((self.store.count(IDS), self.store.count(DOCUMENTS)), (0, 1))

    def test_changing_what_was_given_or_received_does_not_change_what_is_stored(self):
        given = {"_id": "abc", "metadata": {"pages": 3}}
        self.store.put(DOCUMENTS, [given])
        given["metadata"]["pages"] = 99

        received = self.store.all(DOCUMENTS)
        received[0]["metadata"]["pages"] = 42

        self.assertEqual(self.store.all(DOCUMENTS)[0]["metadata"]["pages"], 3)

    def test_putting_does_not_change_the_documents_it_was_given(self):
        given = [{"api_id": "7", "batch_id": "x1"}]

        self.store.put(IDS, given)

        self.assertEqual(given, [{"api_id": "7", "batch_id": "x1"}])


class MemoryStoreTest(StoreContract, unittest.TestCase):
    def make(self):
        return MemoryStore()


class MongoStoreOnAStandInTest(StoreContract, unittest.TestCase):
    def make(self):
        self.client = FakeClient()
        return MongoStore(self.client["courts"], client=self.client)

    def test_closing_the_store_closes_the_client_it_was_given(self):
        self.store.close()

        self.assertTrue(self.client.closed)


@unittest.skipUnless(MONGO_URI, "no MongoDB to test against: set CSPIPELINE_TEST_MONGO_URI to its address")
class MongoStoreOnARealDatabaseTest(StoreContract, unittest.TestCase):
    def make(self):
        import pymongo

        client = pymongo.MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
        client.drop_database("cspipeline_test")
        self.addCleanup(lambda: pymongo.MongoClient(MONGO_URI).drop_database("cspipeline_test"))
        return MongoStore(client["cspipeline_test"], client=client)


class Batching(unittest.TestCase):
    def test_a_batch_is_named_after_the_pipeline_and_numbered_from_one(self):
        self.assertEqual(batch_id("CourtListener_Daily", 3), "CourtListener_Daily3")

    def test_items_are_dealt_in_turn(self):
        deal = RoundRobin("x", 3)

        self.assertEqual([deal.next() for _ in range(7)], ["x1", "x2", "x3", "x1", "x2", "x3", "x1"])

    def test_the_batches_never_differ_by_more_than_one_and_none_is_out_of_range(self):
        # The fault this replaces: batch sizes came from a total, and a total that
        # was too small filled a sixth batch that no task ever picked up.
        for batches in range(1, 9):
            for items in range(0, 60):
                deal = RoundRobin("x", batches)
                dealt = [deal.next() for _ in range(items)]
                sizes = [dealt.count(f"x{n}") for n in range(1, batches + 1)]
                self.assertEqual(sum(sizes), items)
                self.assertLessEqual(max(sizes) - min(sizes), 1, (batches, items))
                self.assertTrue(set(dealt) <= {f"x{n}" for n in range(1, batches + 1)})

    def test_there_must_be_at_least_one_batch(self):
        with self.assertRaisesRegex(ValueError, "at least one batch"):
            RoundRobin("x", 0)


if __name__ == "__main__":
    unittest.main()
