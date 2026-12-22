"""Finding fields in a response, building a document from a mapping, and making ids."""
import itertools
import random
import unittest
import uuid

from cspipeline.core.mapping import build_data, build_seed, find_by_key, generate_id, make_document
from cspipeline.courtlistener import COURT_LISTENER_KEY_LIST, COURT_LISTENER_MAPPING
from cspipeline.sample import SampleApi


class FindingAField(unittest.TestCase):
    def test_a_field_at_the_top_of_a_response(self):
        self.assertEqual(find_by_key("id", {"id": 7, "plain_text": "..."}), 7)

    def test_a_field_inside_a_nested_object(self):
        self.assertEqual(find_by_key("name", {"id": 7, "court": {"name": "Example Court"}}), "Example Court")
        self.assertEqual(find_by_key("city", {"a": {"b": {"c": {"city": "Boston"}}}}), "Boston")

    def test_the_order_of_the_keys_never_changes_the_answer(self):
        # The fault this replaces: a nested object listed before the field made the field "missing".
        items = [("court", {"name": "Example Court"}), ("id", 7), ("plain_text", "..."), ("docket", {"number": "21-1"})]
        for order in itertools.permutations(items):
            response = dict(order)
            self.assertEqual(find_by_key("id", response), 7, list(response))
            self.assertEqual(find_by_key("number", response), "21-1", list(response))

    def test_the_same_holds_for_random_responses(self):
        rng = random.Random(410)
        for _ in range(500):
            flat = {f"k{i}": rng.randint(0, 99) for i in range(rng.randint(1, 6))}
            nested = {f"n{i}": {f"m{i}{j}": rng.randint(0, 99) for j in range(rng.randint(0, 3))} for i in range(rng.randint(0, 4))}
            items = list({**flat, **nested}.items())
            everything = {**flat, **{k: v for inner in nested.values() for k, v in inner.items()}}
            for _ in range(4):
                rng.shuffle(items)
                response = dict(items)
                for key, value in everything.items():
                    self.assertEqual(find_by_key(key, response), value, (key, response))

    def test_a_key_at_the_top_wins_over_the_same_key_deeper_down(self):
        response = {"cluster": {"id": 99, "docket": {"id": 5}}, "id": 7}

        self.assertEqual(find_by_key("id", response), 7)
        self.assertEqual(find_by_key("id", {"cluster": {"docket": {"id": 5}}, "court": {"id": 99}}), 99)

    def test_a_dotted_path_names_exactly_one_place(self):
        response = {"cluster": {"id": 99, "docket": {"id": 5}}, "id": 7}

        self.assertEqual(find_by_key("cluster.id", response), 99)
        self.assertEqual(find_by_key("cluster.docket.id", response), 5)
        self.assertEqual(find_by_key("cluster.missing", response), "")

    def test_a_key_that_itself_contains_a_dot_is_still_found(self):
        self.assertEqual(find_by_key("v1.0", {"v1.0": "first"}), "first")

    def test_a_missing_field_gives_the_default_and_a_found_empty_value_is_kept(self):
        self.assertEqual(find_by_key("nowhere", {"id": 7}), "")
        self.assertIsNone(find_by_key("nowhere", {"id": 7}, default=None))
        for value in (None, 0, False, "", []):
            self.assertEqual(find_by_key("pages", {"pages": value, "inner": {"pages": 12}}, default="absent"), value)


class BuildingADocument(unittest.TestCase):
    def test_the_document_has_the_shape_of_the_mapping(self):
        mapping = {"metadata": {"api_id": "id", "court_from": ""}, "content": {"document_text": "plain_text"}}

        document = build_data({"id": 7, "plain_text": "The text."}, mapping)

        self.assertEqual(document, {"metadata": {"api_id": 7, "court_from": ""}, "content": {"document_text": "The text."}})

    def test_a_courtlistener_opinion_becomes_our_document(self):
        opinion = SampleApi(opinions=3).opinions[1002]

        document = make_document(opinion, COURT_LISTENER_MAPPING, COURT_LISTENER_KEY_LIST, retrieved="2026-12-21T00:00:00+00:00")

        self.assertEqual(document["metadata"], {
            "api_id": 1002,
            "api_resource_url": "https://api.example.test/v4/opinions/1002/",
            "api_date_modified": "2026-12-02T14:30:00-08:00",
            "court_from": "",
            "citations": ["https://api.example.test/v4/opinions/1001/"],
            "created": "2026-11-02T09:00:00-08:00",
            "pages": 4,
            "document_type": "010combined",
            "case_type": "",
            "retrieved": "2026-12-21T00:00:00+00:00",
        })
        self.assertEqual(document["content"], {"document_title": "", "document_text": opinion["plain_text"]})
        self.assertEqual(set(document), {"_id", "metadata", "content"})

    def test_the_time_retrieved_goes_in_the_metadata_or_at_the_top_when_there_is_none(self):
        with_metadata = make_document({"id": 1}, {"metadata": {"api_id": "id"}}, ["id"], retrieved="then")
        without = make_document({"id": 1}, {"api_id": "id"}, ["id"], retrieved="then")

        self.assertEqual(with_metadata["metadata"]["retrieved"], "then")
        self.assertNotIn("retrieved", with_metadata)
        self.assertEqual(without["retrieved"], "then")

    def test_an_empty_mapping_or_no_unique_keys_is_refused(self):
        with self.assertRaisesRegex(ValueError, "The mapping is empty."):
            make_document({"id": 1}, {}, ["id"], retrieved="then")
        with self.assertRaisesRegex(ValueError, "The list of unique keys is empty."):
            make_document({"id": 1}, {"a": "id"}, [], retrieved="then")


class MakingAnId(unittest.TestCase):
    def test_the_same_record_always_gets_the_same_id(self):
        first = generate_id(build_seed({"resource_uri": "https://x/7/", "id": 7}, COURT_LISTENER_KEY_LIST))
        again = generate_id(build_seed({"id": 7, "resource_uri": "https://x/7/", "plain_text": "changed"}, COURT_LISTENER_KEY_LIST))

        self.assertEqual(first, again)
        self.assertEqual(str(uuid.UUID(first)), first)

    def test_values_that_join_to_the_same_text_get_different_ids(self):
        # The fault this replaces: the values were joined end to end, so these two were both "abc".
        one = generate_id(build_seed({"resource_uri": "ab", "id": "c"}, ["resource_uri", "id"]))
        other = generate_id(build_seed({"resource_uri": "a", "id": "bc"}, ["resource_uri", "id"]))

        self.assertNotEqual(one, other)

    def test_no_two_different_records_share_an_id(self):
        rng = random.Random(461)
        seen = {}
        for _ in range(20_000):
            values = (rng.choice(["", "a", "ab", "abc", "1", "12"]), rng.choice(["", "b", "bc", "c", "2", "23", "1"]), rng.randint(0, 30))
            if values[0] == "" and values[1] == "":
                continue
            made = generate_id(build_seed({"x": values[0], "y": values[1], "z": values[2]}, ["x", "y", "z"]))
            self.assertEqual(seen.setdefault(made, values), values)
        self.assertGreater(len(seen), 500)

    def test_a_number_and_the_same_digits_as_text_are_the_same_record(self):
        # An API may send an id as 7 in one response and "7" in another.
        self.assertEqual(build_seed({"id": 7}, ["id"]), build_seed({"id": "7"}, ["id"]))

    def test_a_record_with_none_of_its_unique_keys_has_no_identity(self):
        # The fault this replaces: every such record got one and the same id, and each overwrote the last.
        with self.assertRaisesRegex(ValueError, "None of the unique keys"):
            build_seed({"plain_text": "..."}, ["resource_uri", "id"])
        self.assertIsInstance(build_seed({"id": 7}, ["resource_uri", "id"]), str)      # one of the two is enough


if __name__ == "__main__":
    unittest.main()
