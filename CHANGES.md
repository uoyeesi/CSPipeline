# What changed in 2026

The 2021 project ran on the Airflow and the CourtListener API of its day. By 2026 it did not run at all. This is everything that was changed to make it run again, and to make it testable. Each fault below was confirmed against the 2021 code before it was touched: by running it, in every case but one. The exception is the handler for a bad file in `local_transform`, which needs a real MongoDB to show and was found by reading. Each now has a test that fails if the fault comes back.

The names people import are the same as in 2021: `APIPagingOperator`, `APISinglePageOperator`, `NoDataOperator`, `extract`, `transform`, `local_batch`, `local_transform`, `construct_paging_dag`, `court_listener_dag`, and the CourtListener functions and mapping.

## What had changed outside the project

**Airflow went from 2.0 to 3.4.** Four things the code relied on are gone or have moved.

| 2021 | Now |
| --- | --- |
| `from airflow.models.baseoperator import BaseOperator` | `from airflow.sdk import BaseOperator`, and the same for `DAG`. |
| `@apply_defaults` on each operator | Removed from Airflow. It had done nothing since Airflow 2.0. |
| `days_ago(1)` for a start date | Removed. A fixed date is used, with `catchup=False`. |
| `DAG(schedule_interval=...)` | `DAG(schedule=...)`. |
| `MongoHook(conn_id=...)` | The argument is now `mongo_conn_id`. The old name is no longer recognised, so the hook quietly used Airflow's default connection instead. |
| `NoDataOperator` skipping tasks through `SkipMixin` and the run's `execution_date` | Task code may no longer reach into Airflow's database. The operator is now Airflow's own ShortCircuitOperator with the question filled in, which is what the 2021 notes said it re-implemented. |

**CourtListener's API went from version 3 to version 4.**

| 2021 | Now |
| --- | --- |
| The total number of results came as a number in `count`. | `count` is an address to ask for the total. The 2021 code divided it by the number of batches, which fails on the first page. Batches no longer need a total. |
| Requests could be made without logging in. | Every request needs a token, sent as a header. It goes in the HTTP connection's Extra. |
| Thousands of requests an hour. | A free account may make 5 a minute, 50 an hour and 125 a day. Being told to slow down is now an ordinary event that stops a task cleanly. |
| Pages by number. | Pages by cursor, for a query ordered by date. The daily query now asks for that order, and for the id only. |

**The Docker setup** pinned Airflow 2.0.1 and installed `cspipeline==0.1.4` from TestPyPI. As in 2021, there is a short Dockerfile on top of Airflow's image, now on the current one and installing the package from this repository. Beside it is a small file that adds a MongoDB and the two connections to Airflow's own current Docker setup, which is used unchanged. [docker/README.md](docker/README.md) is a step-by-step guide.

## Faults that were always there

| Fault | How it showed | The test that guards it now |
| --- | --- | --- |
| `construct_paging_dag` named its own tasks `extract` and `transform`, hiding the functions of those names that it was about to call. | `UnboundLocalError` the moment it was called. | `test_the_general_builder_builds_the_whole_pipeline` |
| `court_listener_dag` called it with arguments it does not have (`paging_args`, `extract_fn`, `transform_fn`) and `key_map=1`. | `TypeError` the moment it was called. Only the hand-written example ever worked. | `test_the_courtlistener_builder_builds_it_with_courtlistener_settings` |
| The default for `check_more` took no arguments but was called with one. | `TypeError` for any API used without a `check_more`. | `test_with_no_way_to_ask_for_more_it_reads_one_page` |
| `find_by_key` returned as soon as it met any nested object, whether the field was inside it or not. | A field listed after a nested object came back empty. CourtListener's answers are flat, so it never showed there. | `test_the_order_of_the_keys_never_changes_the_answer` |
| The unique fields were joined end to end to make an id. | `("ab", "c")` and `("a", "bc")` got the same id, so one record would overwrite the other. | `test_values_that_join_to_the_same_text_get_different_ids` |
| A record with none of its unique fields still got an id, the same one every time. | Every such record overwrote the last. | `test_records_without_their_unique_keys_do_not_overwrite_each_other` |
| An id that failed in `extract` was put back on the queue and taken again at once, with no count. The code's own comment said so. | One opinion that had been deleted would keep a task running for ever. | `test_a_record_that_never_works_is_set_aside_after_three_attempts` |
| `transform` did the same with a response it could not transform. | The same. | `test_a_response_that_cannot_be_transformed_is_set_aside_after_three_attempts` |
| A failed request for a later page was not checked. | A crash inside the parser, with no word about which page. | `test_a_page_that_fails_part_way_says_which_and_keeps_what_was_queued` |
| `transform` searched the whole queue entry, not just the response in it. | A field named like one of the queue's own, such as `batch_id`, was read from the wrong place. | `test_only_fields_of_the_response_are_searched` |
| Batch sizes were worked out from the total. | A total that was too small filled batches beyond the last. With a total of 10 and 30 results, 20 ids went to batches 6 to 15, which no task would ever pick up. | `test_the_batches_never_differ_by_more_than_one_and_none_is_out_of_range` |
| The handler for a file that could not be read in `local_transform` passed a piece of text where a document was needed. | One bad file stopped the whole task. | `test_a_file_that_is_not_json_is_set_aside_and_the_rest_carry_on` |
| The message for a response that was not JSON was missing its `f`. | The log said `Failed to decode response with {j_error}:`, its own placeholders, and nothing about the error. The id was then put back to be tried again. | `test_an_answer_that_is_not_json_counts_as_a_failure` |
| The time a document was retrieved was stored beside `metadata`, not inside it as the README described. | Documents did not match the documented shape. | `test_the_time_retrieved_goes_in_the_metadata_or_at_the_top_when_there_is_none` |

## What else is different

- **The logic moved out of the operators** into `cspipeline/core`, which imports no Airflow. The operators and task functions call it. This is what makes the tests and the demo possible.
- **Ids are different from 2021's.** They are still worked out from the same fields, but written so that they cannot collide. A database filled by the 2021 code would get new documents beside the old ones, not over them.
- **A `failed` collection is new.** It holds what was given up on, with the reason.
- **Queue entries have ids of their own**, so reading a page or fetching a record twice queues nothing twice.
- **The mapping for CourtListener matches the documented model.** Two fields that were in the code but not in the documented model, `id` and `document_date`, always stored empty, are gone.
- **New settings**, all optional: `max_items`, `request_pause`, `rate_limit_wait`, `max_attempts`, `database`, and the `endpoint` for one record, which had been written into `extract` as `opinions/{id}`.
- **The package is at the top of the repository**, not inside `base-cspipeline`, and `pyproject.toml` replaces `setup.py`.
- **The two email settings are gone from the task defaults.** No email address was ever set, so they did nothing.
- **A demo**, `python -m cspipeline.demo`, runs the whole pipeline with nothing installed.

## What was not changed

- The design: paging, then a check, then extract and transform in batches side by side, with the queues in MongoDB.
- The collections, apart from the new `failed`: `ids_to_update`, `results_to_transform`, `court_documents` and `local_results_to_transform`, in a database named `courts`.
- The document's shape.
- The team's design notes in `outline/`, and the licence with its eight names.
