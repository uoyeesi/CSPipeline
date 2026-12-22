"""Runs the whole pipeline on this computer, with a made-up API and everything kept in memory.

    python -m cspipeline.demo
    python -m cspipeline.demo --opinions 200 --batches 8
    python -m cspipeline.demo --rate-limit 30

It needs no Airflow, no MongoDB and no network. The stages are the same code
the Airflow tasks run; only the API and the store are stand-ins.
"""
from __future__ import annotations

import argparse
import json
import sys
from typing import TextIO

from . import courtlistener as cl
from .core.batching import batch_id
from .core.errors import RateLimited
from .core.extract import extract_batch
from .core.paging import collect_ids
from .core.store import DOCUMENTS, FAILED, IDS, RESULTS, MemoryStore
from .core.transform import transform_batch
from .sample import SampleApi

NAME = "Demo"


def _retrying(label: str, what: str, api: SampleApi, out: TextIO, task):
    """Runs one task the way Airflow would: if the API says to slow down, the task
    stops, and the same task is tried again later. Each attempt is printed."""
    for _ in range(1000):
        try:
            return task()
        except RateLimited as stopped:
            print(f"{label:<13}{what}stopped. {stopped}", file=out)
            print(f"{'':<13}{' ' * len(what)}Airflow tries the task again after a wait. The limit has eased:", file=out)
            label = ""
            api.reset_limit()
    raise RuntimeError("The made-up API never let the task finish.")


def run(api: SampleApi, store: MemoryStore, batches: int, out: TextIO) -> None:
    """Runs the three stages, in the order and the way the Airflow DAG does."""
    def say(label: str, text: str) -> None:
        print(f"{label:<13}{text}", file=out)

    found = _retrying("1. Paging", "", api, out, lambda: collect_ids(
        api, cl.ENDPOINT, store, batch_name=NAME, number_of_batches=batches, parser=cl.parser, query=cl.daily_query(),
        response_count=cl.response_count, check_more=cl.check_more, next_page=cl.next_page,
        response_valid=cl.response_valid, base_url=api.base_url))
    sizes = ", ".join(str(found.per_batch.get(batch_id(NAME, n), 0)) for n in range(1, batches + 1))
    say("1. Paging", f"{_count(found.pages, 'page')} read. {_count(found.items, 'id')} queued in "
                     f"{_count(batches, 'batch', 'batches')}" + (f": {sizes}." if found.items else "."))
    if found.items == 0:
        say("", "Nothing new, so the other two stages are skipped.")
        return

    for number in range(1, batches + 1):
        label, what = ("2. Extract" if number == 1 else ""), f"batch {number}: "
        fetched = set_aside = 0
        stopped_once = False
        # A task that was stopped carries on from its queue: each attempt does what is left.
        for _ in range(1000):
            try:
                done = extract_batch(batch_id(NAME, number), api, store, response_valid=cl.response_valid)
            except RateLimited as stopped:
                say(label, f"{what}stopped. {stopped}")
                say("", f"{' ' * len(what)}Airflow tries the task again after a wait. The limit has eased:")
                label = ""
                stopped_once = True
                api.reset_limit()
                continue
            fetched, set_aside = done.done, done.set_aside
            break
        say(label, f"{what}{fetched} {'more ' if stopped_once else ''}fetched"
            + (f", {set_aside} set aside" if set_aside else ""))

    for number in range(1, batches + 1):
        done = transform_batch(batch_id(NAME, number), cl.COURT_LISTENER_MAPPING, cl.COURT_LISTENER_KEY_LIST, store)
        say("3. Transform" if number == 1 else "", f"batch {number}: {_count(done.done, 'document')}"
            + (f", {done.set_aside} set aside" if done.set_aside else ""))


def main(argv: list[str] | None = None, out: TextIO | None = None) -> int:
    out = out or sys.stdout
    parser = argparse.ArgumentParser(prog="python -m cspipeline.demo", description="Runs the whole pipeline in memory, on a made-up API.")
    parser.add_argument("--opinions", type=int, default=47, help="how many opinions the made-up API has (default 47)")
    parser.add_argument("--page-size", type=int, default=10, help="how many it lists on a page (default 10)")
    parser.add_argument("--batches", type=int, default=5, help="how many batches to work in (default 5)")
    parser.add_argument("--gone", type=int, default=1, help="how many opinions are listed but gone when fetched (default 1)")
    parser.add_argument("--broken", type=int, default=0, help="how many opinions fail every time they are fetched (default 0)")
    parser.add_argument("--rate-limit", type=int, default=None, metavar="N",
                        help="the API says to slow down after every N requests, as a real one does")
    args = parser.parse_args(argv)
    if args.opinions < 0 or args.page_size < 1 or args.batches < 1 or args.gone < 0 or args.broken < 0:
        parser.error("the numbers cannot be negative, and there must be at least one batch and one opinion to a page")
    pages = max(1, -(-args.opinions // args.page_size))
    if args.rate_limit is not None and args.rate_limit < pages:
        parser.error(f"with {args.opinions} opinions, {args.page_size} to a page, the listing has {pages} pages, and paging "
                     f"that is stopped starts again from the first. So --rate-limit must be at least {pages} here. "
                     "(Against a real API the pipeline waits when it is told how long, and carries on from the same page.)")

    numbers = list(range(1001, 1001 + args.opinions))
    gone = numbers[9::10][:args.gone] or numbers[:args.gone]
    broken = [n for n in numbers[4::10] if n not in gone][:args.broken]
    api = SampleApi(opinions=args.opinions, page_size=args.page_size, gone=gone, broken=broken, limit=args.rate_limit)
    store = MemoryStore()

    print(f"CSPipeline demo. A made-up API with {_count(args.opinions, 'opinion')}, {args.page_size} to a page. "
          "Nothing here uses the network.", file=out)
    print(file=out)
    run(api, store, args.batches, out)

    failed = store.all(FAILED)
    print(file=out)
    print(f"{'Result':<13}{_count(store.count(DOCUMENTS), 'document')} saved. {len(failed)} set aside"
          + (":" if failed else "."), file=out)
    for item in failed:
        print(f"{'':<13}  {item['api_id']} ({item['stage']}): {item['reason']}", file=out)
    waiting = store.count(IDS) + store.count(RESULTS)
    print(f"{'':<13}{'The queues are empty' if waiting == 0 else f'{waiting} still queued'}. "
          f"{_count(len(api.asked), 'request')} made.", file=out)

    documents = store.all(DOCUMENTS)
    if documents:
        print(file=out)
        print("One of the documents:", file=out)
        print(json.dumps(documents[0], indent=2), file=out)
    return 0


def _count(number: int, one: str, many: str | None = None) -> str:
    return f"{number} {one if number == 1 else (many or one + 's')}"


def _program() -> int:
    try:
        code = main()
        sys.stdout.flush()
        return code
    except BrokenPipeError:
        # Whatever was reading the output stopped early, as `| head` does. That is not an error.
        # Python writes out what is left as it exits and would fail again, so point the output at nowhere first.
        import os

        os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())
        return 1


if __name__ == "__main__":
    sys.exit(_program())
