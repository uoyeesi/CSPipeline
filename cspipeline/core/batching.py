"""Sharing work out between batches."""
from __future__ import annotations


def batch_id(name: str, number: int) -> str:
    """The name of one batch: the pipeline's name followed by the batch's number, from 1."""
    return f"{name}{number}"


class RoundRobin:
    """Deals items to batches in turn: 1, 2, ..., n, 1, 2, ...

    Dealing in turn needs no total up front, keeps the batches within one item of
    each other, and can never name a batch that no task will pick up.
    """

    def __init__(self, name: str, number_of_batches: int) -> None:
        if number_of_batches < 1:
            raise ValueError(f"There must be at least one batch, not {number_of_batches}.")
        self.name = name
        self.number_of_batches = number_of_batches
        self._dealt = 0

    def next(self) -> str:
        batch = batch_id(self.name, self._dealt % self.number_of_batches + 1)
        self._dealt += 1
        return batch
