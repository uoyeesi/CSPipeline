from __future__ import annotations

from typing import Optional

from .._airflow import ShortCircuitOperator
from .api_operator import SKIP_KEY


class NoDataOperator(ShortCircuitOperator):
    """
    Looks for the skip message from the task before it.
    If the message is there, every task after this one is skipped.

    This is Airflow's own ShortCircuitOperator with the question already filled in.

    :param upstream_task_id: The task whose message to look for. Defaults to every task directly upstream.
    """

    def __init__(self, upstream_task_id: Optional[str] = None, **kwargs) -> None:
        kwargs.setdefault("python_callable", self._found_data)
        super().__init__(**kwargs)
        self.upstream_task_id = upstream_task_id

    def _found_data(self, ti=None, task=None, **_) -> bool:
        """True when there is work for the tasks downstream."""
        asked = [self.upstream_task_id] if self.upstream_task_id else sorted(task.upstream_task_ids)
        for task_id in asked:
            if ti.xcom_pull(task_ids=task_id, key=SKIP_KEY):
                self.log.info("%s found nothing to do. Skipping downstream tasks...", task_id)
                return False
        return True
