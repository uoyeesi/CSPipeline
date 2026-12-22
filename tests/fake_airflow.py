"""Stand-ins for the parts of Airflow this project uses, so its Airflow layer
can be exercised where Airflow is not installed.

They are deliberately strict in the ways Airflow is: an argument Airflow 3 no
longer accepts is refused here too, and so is a task id used twice. They prove
that this project's own code hangs together. They cannot prove it matches
Airflow. That is what the GitHub Actions job with the real Airflow is for, and
when Airflow is installed these stand-ins step aside and the same tests use it.
"""
from __future__ import annotations

import inspect
import logging
import sys
import types

REAL = False        # set by install(): True when the real Airflow is being used

_TASK_ARGUMENTS = {"owner", "depends_on_past", "email_on_failure", "email_on_retry", "retries", "retry_delay",
                   "trigger_rule", "pool", "queue", "execution_timeout", "doc_md"}


class DAG:
    _open: list["DAG"] = []

    def __init__(self, dag_id, default_args=None, start_date=None, schedule=None, catchup=False, tags=None, **unknown):
        if unknown:
            raise TypeError(f"DAG.__init__() got unexpected keyword arguments: {', '.join(sorted(unknown))}")
        self.dag_id = dag_id
        self.default_args = default_args or {}
        self.start_date = start_date
        self.schedule = schedule
        self.catchup = catchup
        self.task_dict: dict[str, "BaseOperator"] = {}

    def __enter__(self):
        DAG._open.append(self)
        return self

    def __exit__(self, *exc):
        DAG._open.pop()

    @property
    def task_ids(self):
        return list(self.task_dict)


class BaseOperator:
    def __init__(self, task_id, dag=None, **arguments):
        unknown = set(arguments) - _TASK_ARGUMENTS
        if unknown:
            raise TypeError(f"Invalid arguments were passed to {type(self).__name__} (task_id: {task_id}): "
                            f"{', '.join(sorted(unknown))}")
        self.task_id = task_id
        self.dag = None
        self.upstream_task_ids: set[str] = set()
        self.downstream_task_ids: set[str] = set()
        self.log = logging.getLogger(f"task.{task_id}")
        dag = dag or (DAG._open[-1] if DAG._open else None)
        if dag is not None:
            self._join(dag)

    def _join(self, dag):
        if self.task_id in dag.task_dict and dag.task_dict[self.task_id] is not self:
            raise ValueError(f"The task id {self.task_id} has already been added to the DAG.")
        self.dag = dag
        dag.task_dict[self.task_id] = self

    @property
    def dag_id(self):
        return self.dag.dag_id if self.dag is not None else None

    def __rshift__(self, other):
        for task, partner in ((self, other), (other, self)):
            if task.dag is None and partner.dag is not None:
                task._join(partner.dag)
        self.downstream_task_ids.add(other.task_id)
        other.upstream_task_ids.add(self.task_id)
        return other


class PythonOperator(BaseOperator):
    def __init__(self, python_callable, op_args=None, op_kwargs=None, **arguments):
        if not callable(python_callable):
            raise TypeError("`python_callable` param must be callable")
        super().__init__(**arguments)
        self.python_callable = python_callable
        self.op_args = list(op_args or [])
        self.op_kwargs = dict(op_kwargs or {})

    def execute(self, context):
        # As Airflow does: the callable is given the context values it names, or all of them if it takes **kwargs.
        wanted = inspect.signature(self.python_callable).parameters
        everything = any(p.kind is inspect.Parameter.VAR_KEYWORD for p in wanted.values())
        from_context = {k: v for k, v in context.items() if everything or k in wanted}
        return self.python_callable(*self.op_args, **{**from_context, **self.op_kwargs})


class ShortCircuitOperator(PythonOperator):
    pass


class HttpHook:
    """Knows the connections a test registers in `connections`: connection id -> {"host": ..., "extra": {...}}."""

    connections: dict[str, dict] = {}

    def __init__(self, method="POST", http_conn_id="http_default", **unknown):
        if unknown:
            raise TypeError(f"HttpHook.__init__() got unexpected keyword arguments: {', '.join(sorted(unknown))}")
        self.method = method.upper()
        self.http_conn_id = http_conn_id
        self.base_url = ""

    def get_conn(self, headers=None, extra_options=None):
        import requests

        if self.http_conn_id not in self.connections:
            raise LookupError(f"The conn_id `{self.http_conn_id}` isn't defined")
        connection = self.connections[self.http_conn_id]
        self.base_url = connection["host"]
        session = requests.Session()
        session.headers.update(connection.get("extra", {}))     # extras on the connection become headers
        if headers:
            session.headers.update(headers)
        return session


class MongoHook:
    """Knows the clients a test registers in `clients`: connection id -> client."""

    clients: dict[str, object] = {}

    def __init__(self, mongo_conn_id="mongo_default", **unknown):
        if unknown:
            # The real hook dropped its old `conn_id` argument. Being strict here catches any use of it.
            raise TypeError(f"MongoHook.__init__() got unexpected keyword arguments: {', '.join(sorted(unknown))}")
        self.mongo_conn_id = mongo_conn_id

    def get_conn(self):
        if self.mongo_conn_id not in self.clients:
            raise LookupError(f"The conn_id `{self.mongo_conn_id}` isn't defined")
        return self.clients[self.mongo_conn_id]


def _module(name, **contents):
    module = types.ModuleType(name)
    module.__dict__.update(contents)
    sys.modules[name] = module
    return module


def install() -> bool:
    """Uses the real Airflow when it is installed; otherwise puts the stand-ins in its place.
    Returns True when the real one is in use."""
    global REAL
    try:
        import airflow  # noqa: F401
        REAL = not getattr(sys.modules["airflow"], "_cspipeline_stand_in", False)
        return REAL
    except ImportError:
        pass
    _module("airflow", _cspipeline_stand_in=True)
    _module("airflow.sdk", DAG=DAG, BaseOperator=BaseOperator)
    for name in ("airflow.providers", "airflow.providers.standard", "airflow.providers.standard.operators"):
        _module(name)
    _module("airflow.providers.standard.operators.python", PythonOperator=PythonOperator,
            ShortCircuitOperator=ShortCircuitOperator)
    for name in ("airflow.providers.http", "airflow.providers.http.hooks", "airflow.providers.mongo",
                 "airflow.providers.mongo.hooks"):
        _module(name)
    _module("airflow.providers.http.hooks.http", HttpHook=HttpHook)
    _module("airflow.providers.mongo.hooks.mongo", MongoHook=MongoHook)
    REAL = False
    return False
