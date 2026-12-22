"""The few names this package needs from Airflow, taken from wherever the installed version keeps them.

Airflow 3 moved its authoring classes into `airflow.sdk` and its standard
operators into a provider. Airflow 2 has them in their older places.
"""
_NO_AIRFLOW = (
    "cspipeline.operators and cspipeline.dag_creation need Apache Airflow, which is not installed here. "
    "The rest of cspipeline works without it: cspipeline.core, cspipeline.courtlistener, "
    "and the demo, `python -m cspipeline.demo`."
)

try:                                    # Airflow 3
    from airflow.sdk import DAG, BaseOperator
except ImportError:
    try:                                # Airflow 2
        from airflow import DAG
        from airflow.models.baseoperator import BaseOperator
    except ImportError as missing:
        raise ImportError(_NO_AIRFLOW) from missing

try:                                    # Airflow 3
    from airflow.providers.standard.operators.python import PythonOperator, ShortCircuitOperator
except ImportError:
    try:                                # Airflow 2
        from airflow.operators.python import PythonOperator, ShortCircuitOperator
    except ImportError as missing:
        raise ImportError(_NO_AIRFLOW) from missing

__all__ = ["DAG", "BaseOperator", "PythonOperator", "ShortCircuitOperator"]
