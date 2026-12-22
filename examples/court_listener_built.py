"""The same pipeline as court_listener_static.py, built by one function call.

Airflow finds any DAG that is a variable at the top of a file in its dags
folder, so assigning the result is all that is needed.
"""
from cspipeline import court_listener_dag

# The three numbers fit a free CourtListener account. See court_listener_static.py.
dag = court_listener_dag(dag_id="CourtListener_Daily_Built", number_of_batches=1, request_pause=13, max_items=40)
