"""The pipeline's logic, in plain Python.

Nothing in this package imports Airflow, MongoDB or an HTTP library. It is given
two things to work with: a `fetch` function that makes a request, and a `store`
that holds the queues and the finished documents. That is what lets all of it be
run and tested on its own, and what the Airflow operators are a thin layer over.
"""
