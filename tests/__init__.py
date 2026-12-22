"""The tests. Run them from the folder above with `python -m unittest`.

Where Airflow is installed, the tests of the Airflow layer use it. Where it is
not, stand-ins take its place, so those tests still run. This is decided once,
here, before any test imports the parts of the package that need Airflow.
"""
from . import fake_airflow

REAL_AIRFLOW = fake_airflow.install()
