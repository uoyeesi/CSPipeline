"""Runs every test and fails if any was skipped.   python -m tests.none_skipped

Some tests skip themselves where Airflow or MongoDB is missing, and a skipped
test reads as a pass. The GitHub Actions job that installs both runs this, so
that there, where everything is present, a skip is an error.
"""
import sys
import unittest


def main() -> int:
    suite = unittest.defaultTestLoader.discover(".")
    result = unittest.TextTestRunner(verbosity=0).run(suite)
    for test, reason in result.skipped:
        print(f"SKIPPED: {test}: {reason}")
    if result.skipped:
        print(f"{len(result.skipped)} tests were skipped. With Airflow and MongoDB present, none should be.")
    return 0 if result.wasSuccessful() and not result.skipped else 1


if __name__ == "__main__":
    sys.exit(main())
