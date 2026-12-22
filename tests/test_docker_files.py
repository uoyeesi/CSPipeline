"""The Docker files cannot be run by these tests, but they can be held to the code.

Each of these is a way the Docker setup and the project could quietly drift
apart: a version in one place and not another, a connection named differently
from the one the tasks ask for, a file the build needs that is kept out of it.
"""
import json
import re
import unittest
from pathlib import Path

from cspipeline import courtlistener as cl
from cspipeline.dag_creation.courtlistener_dag import default_paging_args
from cspipeline.operators import _hooks

ROOT = Path(__file__).resolve().parent.parent


def read(*parts: str) -> str:
    return ROOT.joinpath(*parts).read_text(encoding="utf-8")


class TheDockerFiles(unittest.TestCase):
    def test_one_airflow_version_is_named_everywhere(self):
        version = re.search(r"^FROM apache/airflow:(\S+)$", read("docker", "Dockerfile"), re.M).group(1)

        self.assertRegex(version, r"^\d+\.\d+\.\d+$")
        self.assertIn(f"AIRFLOW_IMAGE_NAME=cspipeline-airflow:{version}", read("docker", ".env.example"))
        self.assertIn(f"docker build -t cspipeline-airflow:{version} -f docker/Dockerfile .", read("docker", "README.md"))
        self.assertIn(f"docker build -t cspipeline-airflow:{version} -f docker/Dockerfile .", read("docker", "Dockerfile"))
        self.assertIn(f"apache-airflow/{version}/docker-compose.yaml", read("docker", "README.md"))
        self.assertIn(f'AIRFLOW_VERSION: "{version}"', read(".github", "workflows", "ci.yml"))
        self.assertIn(f'"apache-airflow=={version}"', read("README.md"))

    def test_the_connections_are_the_ones_the_tasks_ask_for(self):
        override = read("docker", "docker-compose.override.yaml")
        connections = dict(re.findall(r"^\s+AIRFLOW_CONN_(\w+): '(.*)'$", override, re.M))

        self.assertEqual(sorted(connections), sorted([default_paging_args["http_conn_id"].upper(),
                                                      default_paging_args["mongo_conn_id"].upper()]))
        api = json.loads(connections["DEFAULT_API"].replace("${COURTLISTENER_TOKEN}", "abc123"))
        mongo = json.loads(connections["DEFAULT_MONGO"])
        self.assertEqual((api["conn_type"], api["host"]), ("http", cl.BASE_URL))
        self.assertEqual(api["extra"], {"Authorization": "Token abc123"}, "the token goes in a header, as CourtListener asks")
        self.assertEqual((mongo["conn_type"], mongo["host"], mongo["port"]), ("mongo", "mongo", 27017))

    def test_the_mongodb_login_is_the_one_the_database_is_started_with(self):
        override = read("docker", "docker-compose.override.yaml")
        mongo = json.loads(re.search(r"AIRFLOW_CONN_DEFAULT_MONGO: '(.*)'", override).group(1))

        self.assertIn(f"MONGO_INITDB_ROOT_USERNAME: {mongo['login']}", override)
        self.assertIn(f"MONGO_INITDB_ROOT_PASSWORD: {mongo['password']}", override)
        self.assertEqual(mongo["extra"], {"authSource": "admin"}, "the root login belongs to the admin database")
        guide = read("docker", "README.md")
        self.assertIn(f"mongosh -u {mongo['login']} -p {mongo['password']}", guide)
        self.assertIn(f"getSiblingDB('{_hooks.DATABASE}')", guide)

    def test_the_settings_file_has_what_the_other_files_read_from_it(self):
        settings = dict(line.split("=", 1) for line in read("docker", ".env.example").splitlines()
                        if line and not line.startswith("#"))

        self.assertIn("${COURTLISTENER_TOKEN}", read("docker", "docker-compose.override.yaml"))
        self.assertEqual(settings["COURTLISTENER_TOKEN"], "put-your-token-here")
        self.assertIn("put-your-token-here", read("docker", "README.md"))
        self.assertTrue(settings["AIRFLOW_IMAGE_NAME"].startswith("cspipeline-airflow:"))
        self.assertEqual(settings["FERNET_KEY"], "")

    def test_everything_the_image_copies_exists_and_is_not_kept_out_of_the_build(self):
        dockerfile = read("docker", "Dockerfile")
        ignored = {line.strip().strip("/") for line in read(".dockerignore").splitlines() if line.strip() and not line.startswith("#")}
        copied = [name for line in re.findall(r"^COPY --chown=\S+ (.*) \S+$", dockerfile, re.M) for name in line.split()]

        self.assertEqual(sorted(copied), ["LICENSE", "README.md", "cspipeline", "pyproject.toml"])
        for name in copied:
            self.assertTrue((ROOT / name).exists(), name)
            self.assertNotIn(name, ignored, f"{name} is copied into the image but listed in .dockerignore")
        self.assertIn("tests", ignored)

    def test_every_file_the_guide_says_to_copy_exists(self):
        guide = read("docker", "README.md")

        for windows_path in re.findall(r"copy \.\.\\CSPipeline\\(\S+)", guide):
            self.assertTrue(ROOT.joinpath(*windows_path.split("\\")).exists(), windows_path)
        self.assertEqual(len(re.findall(r"copy \.\.\\CSPipeline\\", guide)), 3)

    def test_the_guide_describes_the_dag_the_example_defines(self):
        guide, example = read("docker", "README.md"), read("examples", "court_listener_static.py")

        self.assertIn('DAG_ID = "CourtListener_Daily"', example)
        self.assertIn("**CourtListener_Daily**", guide)
        self.assertIn("REQUEST_PAUSE = 13", example)
        self.assertIn("waits 13 seconds between requests", guide)
        self.assertIn("MAX_ITEMS = 40", example)
        self.assertIn("the count is 40", guide)
        self.assertIn("timedelta(minutes=15)", example)
        self.assertIn("every fifteen minutes", guide)
        for task in ("start_op", "no_data", "extract_op_1", "transform_op_1"):
            self.assertIn(f"`{task}`", guide)

    def test_the_messages_the_guide_quotes_are_the_ones_the_code_gives(self):
        guide = read("docker", "README.md")

        self.assertIn("came back with status 401", guide)
        self.assertIn("came back with {why}", read("cspipeline", "core", "paging.py"))
        self.assertIn("The API said to slow down", guide)
        self.assertIn("The API said to slow down", read("cspipeline", "core", "extract.py"))
        self.assertIn("Result       5 documents saved. 0 set aside.", guide)


if __name__ == "__main__":
    unittest.main()
