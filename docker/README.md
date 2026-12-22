# Running it with Docker, step by step

This runs the pipeline for real: Airflow schedules it, CourtListener answers it, and the documents land in MongoDB. Everything runs in containers on your own computer.

It uses Airflow's own Docker setup, unchanged, and adds three things to it: an image with this project installed, a MongoDB, and the two connections the tasks use.

Each step ends with something to check. Do not go on until the check passes.

The commands are written for the Windows Command Prompt. On macOS and Linux they are the same except where a step says so.

**You need**

- Docker Desktop, or Docker with Compose 2.14 or newer, with at least 4 GB of memory given to Docker.
- About 10 GB of free disk space, which is what Airflow asks for.
- A free [CourtListener](https://www.courtlistener.com) account.

## Step 1. Check Docker

Start Docker Desktop and wait until it says the engine is running. Then:

```
docker --version
docker compose version
docker run --rm hello-world
docker info --format "{{.MemTotal}}"
```

**Check:** the third command prints `Hello from Docker!`, and the last prints a number above 4000000000, which is 4 GB.

## Step 2. Get a CourtListener token

Sign in to CourtListener and open your [API token page](https://www.courtlistener.com/profile/api-token/). The token is a long line of letters and digits. Treat it like a password: it goes in one file on your computer, and nowhere else.

**Check:** you can see your token on that page.

## Step 3. Build the image

From the top folder of this repository:

```
docker build -t cspipeline-airflow:3.4.1 -f docker/Dockerfile .
```

Mind the dot at the end. The first build downloads Airflow's image, which is large, so it takes several minutes.

**Check:** this runs the project's demo inside the image, which shows the project is installed in it:

```
docker run --rm -e CONNECTION_CHECK_MAX_COUNT=0 cspipeline-airflow:3.4.1 python -m cspipeline.demo --opinions 5 --gone 0
```

It ends with `Result       5 documents saved. 0 set aside.` The `-e CONNECTION_CHECK_MAX_COUNT=0` tells Airflow's image not to look for its database first, which a plain Python command does not need.

## Step 4. Test the image against the real Airflow

The image now has the real Airflow in it, so this is the first chance to run this project's tests against it, before anything is started. Still in the top folder of this repository:

```
docker run --rm -e CONNECTION_CHECK_MAX_COUNT=0 -e AIRFLOW__CORE__UNIT_TEST_MODE=True -e PYTHONDONTWRITEBYTECODE=1 -v "%cd%":/work -w /work cspipeline-airflow:3.4.1 python -m unittest
```

On macOS and Linux, write `"$(pwd)"` in place of `"%cd%"`.

This shares the repository's folder with the container and runs every test in it. Where the tests on your own computer use stand-ins for Airflow, here they use the real one: they build the DAGs, read the example files, and run the operators.

**Check:** the last line starts with `OK`. A few tests are skipped, because they need a MongoDB, which comes later. If the last line says `FAILED`, stop here: the lines above it name the test and say what does not fit.

## Step 5. Make a folder for Airflow

Airflow's setup lives in a folder of its own, beside this repository, not inside it. From the top folder of this repository:

```
mkdir ..\cspipeline-airflow
cd ..\cspipeline-airflow
curl -LfO "https://airflow.apache.org/docs/apache-airflow/3.4.1/docker-compose.yaml"
mkdir dags logs plugins config
copy ..\CSPipeline\docker\docker-compose.override.yaml .
copy ..\CSPipeline\docker\.env.example .env
copy ..\CSPipeline\examples\court_listener_static.py dags
```

If your copy of this repository is not in a folder named `CSPipeline`, use its name in the last three lines. On macOS and Linux, write `/` for `\`, `cp` for `copy`, and `mkdir -p` for `mkdir`.

Then put your token in the settings file:

```
notepad .env
```

Replace `put-your-token-here` with your token, with nothing around it, and save.

**Check:** this asks Docker to read both compose files and your settings, without starting anything:

```
docker compose config --services
```

It lists nine services, with `mongo` among them. If it prints an error, it names the file and the line.

## Step 6. Start it

```
docker compose up airflow-init
```

This sets up Airflow's database and its first account. It prints a lot, and takes a minute or two.

**Check:** it ends with `airflow-init-1 exited with code 0`.

```
docker compose up -d
docker compose ps
```

The first command starts everything and gives you the prompt back. The second shows what is running.

**Check:** run `docker compose ps` again after a minute or two, until the five `airflow-` services say `healthy`.

## Step 7. Run the pipeline

1. Open `http://localhost:8080` and sign in as `airflow`, with the password `airflow`.
2. Find **CourtListener_Daily** in the list of DAGs. It starts switched off.
3. Switch it on with its toggle. One run should start by itself within a minute, so do not press Trigger as well: each run uses about 42 of the 125 requests CourtListener allows a free account in a day. If no run has appeared after two minutes, press Trigger once.
4. Open the run and watch its four tasks: `start_op`, then `no_data`, then `extract_op_1` and `transform_op_1`.

`extract_op_1` takes about nine minutes, because it waits 13 seconds between requests to stay inside CourtListener's limit of five a minute. Click a task and open its **Logs** to see what it is doing.

**Check:** all four tasks finish green.

## Step 8. Look at the result

```
docker compose exec mongo mongosh -u root -p rootpassword --quiet --eval "db.getSiblingDB('courts').court_documents.countDocuments()"
docker compose exec mongo mongosh -u root -p rootpassword --quiet --eval "db.getSiblingDB('courts').court_documents.findOne()"
docker compose exec mongo mongosh -u root -p rootpassword --quiet --eval "db.getSiblingDB('courts').failed.find().toArray()"
```

The first counts the documents, the second shows one, and the third lists anything that was set aside, with the reason.

**Check:** the count is 40, or close to it, and the document has `metadata` and `content`.

## Stopping, and starting again

```
docker compose down
docker compose up -d
docker compose down --volumes
```

The first stops everything and keeps the data. The second starts it again. The third stops everything and deletes Airflow's database and the MongoDB data, for a completely fresh start.

After changing anything in the `cspipeline` folder, build the image again (step 3), then `docker compose down` and `docker compose up -d`. A change to the DAG file in `dags` needs neither: Airflow reads it again within a minute.

## If something goes wrong

| What you see | What it means, and what to do |
| --- | --- |
| `docker` is not recognized | Docker Desktop is not installed, or the terminal was opened before it was. Open a new terminal. |
| The build fails at `pip install` | Usually the network. Run the build again. The steps that had finished are not repeated. |
| Step 4 ends in `FAILED` | The project does not fit this version of Airflow somewhere. The output names the test and the line. |
| `env file ... .env not found` | The `.env` file is missing from the Airflow folder, or is still named `.env.example`. |
| `port is already allocated` for 8080 | Something else on your computer uses port 8080. Stop it, or change `"8080:8080"` to `"8081:8080"` in `docker-compose.yaml` and open `http://localhost:8081`. |
| A service stays `unhealthy`, or keeps restarting | Often too little memory for Docker. `docker compose logs` followed by the service's name shows why. |
| The DAG does not appear, or the page shows an import error | `docker compose logs airflow-dag-processor` shows the error. If it cannot find `cspipeline`, the `AIRFLOW_IMAGE_NAME` line is missing from `.env`. |
| `start_op` fails with `came back with status 401` | The token is missing or wrong. Fix `.env`, then `docker compose up -d` again so the worker reads it. |
| A task fails with `The API said to slow down` | The hour's or the day's allowance is used up. Nothing is lost. Airflow tries the task again every fifteen minutes, and it carries on from where it stopped. |
| A task fails and its log mentions `default_api` or `default_mongo` | The worker did not get its connections. Check that `docker-compose.override.yaml` is next to `docker-compose.yaml`. |

The passwords in `docker-compose.override.yaml` are the defaults for a database that only your own computer can reach. Change them before using this anywhere else.
