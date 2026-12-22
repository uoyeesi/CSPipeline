# Airflow's own image with two things added: the MongoDB provider, and this project.
#
# Build it from the top folder of the repository, not from this one:
#
#     docker build -t cspipeline-airflow:3.4.1 -f docker/Dockerfile .
#
FROM apache/airflow:3.4.1

COPY --chown=airflow:root pyproject.toml README.md LICENSE /opt/cspipeline/
COPY --chown=airflow:root cspipeline /opt/cspipeline/cspipeline

# Airflow is named with the version already in the image, as Airflow's own
# instructions say to, so that pip can neither upgrade nor downgrade it.
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" \
        apache-airflow-providers-http apache-airflow-providers-mongo \
        /opt/cspipeline
