# syntax=docker/dockerfile:1
FROM apache/airflow:3.3.1

COPY requirements.txt /opt/airflow/requirements.txt
# adding --mount allow Install dependencies from requirements.txt with caching to avoid re-downloading packages on every build. The cache is stored in /home/airflow/.cache/pip.
RUN --mount=type=cache,target=/home/airflow/.cache/pip,uid=50000 \
    pip install -r /opt/airflow/requirements.txt

RUN pip install --no-cache-dir uv
RUN uv tool install snowflake-cli

RUN mkdir -p /home/airflow/.config/snowflake
COPY --chown=50000:0 --chmod=600 config.toml /home/airflow/.config/snowflake/config.toml