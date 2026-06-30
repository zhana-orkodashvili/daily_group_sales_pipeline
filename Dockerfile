# syntax=docker/dockerfile:1
# =============================================================================
# Single image used for all three Airflow roles: webserver, scheduler, init.
#
# LocalExecutor runs DAG code as subprocesses inside the scheduler — no
# separate container is spawned per run. Only dags/ is volume-mounted into
# the scheduler at runtime; jobs/ and configs/ are baked into the image via
# COPY below, so changes there require a rebuild to take effect.
#
# Dependencies (apache-airflow, pandas, pymysql, faker, requests) are resolved
# once by pixi and baked into the image via a shell activation script.
# `pixi install --frozen` against the committed pixi.lock guarantees
# reproducible installs with no implicit re-resolution at build time.
# =============================================================================
FROM ghcr.io/prefix-dev/pixi:0.67.0 AS build

WORKDIR /app
COPY pyproject.toml pixi.lock ./
RUN pixi install --frozen

# Bake a POSIX activation script so the runtime stage doesn't need pixi itself.
RUN pixi shell-hook -s bash > /app/activate.sh \
    && echo 'exec "$@"' >> /app/activate.sh \
    && chmod +x /app/activate.sh

# -----------------------------------------------------------------------------
FROM debian:bookworm-slim AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends curl ca-certificates \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

RUN useradd --create-home --uid 50000 --shell /bin/bash app

WORKDIR /opt/airflow
COPY --from=build /app/.pixi/envs/default /app/.pixi/envs/default
COPY --from=build /app/activate.sh /app/activate.sh

COPY dags ./dags
COPY configs /app/configs
COPY jobs /app/jobs
COPY utils /app/utils

RUN mkdir -p /opt/airflow/logs /opt/airflow/plugins /data \
    && chown -R app:app /opt/airflow /app /data

USER app
ENV AIRFLOW_HOME=/opt/airflow
ENV PIPELINE_DATA_DIR=/data
ENV PYTHONPATH=/app

ENTRYPOINT ["/bin/bash", "/app/activate.sh"]
CMD ["airflow", "webserver"]
