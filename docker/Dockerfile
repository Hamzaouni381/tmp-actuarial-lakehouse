# Local Spark + Delta runtime: Python 3.12 + Java 17 (same as Databricks serverless)
FROM python:3.12-slim-bookworm

# procps provides `ps`, used by Spark's launch scripts
RUN apt-get update \
    && apt-get install -y --no-install-recommends procps \
    && rm -rf /var/lib/apt/lists/*

# Java 17: copied from the official Temurin image (Spark runs on the JVM)
COPY --from=eclipse-temurin:17-jre /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk

# uv: copied from the official image, version pinned to match the host
COPY --from=ghcr.io/astral-sh/uv:0.13.10 /uv /uvx /bin/

# The venv lives OUTSIDE /app so the mounted Windows .venv is never used
ENV UV_PROJECT_ENVIRONMENT=/opt/venv \
    UV_PYTHON_DOWNLOADS=never \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    PYTHONUNBUFFERED=1 \
    PATH="/opt/venv/bin:/opt/java/openjdk/bin:${PATH}"

WORKDIR /app

# Layer 1: dependencies only (rebuilt only when uv.lock changes)
COPY pyproject.toml uv.lock .python-version README.md ./
RUN uv sync --frozen --no-install-project

# Layer 2: the project itself (editable install pointing to /app/src)
COPY src ./src
RUN uv sync --frozen

CMD ["pytest", "-v"]
