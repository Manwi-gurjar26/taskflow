FROM python:3.12-slim AS base

ENV PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app


# The same app plus pytest and the suite. A separate stage so the image the api and
# workers actually run carries no test dependencies. Both of those services pin
# `target: base` in docker-compose.yml, since an unspecified target builds the last
# stage -- which is this one.
FROM base AS test

COPY requirements-dev.txt .
RUN pip install --no-cache-dir -r requirements-dev.txt

COPY pytest.ini .
COPY tests ./tests
