FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PYTHONPATH=/srv/production-agent-runtime:/srv/production-agent-runtime/sdk

WORKDIR /srv/production-agent-runtime

COPY pyproject.toml ./

# Keep dependency installation cached while the application modules change.
RUN mkdir -p app \
    && touch app/__init__.py \
    && python -m pip install --no-cache-dir '.[dev]' \
    && rm -rf app

COPY app ./app
COPY sdk ./sdk
COPY examples ./examples
COPY tests ./tests

EXPOSE 8000
