FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /srv/production-agent-runtime

COPY pyproject.toml README.md ./
COPY app ./app
COPY sdk ./sdk

# Build both distributions from their real sources. Keep downloads out of the image.
RUN --mount=type=cache,target=/root/.cache/pip \
    python -m pip install '.[dev]' ./sdk && python -m pip check

COPY examples ./examples
COPY tests ./tests

EXPOSE 8000
