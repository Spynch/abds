FROM python:3.12.12-slim-bookworm AS base
WORKDIR /service

FROM base AS streamer
RUN pip install --no-cache-dir confluent-kafka==2.16.2
COPY scripts ./scripts
CMD ["python", "-u", "-m", "scripts.streamer"]

FROM base AS app
COPY app ./app
CMD ["python", "-m", "app.server"]
