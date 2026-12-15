# payment-core — one image, many entrypoints (api / sweeper / worker /
# dlq_handler / reaper / reconciler). Build context is the repo root so
# the contract schema can be baked into the image:
#
#   docker build -f services/payment-core/Dockerfile -t payment-core .

# syntax=docker/dockerfile:1

FROM python:3.12-slim AS builder
ENV PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1
WORKDIR /build
COPY services/payment-core/requirements.txt ./requirements.txt
RUN pip install --prefix=/install -r requirements.txt

FROM python:3.12-slim AS runtime
ENV PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app \
    PIP_NO_CACHE_DIR=1

RUN groupadd --gid 10001 appuser \
    && useradd --uid 10001 --gid appuser --no-create-home appuser

WORKDIR /app
COPY --from=builder /install /usr/local
COPY services/payment-core/app ./app
COPY contracts/payment-event.schema.json ./contracts/payment-event.schema.json

# Numeric UID:GID so Kubernetes PodSecurity `restricted`
# (runAsNonRoot: true) can verify the image user without needing a
# passwd/group lookup inside the container.
USER 10001:10001
EXPOSE 8000 9090

# Default entrypoint is the API; compose overrides `command` per service.
CMD ["uvicorn", "app.api:app", "--host", "0.0.0.0", "--port", "8000"]
