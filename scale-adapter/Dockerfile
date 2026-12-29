ARG MODELS_IMAGE=scale-models:local
FROM ${MODELS_IMAGE} AS models

FROM python:3.11-slim-bookworm AS runtime
RUN pip install --no-cache-dir --no-deps onnxruntime==1.23.2 \
    && cp /usr/local/lib/python3.11/site-packages/onnxruntime/capi/libonnxruntime.so.1.23.2 /libonnxruntime.so

FROM golang:1.25-bookworm AS builder
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
COPY --from=runtime /libonnxruntime.so /usr/local/lib/libonnxruntime.so
RUN CGO_ENABLED=1 go build -o adapter .
COPY --from=models /models/ /opt/scale-adapter/models/
RUN CGO_ENABLED=1 go test ./...

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libstdc++6 \
    && rm -rf /var/lib/apt/lists/*
COPY --from=builder /app/adapter /adapter
COPY --from=runtime /libonnxruntime.so /usr/local/lib/libonnxruntime.so
COPY --from=models /models/ /opt/scale-adapter/models/
USER 1000
RUN /adapter --check-models
EXPOSE 8080
ENTRYPOINT ["/adapter"]
