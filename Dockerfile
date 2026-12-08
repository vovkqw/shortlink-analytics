FROM golang:1.27.4-alpine AS builder

WORKDIR /src

RUN apk add --no-cache upx

COPY go.mod go.sum ./
RUN go mod download

COPY cmd ./cmd
COPY internal ./internal

ARG VERSION=dev
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath \
        -ldflags "-s -w -X main.version=$VERSION" \
        -o /out/api ./cmd/api && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath \
        -ldflags "-s -w -X main.version=$VERSION" \
        -o /out/consumer ./cmd/consumer && \
    upx -1 /out/api /out/consumer

FROM gcr.io/distroless/static:nonroot AS api

COPY --from=builder /out/api /api
USER nonroot:nonroot
ENTRYPOINT ["/api"]

FROM gcr.io/distroless/static:nonroot AS consumer

COPY --from=builder /out/consumer /consumer
USER nonroot:nonroot
ENTRYPOINT ["/consumer"]
