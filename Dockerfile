# 多阶段构建：纯 Go（CGO_ENABLED=0，modernc.org/sqlite 免 CGO）
FROM golang:1.25-alpine AS build
WORKDIR /src

# 根 module 只含 server（cmd/dog 不 import sdk/examples，二者为独立 module）
COPY go.mod go.sum ./
RUN go mod download

COPY cmd/ cmd/
COPY internal/ internal/
COPY docs/ docs/

RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/dog ./cmd/dog

FROM alpine:3.21
RUN adduser -D -u 10001 dog && mkdir -p /data && chown dog /data
COPY --from=build /out/dog /usr/local/bin/dog

USER dog
WORKDIR /data
ENV DOG_DB=/data/dog.db DOG_ADDR=:8080
VOLUME ["/data"]
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=3s CMD wget -qO- http://127.0.0.1:8080/healthz || exit 1
ENTRYPOINT ["dog"]
