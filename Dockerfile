FROM golang:1.24-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/taskq ./cmd/taskq && mkdir -p /out/data

FROM gcr.io/distroless/static:nonroot
COPY --from=build /out/taskq /usr/local/bin/taskq
COPY --from=build --chown=nonroot:nonroot /out/data /data
WORKDIR /data
EXPOSE 7070
USER nonroot:nonroot
ENTRYPOINT ["taskq", "-addr", ":7070", "-wal", "/data/taskq.wal"]
