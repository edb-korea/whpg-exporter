FROM golang:1.22-alpine AS builder

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -ldflags "-s -w" -o /out/greenplum_exporter .

FROM alpine:3.20
COPY --from=builder /out/greenplum_exporter /usr/local/bin/greenplum_exporter
USER nobody
EXPOSE 9297
ENTRYPOINT ["/usr/local/bin/greenplum_exporter"]
CMD ["--log.level=warn"]
