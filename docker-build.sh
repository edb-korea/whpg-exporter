#!/bin/sh
# Build the binary inside a golang container (no local Go installation needed).
rm -rf ./bin/
docker run --rm \
	-v "$PWD":/src -w /src \
	golang:1.22 /bin/sh -c 'mkdir -p ./bin && CGO_ENABLED=0 go build -ldflags "-s -w" -o ./bin/greenplum_exporter .'
