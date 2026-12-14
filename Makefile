VERSION ?= 2.0.0
LDFLAGS  = -s -w -X main.version=$(VERSION)

# Make is verbose in Linux. Make it silent.
MAKEFLAGS += --silent

.PHONY: build
build:
	@echo " > Building binary..."
	mkdir -p bin
	CGO_ENABLED=0 go build -ldflags "$(LDFLAGS)" -o ./bin/greenplum_exporter .

.PHONY: test
test:
	go vet ./...
	go test ./...

.PHONY: package
package: build
	@echo " > Archive binary and deploy files..."
	mkdir -p bin/dist bin/tmp
	cp bin/greenplum_exporter deploy/greenplum_exporter.service deploy/greenplum_exporter.env bin/tmp/
	cd bin/tmp && tar -czf ../dist/greenplum_exporter-$(VERSION).linux-amd64.tar.gz * && cd - >/dev/null
	rm -rf bin/tmp
	ls -l bin/dist

.PHONY: clean
clean:
	@echo " > Cleaning build cache..."
	go clean
	rm -rf bin
