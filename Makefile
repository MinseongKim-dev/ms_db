# MS_DB developer commands. Go-only targets need no Node; studio targets do.
ADDR ?= 127.0.0.1:7461

.PHONY: test studio-web studio studio-bin studio-dev e2e

test:
	go vet ./... && go test -race -count=1 ./...

studio-web:
	cd web && pnpm install --frozen-lockfile && pnpm build

studio-bin: studio-web
	go build -tags studioui -o bin/msdb ./cmd/msdb

# Build the UI into the binary and open the Studio.
studio: studio-bin
	./bin/msdb --studio --addr $(ADDR)

# Hot-reload UI: run `go run ./cmd/msdb --studio` in another shell.
studio-dev:
	cd web && pnpm dev

e2e: studio-bin
	cd web && pnpm e2e
