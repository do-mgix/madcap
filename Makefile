BINARY := madcap
INSTALL_DIR ?= $(HOME)/.local/bin

.PHONY: build install test clean

build:
	go build -ldflags="-s -w" -o $(BINARY) ./cmd/madcap
	install -Dm755 $(BINARY) $(INSTALL_DIR)/$(BINARY)
	@echo "Instalado em $(INSTALL_DIR)/$(BINARY)"

install: build

test:
	go vet ./...
	go test -v ./...

clean:
	rm -f $(BINARY)
