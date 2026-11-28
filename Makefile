CARGO ?= cargo
JOBS ?= 2
TARGET := x86_64-unknown-linux-musl
BIN := target/$(TARGET)/release-musl/acporter
UNIT := $(if $(XDG_CONFIG_HOME),$(XDG_CONFIG_HOME),$(HOME)/.config)/systemd/user/acporter.service

.DEFAULT_GOAL := help
.PHONY: help build clean test properties install

help: ## List the targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-12s %s\n", $$1, $$2}'

build: ## Stripped static musl binary
	@rustup target list --installed | grep -qx $(TARGET) || \
		{ echo "missing Rust target $(TARGET); run: rustup target add $(TARGET)" >&2; exit 1; }
	$(CARGO) build --locked -j $(JOBS) --profile release-musl --target $(TARGET) -p acporter --bin acporter

clean: ## Remove target/
	$(CARGO) clean

test: ## Default workspace tests
	$(CARGO) test --locked -j $(JOBS) --workspace -- --test-threads=2

properties: ## Ephyra property tests
	$(CARGO) test --locked -j $(JOBS) -p acporter --bin acporter -- properties --test-threads=2

install: build ## Binary to ~/.local/bin, user unit, daemon restarted
	install -Dm0755 $(BIN) $(HOME)/.local/bin/acporter
	install -Dm0644 release/acporter.service $(UNIT)
	systemctl --user daemon-reload
	systemctl --user import-environment PATH
	systemctl --user enable acporter
	systemctl --user restart acporter
