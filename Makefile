CARGO ?= cargo
JOBS ?= 2
TIMEOUT ?= 5m
TARGET := x86_64-unknown-linux-musl
BIN := target/$(TARGET)/release-musl/acporter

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
	timeout --kill-after=2s $(TIMEOUT) $(CARGO) test --locked -j $(JOBS) --workspace -- --test-threads=2

properties: ## Ephyra property tests
	timeout --kill-after=2s $(TIMEOUT) $(CARGO) test --locked -j $(JOBS) --workspace -- properties --test-threads=2

install: build ## Binary to ~/.local/bin, user unit, daemon restarted
	@set -eu; \
	config="$${XDG_CONFIG_HOME:-$$HOME/.config}"; \
	case "$$config" in /*) ;; *) echo "XDG_CONFIG_HOME must be absolute: $$config" >&2; exit 1 ;; esac; \
	install -Dm0755 "$(BIN)" "$$HOME/.local/bin/acporter"; \
	install -Dm0644 "release/acporter.service" "$$config/systemd/user/acporter.service"; \
	systemctl --user daemon-reload; \
	systemctl --user import-environment PATH; \
	systemctl --user enable acporter; \
	systemctl --user restart acporter
