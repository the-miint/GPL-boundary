.PHONY: build test test-scripts clean fmt clippy check check-features check-wasm install-hooks

build:
	cargo build

test:
	cargo test

check: fmt clippy test test-scripts

# Shell tests. They need git, bash and the POSIX text tools, not the Rust
# toolchain or the submodules.
test-scripts:
	bash tests/shell/check_review_loop.sh
	bash tests/shell/check_reviewer_files.sh
	bash tests/shell/check_build_lanes.sh

fmt:
	cargo fmt -- --check

clippy:
	cargo clippy --all-targets -- -D warnings

# Each tool family built alone (its cargo feature): every target compiles and
# lints clean, and the family's tool tests pass. The front end's tests use
# tools from every family, so they run in the default build only.
FAMILIES := prodigal fasttree bowtie2

check-features:
	@for f in $(FAMILIES); do \
		echo "== $$f"; \
		cargo clippy --all-targets --no-default-features --features $$f -- -D warnings || exit 1; \
		cargo test --bin gpl-boundary --no-default-features --features $$f tools:: || exit 1; \
	done

# Each tool family's unit tests built for wasm32-unknown-emscripten and run
# under node. Needs emsdk's emcc on PATH and the pinned Rust toolchain (see
# scripts/check-wasm.sh).
WASM_VARIANTS := prodigal fasttree bowtie2 bowtie2-threads

check-wasm:
	@for v in $(WASM_VARIANTS); do \
		echo "== $$v"; \
		scripts/check-wasm.sh $$v || exit 1; \
	done

clean:
	cargo clean

install-hooks:
	cp scripts/pre-commit .git/hooks/pre-commit
	chmod +x .git/hooks/pre-commit
	@echo "Pre-commit hook installed."
