.PHONY: all lint check-make-isolation test bench fmt fmtall update clean clean_all doc publish

all: fmt lint test

export CARGO_NET_GIT_FETCH_WITH_CLI = true

# ---- Main targets ----

lint:
	cargo clippy --workspace
	cargo check --workspace --tests
	cargo check --workspace --benches
	$(MAKE) check-make-isolation

# Guard the test/bench recipes against deleting user or shared data again.
check-make-isolation:
	@for target in test bench; do \
		if $(MAKE) -n "$$target" | grep -E '(~/\.vsdb|\$$(\{)?HOME(\})?/\.vsdb|/tmp/vsdb_testing|rm[[:space:]]+-[a-zA-Z]*r[a-zA-Z]*[[:space:]]+.*VSDB_BASE_DIR)'; then \
			echo "make $$target must not delete user or shared data" >&2; exit 1; \
		fi; \
		$(MAKE) -n "$$target" | grep -q 'mktemp -d /tmp/vsdb-' || \
			(echo "make $$target must use a per-invocation scratch base" >&2; exit 1); \
	done

test:
	@scratch=$$(mktemp -d /tmp/vsdb-test.XXXXXX) || exit 1; \
	trap 'rm -rf "$$scratch"' EXIT; \
	trap 'exit 130' INT; \
	trap 'exit 143' TERM; \
	mkdir "$$scratch/tmp" || exit 1; \
	export TMPDIR="$$scratch/tmp" VSDB_BASE_DIR="$$scratch/universe"; \
	cargo test --workspace --release --tests && \
	cargo test --workspace --tests && \
	cargo test --workspace --doc

bench:
	@scratch=$$(mktemp -d /tmp/vsdb-bench.XXXXXX) || exit 1; \
	trap 'rm -rf "$$scratch"' EXIT; \
	trap 'exit 130' INT; \
	trap 'exit 143' TERM; \
	mkdir "$$scratch/tmp" || exit 1; \
	export TMPDIR="$$scratch/tmp" VSDB_BASE_DIR="$$scratch/universe"; \
	cargo bench -p vsdb_core --bench basic && \
	cargo bench -p vsdb_core --bench cache_pool && \
	cargo bench -p vsdb --bench basic && \
	cargo bench -p vsdb --bench versioned && \
	cargo bench -p vsdb --bench slotdex && \
	cargo bench -p vsdb --bench slotdex_batch && \
	cargo bench -p vsdb --bench dagmap && \
	cargo bench -p vsdb --bench trie_bench && \
	cargo bench -p vsdb --bench vecdex

# ---- Utilities ----

fmt:
	cargo fmt

fmtall:
	bash tools/fmt.sh

update:
	cargo update --verbose

clean:
	cargo clean

clean_all: clean
	git stash
	git clean -fdx

doc:
	cargo doc --open

publish:
	- cargo publish -p vsdb_core
	- cargo publish -p vsdb
