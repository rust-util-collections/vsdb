.PHONY: all lint check-make-isolation test bench fmt fmtall update clean clean_all doc publish

all: fmt lint test

export CARGO_NET_GIT_FETCH_WITH_CLI = true

# MMDB keeps SST and WAL files open per instance. The parallel test and
# benchmark suites can exceed the 256-descriptor default inherited from
# launchd on macOS, so raise the limit for the recipe shell when the hard
# limit permits it. 20000 stays below macOS's kern.maxfilesperproc (61440)
# and far above the observed peak.
FD_LIMIT ?= 20000

# Shared descriptor-limit setup for the `test` and `bench` recipes. Raise
# only the soft limit, to the lesser of FD_LIMIT and the hard limit. An
# "unlimited" hard limit imposes no cap, an inherited soft limit that is
# already high enough is preserved, and any invalid input or failed raise
# aborts the recipe instead of being ignored.
FD_SETUP = \
	soft=$$(ulimit -Sn) || exit 1; \
	hard=$$(ulimit -Hn) || exit 1; \
	target="$(FD_LIMIT)"; \
	case "$$target" in \
		""|*[!0-9]*) echo "FD_LIMIT must be a positive decimal integer, got: '$$target'" >&2; exit 1 ;; \
	esac; \
	[ "$$target" -gt 0 ] || { echo "FD_LIMIT must be greater than zero" >&2; exit 1; }; \
	case "$$hard" in \
		unlimited) ;; \
		""|*[!0-9]*) echo "unexpected hard descriptor limit: '$$hard'" >&2; exit 1 ;; \
		*) [ "$$hard" -lt "$$target" ] && target=$$hard ;; \
	esac; \
	case "$$soft" in \
		unlimited) ;; \
		""|*[!0-9]*) echo "unexpected soft descriptor limit: '$$soft'" >&2; exit 1 ;; \
		*[0-9]*) if [ "$$soft" -lt "$$target" ]; then \
			ulimit -S -n "$$target" || { \
				echo "cannot raise soft descriptor limit to $$target" >&2; exit 1; \
			}; \
		fi ;; \
	esac

# ---- Main targets ----

lint:
	cargo clippy --workspace
	cargo check --workspace --tests
	cargo check --workspace --benches
	$(MAKE) check-make-isolation

# Guard the test/bench recipes against deleting user or shared data again.
check-make-isolation:
	@set -f; for target in test bench; do \
		out=$$($(MAKE) -f "$(firstword $(MAKEFILE_LIST))" -n "$$target") || { \
			echo "make $$target dry-run failed" >&2; exit 1; \
		}; \
		if printf '%s\n' "$$out" | grep -Eq '(~/\.vsdb|/tmp/vsdb_testing|rm[[:space:]]+-[a-zA-Z]*r[a-zA-Z]*[[:space:]]+.*VSDB_BASE_DIR)'; then \
			echo "make $$target must not delete user or shared data" >&2; exit 1; \
		fi; \
		for bad in '$$HOME/.vsdb' '$${HOME}/.vsdb' '"$$HOME"/.vsdb' '"$${HOME}"/.vsdb'; do \
			if printf '%s\n' "$$out" | grep -Fq -- "$$bad"; then \
				echo "make $$target must not delete user or shared data" >&2; exit 1; \
			fi; \
		done; \
		if [ -n "$$HOME" ] && printf '%s\n' "$$out" | grep -Fq -- "$$HOME/.vsdb"; then \
			echo "make $$target must not delete user or shared data" >&2; exit 1; \
		fi; \
		templates=$$(printf '%s\n' "$$out" | grep -o 'mktemp -d [^[:space:];&|)]*' | sed 's/^mktemp -d //' || true); \
		[ -n "$$templates" ] || { \
			echo "make $$target must use a per-invocation /tmp/vsdb-*.XXXXXX scratch base" >&2; exit 1; \
		}; \
		for template in $$templates; do \
			template=$${template#\"}; template=$${template%\"}; \
			template=$${template#\'}; template=$${template%\'}; \
			case "$$template" in \
				/tmp/vsdb-*.XXXXXX) ;; \
				*) echo "make $$target must use a per-invocation /tmp/vsdb-*.XXXXXX scratch base" >&2; exit 1;; \
			esac; \
		done; \
		printf '%s\n' "$$out" | grep -Eq '(^|[[:space:];&|(])export[[:space:]]([^;&[:space:]]*[[:space:]])*VSDB_BASE_DIR=' || { \
			echo "make $$target must export VSDB_BASE_DIR to Cargo" >&2; exit 1; \
		}; \
		printf '%s\n' "$$out" | grep -Eq '(^|[[:space:];&|(])VSDB_BASE_DIR="[$$](scratch|\{scratch\})/' || { \
			echo "make $$target must bind VSDB_BASE_DIR to its scratch base" >&2; exit 1; \
		}; \
		if printf '%s\n' "$$out" | grep -Eq 'VSDB_BASE_DIR="[$$](scratch|\{scratch\})/([^"]*/)?\.\.([/"]|$$)'; then \
			echo "make $$target must keep VSDB_BASE_DIR inside its scratch base" >&2; exit 1; \
		fi; \
	done

test:
	@$(FD_SETUP); \
	scratch=$$(mktemp -d /tmp/vsdb-test.XXXXXX) || exit 1; \
	trap 'rm -rf "$$scratch"' EXIT; \
	trap 'exit 130' INT; \
	trap 'exit 143' TERM; \
	mkdir "$$scratch/tmp" || exit 1; \
	export TMPDIR="$$scratch/tmp" VSDB_BASE_DIR="$$scratch/universe"; \
	cargo test --workspace --release --tests && \
	cargo test --workspace --tests && \
	cargo test --workspace --doc

bench:
	@$(FD_SETUP); \
	scratch=$$(mktemp -d /tmp/vsdb-bench.XXXXXX) || exit 1; \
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
	cargo publish -p vsdb_core
	cargo publish -p vsdb
