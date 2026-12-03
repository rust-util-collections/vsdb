# Working on VSDB

## Repository language

Write all human-readable text in this repository in English. This includes
documentation, source comments, rustdoc, examples, test and benchmark
descriptions, diagnostics, user-facing messages, and all agent and skill
instructions.

## Workspace layout

| Crate | Responsibility |
| --- | --- |
| [vsdb](strata/README.md) | Typed maps and values, persistent B+ trees, VerMap, Merkle tries, SlotDex, DagMap and VecDex |
| [vsdb_core](core/README.md) | MMDB 6 (format 5) integration, namespace memory, raw maps, prefix batches and co-located publication |

The [documentation index](docs/README.md) links the application guides,
database operations, storage design and historical measurements. For a code
change, use the [subsystem map](docs/ai/review-core.md#subsystem-map) to find
the implementation, tests and review guide.

## Supported architectures

The project guarantees correct behavior on 64-bit x86 (`x86_64`) and 64-bit
Arm (`aarch64`). Limit platform-specific review and validation requirements to
these architectures. Other targets carry no testing or correctness guarantee.
[Platform policy](docs/ai/compatibility-policy.md#supported-architectures)

## Build & Test

Use the host's installed Rust toolchain as-is for edits, dependency updates, CI and
releases; never check for or update to a newer official release. Define no
compatible compiler range or minimum version. Keep `rust-version`,
`rust-toolchain.toml`, numeric toolchain pins and older-compiler compatibility
shims out of the workspace. Building
MMDB's bundled Zstd backend also requires a C toolchain.
[Rust toolchain policy](docs/ai/compatibility-policy.md#rust-toolchain)

```bash
make all          # fmt + lint + test
make test         # workspace tests in release, then debug, then doctests
make lint         # cargo clippy --workspace + check tests/benches
make bench        # criterion benches (core: basic + cache_pool; strata: basic, versioned, slotdex, slotdex_batch, dagmap, trie_bench, vecdex)
```

The agent uses bare Cargo unless the user explicitly asks for a make target.
For an isolated Cargo test run, set `VSDB_BASE_DIR` in the parent shell to a
fresh directory created with `mktemp -d /tmp/vsdb-test.XXXXXX`. Remove only
that directory afterward. The manual and CI targets `make test`, `make all`
and `make bench` provide their own scratch root for the database and
temporary files.

Tests run in parallel. Use globally unique prefixes for collection isolation
and race-tolerant assertions about shared state. If tests configure a base
directory, do so once per binary with `parking_lot::Once`. Do not mutate
environment variables inside parallel tests.

## Skills

Project skills live under `.agents/skills/<name>/SKILL.md` and are
listed below for explicit invocation.
Invocation arguments are plain prompt text; run the selected skill's preflight
commands explicitly. Each skill's `agents/openai.yaml` preserves explicit-only
selection with `allow_implicit_invocation: false`.

| Skill | Input | Result |
| --- | --- | --- |
| [`$x-tidy-docs`](.agents/skills/x-tidy-docs/SKILL.md) | All project documentation by default, or selected paths. | Consolidates guides and skill instructions and corrects stale references in the working tree. |
| [`$x-review`](.agents/skills/x-review/SKILL.md) | Latest commit by default, or a count, hash, range, `staged`, `worktree` or `all`. | Reports verified regressions in the response. |
| [`$x-fix`](.agents/skills/x-fix/SKILL.md) | Open findings in the [audit registry](docs/audit.md) or a selected review finding. | Verifies and resolves entries, with one local commit per root cause. |
| [`$x-commit`](.agents/skills/x-commit/SKILL.md) | Intended worktree changes, optionally restricted by Git pathspecs. | Validates and commits the intended units. Unfixed defects go to the registry. |
| [`$x-overhaul`](.agents/skills/x-overhaul/SKILL.md) | Same review scopes as `$x-review`. Takes one scope at most. | Checks documentation first, reviews the scope, fixes confirmed defects and creates local commits. The `staged` and `worktree` scopes also commit the selected work. |
| [`$x-tidy-code`](.agents/skills/x-tidy-code/SKILL.md) | A path, crate/module, or nothing for the whole workspace. | Extracts duplicated code to its owner and reports the net duplication change. |

### Shared skill guidance

- Start with the [workflow policy](docs/ai/workflow-policy.md) for preflight and worktree ownership and [maintenance scope](docs/ai/workflow-policy.md#maintenance-scope).
- Use the [subsystem map](docs/ai/review-core.md#subsystem-map) to trace a change
  through the MMDB adapter and its collection callers. The
  [commit protocol](docs/ai/commit-protocol.md#per-unit-validate-and-commit)
  names focused tests for these boundaries.
- Use the [compatibility policy](docs/ai/compatibility-policy.md) for toolchain, public API and wire-format decisions. The [commit protocol](docs/ai/commit-protocol.md) covers per-unit checks and the final gate, lockstep bump, CHANGELOG and local annotated tag for commit-producing skills.

## Conventions

- All clippy warnings are errors (`#![deny(warnings)]` in lib.rs)
- **No `#[allow(...)]`** — fix warnings at the source, never suppress them
- **Prefer imports over inline paths** — avoid `std::foo::Bar::new()` inline in function bodies when the same path appears 3+ times in a file; add `use std::foo;` at file top (or `use std::foo::Bar;`) instead. Function-body `use` statements (scoped imports) are fine and don't count as inline paths. 1-2 inline uses of common `std::` items are acceptable.
- **Grouped imports** — merge common prefixes: `use std::sync::{Arc, OnceLock};`
- **Doc-code alignment** — public API changes must update corresponding docs
- `parking_lot` for every `Mutex`, `RwLock`, and `Once` in library and test code (prefix allocator, `VSDB_BASE_DIR` global, one-time test setup); do not mix in `std::sync` lock primitives
- Fallible storage APIs use `VsdbError`. Engine errors retain their source and a stable classification. Preserve documented panic behavior on infallible convenience APIs.
- Use postcard for handle and application serialization.
- Serialize writes through aliases of one composite index. SlotDex detects stale writer generations. VecDex reads graph state per operation and uses snapshots for graph queries.
- Derive the live unsafe inventory during review. A raw or typed map `shadow()` requires exclusion of concurrent writes to the same key. Structural multi-key edits require the collection's documented writer exclusion. Mutable collection `Clone` performs a deep copy.
- **No Co-Authored-By in commits** — never add `Co-Authored-By:` or similar trailers to commit messages; project commits are authored only by the human contributor
