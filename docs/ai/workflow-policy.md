# Workflow Safety and Atomic Commit Policy

Project skills must follow these shared workflow rules.

**Hard rules:** user-invoked only · local commits and release tags by default ·
no history rewrite, push, or force-push without the user's explicit request · one
independent issue per commit · no automatic PR or major bump.

Version bumps require the local annotated release tag defined in
[commit-protocol.md](commit-protocol.md#lockstep-version-and-tag).

## Skill discovery and invocation

[AGENTS.md](../../AGENTS.md) is the shared repository entrypoint. Skills live
under [`.agents/skills/`](../../.agents/skills/) and are explicitly invoked with
the names in the [skill list](../../AGENTS.md#skills). Each skill's
`agents/openai.yaml` sets `allow_implicit_invocation: false`. Read arguments from
the user's invocation text and execute preflight commands explicitly; skill
files do not substitute arguments or execute embedded shell commands.
Ordinary tasks do not implicitly invoke a commit or release workflow. These
instructions describe workflow scope; they do not grant tool permissions or
replace the runtime's approval controls. An explicit user request to push is
separate authorization; none of these skills performs that step on its own.

## Maintenance scope

Ground each change in a named collection, storage operation or compatibility
contract. Identify the ambiguity or failure it removes. Full-repository scope
broadens file coverage while keeping the same evidence requirements. Describe
Rust `unsafe` in terms of memory and aliasing, proof verification in terms of
keys, roots and hashes, and recovery in terms of interrupted writes and reopen.
Prefer existing tests, focused storage-failure doubles and isolated restart
fixtures. If a tool or access failure blocks a step, report what failed and
continue independent work. A change in wording does not establish permission
or a successful retry. [Review evidence](review-core.md#3-evidence)

## 1. Preflight

Before mutate/commit:

1. Record `git status --short`, branch, `HEAD`.
2. Separate staged / unstaged / untracked baseline.
3. Stop on merge/rebase/cherry-pick or detached HEAD unless the user resolves it.
4. Define this invocation’s owned files/hunks; baseline stays with its author.
5. **Commit workflows:** freeze owned paths (+ planned units) before review edits.
   Stage only freeze set + this invocation’s fix/format paths — never paths that
   appeared later from concurrent work.
   Register newly discovered fix paths before editing, after checking their
   current diffs against the baseline; a new path is not automatically owned.

Dirty tree OK; clear ownership required.

## 2. Preserve existing work

- No `stash` / `clean` / `checkout --` / `restore` / destructive `reset` to fake a clean tree.
- Never touch unrelated baseline (revert, overwrite, stage, commit).
- Standalone reviews record every confirmed finding in the findings registry
  (`docs/audit.md`); that registry edit is the review's only change to tracked
  files, and the review neither stages nor commits it. Report the entries in the
  response too. Preserve unrelated registry entries and record disposition
  changes when repairing or committing.
- If a needed fix overlaps baseline and cannot be separated safely → stop and report.
- Review agents keep the checkout read-only apart from the findings registry.
  Parallelism: investigation/validation only. Edits and commits on one tree:
  sequential.

## 3. Atomic commit units

One issue / root cause / behavior change → one commit.

- Bundle only its tests, public/migration docs, and audit update.
- Multiple symptoms only if same root cause.
- No drive-by cleanup, format churn, or refactors.
- Stage exact paths/hunks; no broad `git add -A`, `-u`, `.`, or `git commit -a`. Inspect `git diff --cached` before every commit.
- New commits only by default; amend, rebase, history rewrite, or force-push
  require the user's explicit request. No remote push or automatic PR without
  the user's explicit request. Do not run destructive `make clean_all` as part of
  a skill.

## 4. Validation and failure

- Smallest relevant checks per unit; workspace gate once after last behavior change.
- Dirty-tree validation covers everything present. If other units can interfere,
  validate `HEAD` + only the candidate in a disposable worktree (no stash);
  remove it after:

  ```bash
  wt=; patch=; scratch=
  trap '[ -z "$wt" ] || git worktree remove --force "$wt" 2>/dev/null || rm -rf "$wt"; [ -z "$patch" ] || rm -f "$patch"; [ -z "$scratch" ] || rm -rf "$scratch"' EXIT
  wt=$(mktemp -d /tmp/vsdb-wt.XXXXXX) || exit 1
  patch=$(mktemp /tmp/vsdb-patch.XXXXXX) || exit 1
  scratch=$(mktemp -d /tmp/vsdb-test.XXXXXX) || exit 1
  git worktree add --detach "$wt" HEAD || exit 1
  git diff --binary HEAD -- <unit paths> > "$patch" || exit 1
  [ ! -s "$patch" ] || git -C "$wt" apply --index "$patch" || exit 1
  # Copy the unit's untracked files into "$wt" too.
  (cd "$wt" && CARGO_TARGET_DIR="$wt/target" VSDB_BASE_DIR="$scratch" cargo test -p <pkg> <filter>)
  ```
- Give independently built revisions separate Cargo target directories. Prototype patches may
  carry the same VSDB package version. Record the executable digest when a comparison depends
  on which code was built. [B+ tree reproduction](../evaluations/v18-tree-v5/README.md)
- Unique prefixes separate collections inside the open root. They do not keep
  tests off `$HOME/.vsdb`. The agent uses bare Cargo (`cargo test`,
  `cargo clippy`, `cargo check`, `cargo fmt`), not make targets, unless the user
  explicitly asks for one. Every `cargo test` runs in a parent shell that
  allocates its own scratch root first, then exports the variable so child
  processes inherit it; remove only that directory afterward. Do not set the
  variable inside a test.

  ```bash
  VSDB_BASE_DIR="$(mktemp -d /tmp/vsdb-test.XXXXXX)" || exit 1
  export VSDB_BASE_DIR
  trap 'rm -rf "$VSDB_BASE_DIR"' EXIT
  cargo test -p <pkg> <filter>
  ```
  `make test`, `make all`, and `make bench` use their own per-invocation scratch
  root for their database and temporary files. Cleanup removes only that root.
- Storage-failure and restart regressions use focused test doubles or isolated
  child-process fixtures with invocation-owned temporary data. Describe the
  exact database operation and expected recovery result before adding a fixture.
- Unexpected test discovery: check `git ls-files` / `git status` before blame;
  never delete another session’s scratch test.
- Unit-caused failure → fix before commit. Pre-existing → report with evidence.
- Same failure repeats with no progress → stop and report.

## 5. Audit dispositions

| state | meaning |
|-------|---------|
| Open | confirmed, actionable |
| Won't Fix | real; safe fix currently disproportionate |

Disproven entries are removed, not retained in a Rejected section. Record a
useful refutation in the review output or commit history; routine noise needs
no registry entry.

Registry rules and entry shape: `review-core.md` §5.
