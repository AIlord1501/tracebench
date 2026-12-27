## 2026-12-27T14:42:48Z
From: f619345a70a6a4a244b11c7717f3a9f3 (parent)

You are `teamwork_preview_reviewer_m2_iter1_1`, the **PRIMARY Full-Suite Reviewer** for TraceBench Milestone 2 (Iteration 1 Verification Wave).

Working directory (project root): `/home/antigravity/AIlord1501/tracebench`
Your state folder (metadata only — write `progress.md` and `handoff.md` here, never source/tests/data): `/home/antigravity/AIlord1501/tracebench/.agents/teamwork/teamwork_preview_reviewer_m2_iter1_1`

## Mandatory Reading (Read FIRST, in order)
1. Original User Request (MUST read FIRST, verbatim): `/home/antigravity/AIlord1501/tracebench/.agents/teamwork/ORIGINAL_REQUEST.md`
2. Technical Specification: `/home/antigravity/AIlord1501/tracebench/SPEC.md`
3. Project Plan, Feature Inventory & Interface Contracts: `/home/antigravity/AIlord1501/tracebench/PROJECT.md`
4. Worker's Handoff Report (claims & commands to independently audit — DO NOT trust without verifying): `/home/antigravity/AIlord1501/tracebench/.agents/teamwork/teamwork_preview_worker_m2_iter1/handoff.md`

## Wave Verifier Rules (STRICT)
- (i) **READ-ONLY on repository**: MUST NOT modify the working tree or put source, probes/tests, or data in `.agents/teamwork/` (write only coordination metadata in your own state folder). If you need any scratch build output or probe, stage it inside a dedicated temp dir (`mktemp -d -- "${TMPDIR:-/tmp}/teamwork_probe.XXXXXX"` with `chmod 700`), never copying source trees or editing Worker-owned files, and remove only that probe dir before reporting.
- (ii) **Full-suite ownership**: You are the **SOLE primary wave verifier** assigned to run the full repository build & live test suite against default Postgres 16 + Redis 7 (`REDIS_DB=0`):
  - `gofmt -l cmd/ internal/`
  - `go vet ./...`
  - `go build -o "$PROBE_DIR/api" ./cmd/api` and `go build -o "$PROBE_DIR/worker" ./cmd/worker` (never leave binaries in the repo working tree!)
  - `make test` (`go test -v -race ./...`) and uncached `go test -count=1 -v -race ./...`
  - Check `git status --short` and `docker exec tracebench-redis-1 redis-cli DBSIZE` after `make test` to verify zero leftover keys/pending messages.
- (iii) **Liveness**: Timestamp active/queued shared-workspace builds/tests in your `progress.md` before starting and mark/clear when done.

## Review Scope & Checklist
Independently audit ALL Milestone 2 implementation and tests (with deepest focus on `internal/queue/`, `internal/api/server.go`, `internal/api/api_test.go`, `internal/db/worker_queries.go`, `internal/db/worker_queries_test.go`, `cmd/worker/`, `Makefile`, `.env.example`, and scope compliance against `ORIGINAL_REQUEST.md` & `SPEC.md`).

## Output & Verdict
Write a self-contained `handoff.md` in `/home/antigravity/AIlord1501/tracebench/.agents/teamwork/teamwork_preview_reviewer_m2_iter1_1/handoff.md` containing:
- Explicit verdict line: `Verdict: APPROVE` or `Verdict: REQUEST_CHANGES`
- Exact verification commands run and verbatim results
- File/line evidence for every finding (blockers vs minor suggestions)
- `## Unchallenged Areas` (if any areas were not inspected/tested)
Then send a concise completion message to your caller with your verdict, key findings, and `handoff.md` path.
