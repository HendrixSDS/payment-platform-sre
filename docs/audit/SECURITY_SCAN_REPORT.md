# Security Scan Report -- Phase 4.1: Static Analysis & Security Scanning

**Audit stage:** Phase 1 pre-freeze / pre-Kubernetes release gate
**Charter:** `docs/audit/AUDIT_CHARTER.md` (statuses limited to `PASS` / `FAIL` / `BLOCKED`)
**Baseline commit:** `b39fbd4` (`chore: baseline before release gate audit`)
**Working tree at scan time:** uncommitted Phase 3 patches + Phase 4 findings (`git status`, see `PHASE_1_AUDIT_REPORT.md` §15.8)
**Scan date:** 2026-12-15
**Scope scanned:**

- Python application and test code: `services/payment-core/app/**`, `services/payment-core/tests/**`
- Whole repository working tree, tracked **and** untracked files (excluding `.git` object store internals)
- Full git history: 6 commits on `master`, local branches, no tags present
- Docker images: base `python:3.12-slim` (digest `python@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016`) and the final build `payment-core:latest` (`77ba16ae0406`, built from the audited tree)
- CI workflow: `.github/workflows/ci.yml`

---

## 0. Tools and versions

| Tool | Version | Where it ran | Status |
|---|---|---|---|
| `ruff` | 0.17.7 | `payment-p2-tools` container (repo venv) | executed |
| `pip-audit` | 2.10.1 | audit host (`/opt/homebrew/bin`) | executed |
| `gitleaks` | 8.30.1 | audit host | executed (working tree + full history) |
| `trivy` | 0.77.0 | audit host | executed (base image + final image) |
| `safety` | -- | -- | **BLOCKED** -- not installed; charter forbids installing packages. If required later: `pip install safety && safety check -r services/payment-core/requirements.txt` (covered equivalently by `pip-audit` here) |
| `trufflehog` | -- | -- | **BLOCKED** -- not installed. If required later: `trufflehog git file://$(pwd)` (covered equivalently by `gitleaks` here) |
| `grype` | -- | -- | **BLOCKED** -- not installed. If required later: `grype python:3.12-slim && grype payment-core:latest` (covered equivalently by `trivy` here) |

No package was installed, upgraded, or base image changed during this audit.

---

## A. Python static analysis -- `PASS`

### A.1 Ruff

```text
$ docker exec payment-p2-tools ruff check .
All checks passed!
```

Exit code 0 after the Phase 3 patch set and the Phase 4 `AUD-P4-01` change. (Phase 3 started from 5 findings; the current tree is clean.)

### A.2 Manual / pattern inspection of `services/payment-core/app/**`

| Check | Method | Result |
|---|---|---|
| SQL injection | grep for f-string / `.format()` / `%`-interpolation inside SQL strings; every `execute()` reviewed | **0** interpolated queries -- all statements use parameterized `%s` with bound tuples |
| Unsafe deserialization | grep for `pickle`, `yaml.load`, `marshal`, `eval(`, `exec(`, `ast.literal_eval` on external input | **0** -- only `json` / `jsonb` everywhere |
| `subprocess` / shell | grep for `subprocess`, `os.system`, `shell=True`, `Popen` | **0** in application code; only in tests, always argv-list form, never `shell=True` |
| Temp files | grep for `tempfile`, `mkstemp`, `NamedTemporaryFile` | **0** in application code |
| Hardcoded credentials | grep for password/secret/token literals in app code | **0** -- all credentials come from settings/env |
| Sensitive data exposure | log-path review (`log_setup.py`) + runtime probe | redaction enforced; one defect found and fixed in this phase -- see `AUD-P4-01` below |

**Status: PASS.**

---

## B. Dependency vulnerability scan -- `PASS` (one alternative tool BLOCKED)

```text
$ pip-audit -r services/payment-core/requirements.txt
...
No known vulnerabilities found
(exit 0)
```

| Aspect | Result |
|---|---|
| Direct dependencies (8) | `fastapi`, `uvicorn`, `pydantic`, `pydantic-settings`, `psycopg[binary,pool]`, `aio-pika`, `prometheus-client`, `jsonschema` -- all range-pinned (`>=x,<y`) in `services/payment-core/requirements.txt` |
| Transitive dependencies | resolved and audited by `pip-audit` -- none known-vulnerable at scan time |
| CVEs / GHSAs | **0** |
| Lockfile / hashes | **none exists** -- recorded as design limitation `AUD-P1-25` (residual risk register, report §16.2); `pip-audit` audits the resolved tree at scan time, not a frozen lock |
| Deprecated packages | none flagged; one test-only deprecation warning (`starlette.testclient` suggests `httpx2`) -- no action required for release |
| `safety` (alternative) | **BLOCKED** -- tool not installed (see §0); `pip-audit` satisfies the check |

**Status: PASS.**

---

## C. Git history & working-tree secret scan -- `PASS` (findings triaged, no true secrets)

```text
$ gitleaks dir .   --report-format json     # working tree, tracked + untracked
leaks found: 3

$ gitleaks git .   --report-format json     # full history, 6 commits
leaks found: 5      # same two rule classes, duplicated across commits
```

Findings (values deliberately not reproduced beyond what is already public in the repository):

| # | Rule | Location | Classification | Severity | Remediation |
|---|---|---|---|---|---|
| 1 | `curl-auth-user` | `.github/workflows/ci.yml:158` | RabbitMQ **default credential pair** (`guest`/`guest`) used against the ephemeral CI service container on localhost; regenerated every CI run, never a real environment secret | Low | Acceptable for CI. Optional hardening: generate per-run credentials via `RABBITMQ_DEFAULT_USER/PASS` env on the service container |
| 2 | `curl-auth-user` | `.github/workflows/ci.yml:163` | same as #1 | Low | same |
| 3 | `generic-api-key` | `services/payment-core/tests/test_reaper.py:124` | **false positive** -- the string is a deterministic test idempotency-key fixture, not a credential | -- | none required |

- History scan found **no additional distinct secret**: the 5 history hits are the same two classes above appearing in multiple commits.
- No private keys, tokens, cloud keys, or `.env` contents anywhere in the tree or history.
- `trufflehog` (alternative tool) **BLOCKED** -- not installed (§0); `gitleaks` covers both working tree and history.

**Status: PASS.**

---

## D. Docker image & OS CVE scan -- `PASS` (scan executed; findings become residual risk `AUD-P4-04`)

```text
$ trivy image --severity HIGH,CRITICAL python:3.12-slim     # base, digest above
$ trivy image --severity HIGH,CRITICAL payment-core:latest  # final image 77ba16ae0406
```

| Image | CRITICAL | HIGH | Python-package CVEs | Notes |
|---|---|---|---|---|
| `python:3.12-slim` (base) | **0** | 56 | 0 | all findings are Debian OS packages inherited from the base |
| `payment-core:latest` (final, `77ba16ae0406`) | **0** | 56 | **0** | identical set -- the build adds no vulnerable Python packages |

| Aspect | Result |
|---|---|
| OS packages | 56 HIGH (base-image Debian advisories), 0 CRITICAL -- **cannot be remediated in this audit**: the charter forbids changing the base image or upgrading packages. Recorded as `AUD-P4-04` residual risk with follow-up "refresh base image" for Phase 2 |
| Python packages in image | 0 CVEs |
| Non-root runtime | `Dockerfile:32` `USER 10001:10001`; runtime verified for all 6 app containers (`10001:10001`, report §15.3) |
| Attack surface | no `privileged:`, no `cap_add` in `infra/local/docker-compose.yml`; no extra ports beyond the documented API/metrics/database/broker endpoints |
| `grype` (alternative tool) | **BLOCKED** -- not installed (§0); `trivy` covers both images |

**Status: PASS** (scan executed end-to-end, 0 CRITICAL, 0 application-package CVEs; the HIGH OS findings are tracked, not silently accepted -- §16.2).

---

## E. DevSecOps CI gates -- `FAIL`

Reviewed `.github/workflows/ci.yml` (job `schema smoke, lint, pytest, image scan`):

| Required scanner / gate | Present in CI? | Evidence | Threshold fail-clear? | `continue-on-error`? |
|---|---|---|---|---|
| Ruff | **yes** | Step 2 `ruff check services/payment-core` (`ci.yml:232`) | non-zero exit fails the job | no (`grep continue-on-error` -> none anywhere) |
| RabbitMQ topology import + check | **yes** | Step 1b POSTs `infra/local/rabbitmq/definitions.json`, python checker asserts exchange/queues/bindings (`ci.yml:155-218`, `AUD-P1-05`) | checker raises on mismatch | no |
| Smoke test + invariant gates | **yes** | Step 1: EXPECTED OK/ERROR markers, empty invariant views, total balance = 0, `REAPER INSERTED: 1` (`ci.yml:67-154`, `AUD-P1-17`) | `SMOKE CHECK FAILED` -> exit 1 | no |
| Isolated test DB | **yes** | Step 1c creates `payment_test`, exports via `GITHUB_ENV` (`ci.yml:219-228`, `AUD-P1-02`) | guard refuses live DB | no |
| Pytest | **yes** | Step 2 `pytest services/payment-core/tests -v` (`ci.yml:233`) | non-zero exit fails the job | no |
| Docker image scan | **yes, but partial** | Step 3 `trivy image --exit-code 1 --severity CRITICAL payment-core:ci` (`ci.yml:242`) | fails on CRITICAL only -- **HIGH advisories are not gated** | no |
| **Dependency scan** | **NO** | no `pip-audit` / `safety` step anywhere in the workflow | -- | -- |
| **Secret scan** | **NO** | no `gitleaks` / `trufflehog` step anywhere in the workflow | -- | -- |

**Findings:**

- `AUD-P4-03` (Medium, Missing coverage): CI does not run a dependency vulnerability scan or a secret scan. Both were run manually in this audit (§B, §C) but will not regress-protect the repository. Remediation: add `pip-audit -r services/payment-core/requirements.txt` and `gitleaks detect --source . --no-banner` steps (fail the job on findings above an agreed allowlist).
- Widening the Trivy gate from `--severity CRITICAL` to `--severity HIGH,CRITICAL` is recommended once `AUD-P4-04` (base-image refresh) is scheduled; until then a HIGH gate would be permanently red.

**Status: FAIL** (6 of 8 required gates verified working and ungated-by-`continue-on-error`; dependency scan and secret scan absent from CI).

---

## Findings summary

| ID | Severity | Class | Summary | Status |
|---|---|---|---|---|
| `AUD-P4-01` | High | Confirmed defect | `_redact_text` leaked space-grouped PAN tails and multi-token values (`authorization: Bearer <token>` left the token visible) and emitted a `[REDACTED]]` artifact because production redacts twice (filter then formatter). Discovered by the Phase 4.3 runtime probe | **FIXED** in this phase -- PAN pass runs first, value matcher spans continuation tokens (possessive, stops at the next `key=`), idempotent on already-redacted values; 3 regression tests added (`test_observability.py`, 11/11 PASS); runtime probe on the rebuilt image shows fully masked logs (§15.3) |
| `AUD-P4-02` | Medium | Confirmed defect | `chaos-tests/scenarios/05_provider_timeout.sh` still expected the pre-`AUD-P2-01` behaviour (reconciler settles UNKNOWN on ambiguous TIMEOUT). The script had never been executed before this phase (Phase 3 chaos run was BLOCKED), so its first execution failed | **FIXED** -- expectation rewritten to the approved `AUD-P2-01` semantics (stay UNKNOWN on ambiguous evidence, settle only on explicit provider answer, simulated via `provider_attempts` status update); standalone rerun PASS, then PASS inside both official chaos runs (§15.5-15.6) |
| `AUD-P4-03` | Medium | Missing coverage | CI lacks dependency scan and secret scan steps (§E) | OPEN -- remediation specified above; release decision condition C-1 |
| `AUD-P4-04` | Medium | Accepted risk (charter-constrained) | 56 HIGH OS-level CVEs inherited from `python:3.12-slim`; 0 CRITICAL | OPEN -- cannot be patched without a base-image refresh, which the charter forbids; Phase 2 follow-up F-2 |
| (info) | Low | Potential risk | RabbitMQ default credential pair in CI (`ci.yml:158,163`) | accepted for ephemeral localhost CI; optional hardening noted in §C |
| (info) | -- | False positive | gitleaks `generic-api-key` on a test fixture (`test_reaper.py:124`) | no action |

---

## Status roll-up

| Item | Status |
|---|---|
| A. Python static analysis (ruff + injection/deserialization/subprocess/tempfile/creds review) | **PASS** |
| B. Dependency vulnerability scan (`pip-audit`) | **PASS** (`safety` alternative BLOCKED, command recorded) |
| C. Git history + working-tree secret scan (`gitleaks`) | **PASS** (`trufflehog` alternative BLOCKED, command recorded) |
| D. Docker image & OS CVE scan (`trivy`, non-root, attack surface) | **PASS** (`grype` alternative BLOCKED, command recorded; HIGH OS CVEs tracked as `AUD-P4-04`) |
| E. DevSecOps CI gates | **FAIL** -- dependency scan and secret scan missing from CI (`AUD-P4-03`) |

All raw scan outputs are retained outside the repository (`/tmp/trivy_*.json`, `/tmp/gl_*.json`); no raw secret material is reproduced in this report.
