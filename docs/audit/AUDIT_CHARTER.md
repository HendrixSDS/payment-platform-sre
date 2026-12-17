# Release Gate Audit Charter

**Repository:** `payment-platform`
**Audit stage:** Phase 1 pre-freeze / pre-Kubernetes release gate
**Baseline commit:** `b39fbd4` (`chore: baseline before release gate audit`)
**Charter owner:** Principal Distributed Systems Engineer / Staff SRE / Database Reliability Engineer

This charter is binding for every audit phase and every patch produced from this
point forward. The audit is independent of the implementation history: existing
code, tests, documentation and prior audit reports are evidence to verify, not
authority to trust.

## 1. Preserve Existing Architecture

The audit preserves the system as designed:

- Architecture, service boundaries and ownership boundaries.
- Database schema, constraints, indexes and migration history.
- Public API, CLI and message contracts.
- State machines, business rules, ledger semantics and invariants.
- RabbitMQ topology (exchanges, queues, bindings, routing keys, DLQ paths).
- Existing technology choices and operational model.

The audit must not:

- Refactor for style or preference.
- Replace technologies or add unnecessary patterns/abstractions.
- Impose double-entry bookkeeping if the design does not use it.
- Change business logic merely to make a test pass.
- Weaken, delete or skip a test to obtain a green result.

A production change is allowed only when it fixes a confirmed defect or an
invariant/contract violation and the report contains a technical justification.
Prefer the smallest backward-compatible patch. A design limitation is documented,
not silently redesigned.

## 2. Evidence-Based Findings

Every finding must use this schema:

```text
ID:            AUD-<phase>-<sequence> (stable)
Severity:      Critical | High | Medium | Low
Class:         Confirmed defect | Potential risk | Design limitation |
               Missing coverage | Accepted risk
Location:      exact/path/file.ext:line
Root cause:    why the behavior is wrong, not just where it appears
Failure:       concrete scenario or reproduction steps
Invariant:     invariant, contract or requirement violated
Impact:        technical and operational impact
Fix:           proposed minimal correction (no speculative redesign)
Regression:    test that would fail before and pass after the fix
Evidence:      commands, logs, outputs, or explicit BLOCKED reason
```

Severity guidance:

- **Critical:** data loss/corruption, money movement error, security breach, or
  unrecoverable production outage with no safe recovery.
- **High:** invariant violation, duplicate/lost work, stuck or wedged processing,
  unsafe retry, major observability/contract gap, or credible production outage.
- **Medium:** incorrect edge behavior, bounded risk, missing guard, test gap that
  can hide a High finding, or operational degradation.
- **Low:** documentation drift, low-impact robustness/maintainability issue.

Every finding must be classified honestly. A suspicion without a demonstrated
failure is a **Potential risk**, not a Confirmed defect. A gap in tests is
**Missing coverage**, not proof that the code is broken. A deliberate trade-off is
**Design limitation** or **Accepted risk**, never silently counted as fixed.

## 3. Controlled Modification

Before any modification:

1. Check the current branch, `HEAD` and `git status`.
2. Record pre-existing user changes and never reset, overwrite or commit them.
3. Work from the baseline and keep each patch scoped to one subsystem.
4. Follow the sequence: **Identify -> Reproduce -> Explain -> Fix -> Regression
   Test -> Verify**.
5. Never commit or push audit changes unless the user explicitly asks.
6. Never delete volumes or persistent data outside an isolated test environment.

Phase 0 and Phase 1 are read-only with respect to application source code. Only
audit artifacts under `docs/audit/` may be written during those phases.

## 4. Honest Verification

Only these statuses may be used:

| Status | Meaning |
|---|---|
| `PASS` | The check was actually executed and produced evidence of success. |
| `FAIL` | The check was actually executed and did not meet the requirement. |
| `BLOCKED` | The check could not run because an environment, dependency, service or permission is missing. State exactly what is missing. |

Static reading is never reported as a runtime `PASS`. Logs, command output and
test results must be real. If a check was not run, its status is `BLOCKED` or it is
reported as unverified analysis -- never as `PASS`. A blocked check is not a pass,
and an unexecuted test is not evidence.

## 5. Legacy Audit Artifacts Rule

All pre-charter audit material has been moved to `docs/audit/history/` and is
retained without modification.

- History may be consulted only to cross-check for previously missed issues.
- No `PASS`, `FIXED`, `RESOLVED` or severity claim from history is inherited.
- Every historical finding must be independently re-validated against the
  current code and, where runtime evidence is claimed, re-executed.
- If history conflicts with current evidence, current reproducible evidence wins
  and the discrepancy is recorded.
- Historical probes/scripts are not trusted tooling; inspect them before use.

## 6. Patch & Engineering Explanation Protocol

Each patch is delivered separately by subsystem and includes:

```text
Finding ID:
Subsystem:
Root cause:
Original behavior:
Corrected behavior:
Files changed:
Why this is minimal / backward compatible:
Regression test:
Verification evidence (PASS/FAIL/BLOCKED):
Trade-offs:
  - Consistency:
  - Availability:
  - Latency:
  - DB locks / transaction scope:
  - Connection pool:
Rollback:
```

No patch is accepted without a regression test that fails on the pre-fix code
(or a documented, justified reason why such a test is impossible) and passes on
the fixed code. Trade-offs must be explicit rather than hidden.

## 7. Deliverables and Stop Conditions

Phase 0/1 deliverables:

- `docs/audit/REPOSITORY_INVENTORY.md`
- `docs/audit/PHASE_1_AUDIT_REPORT.md`
- `docs/audit/AUDIT_CHARTER.md` (this file)

The audit stops and reports `BLOCKED` rather than guessing when a claim requires
an unavailable runtime, database, broker, provider, credential or platform. Code
changes begin only after Phase 0/1 findings are reviewed and the user authorizes
the patch phase.
