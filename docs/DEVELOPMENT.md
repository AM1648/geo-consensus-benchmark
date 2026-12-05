# Development workflow

Status: approved lightweight development policy. Applies alongside the nine specifications in [spec/](spec/). It changes development process, not protocol correctness, research scope or acceptance gates. The goal is to deliver working software and credible benchmark results with minimal administrative overhead.

## 1. Working approach

Use lightweight specification-driven, iterative development with risk-based testing. Start with Raft and a runnable benchmark vertical slice; add the remaining protocols in the order of [IMPLEMENTATION_PLAN.md](spec/IMPLEMENTATION_PLAN.md). M1–M3 can overlap. Use known requirements to shape shared infrastructure; generalize when actual consumers demonstrate the need. Do not build a universal consensus framework upfront.

For each coherent task:

1. Select the next useful change; read relevant requirements, code and tests.
2. Implement the functionality, making routine decisions autonomously. For complex mechanisms, resolve safety-critical ambiguity and complete applicable source audits first.
3. Run targeted tests; review the change yourself and fix findings. Request additional review only when risk warrants it.
4. Verify the task's acceptance criteria and relevant regressions; record material limitations and tests not run.
5. Update the existing milestone checklist and any affected requirements or significant decisions. Prepare a small coherent commit, committing according to the owner's instructions and repository permissions.

A few sentences describing objective, scope and expected behavior are sufficient for an ordinary task. Use more detail when it prevents a genuine correctness or integration error. Do not require a separate plan, implementation ticket file, review artifact or test report for every change. Refine later milestones when approaching them, not all at project bootstrap.

## 2. People and agent roles

| Context | Responsibility |
|---|---|
| Project owner | Research scope, consequential decisions, approval of changes to frozen requirements |
| ChatGPT project | Research, protocol-paper interpretation, architecture, planning and difficult design decisions |
| Implementing agent (Codex) | Read repo context; implement, test, debug, review and maintain code and docs |

One implementing agent is sufficient. There is no mandatory four-agent pipeline. A fresh review session is useful for difficult consensus commitment/recovery, ballot or dependency logic, ownership transfer, quorum construction and durability changes. It may be the same model with fresh context and the relevant code/paper. Use it when the risk or ambiguity justifies the cost; routine changes need only the implementer's review and tests. The owner need not manually approve every implementation step.

## 3. Decision authority

| Decision | Policy |
|---|---|
| Naming, packages, private APIs, data structures, utility libraries, local refactoring, test details | Implementer decides; follow existing conventions |
| Shared/public component interfaces | Implementer decides within approved architecture; record material rationale and compatibility implications |
| Protocol transitions and invariants | Follow authoritative papers and documented fixes; complete required audit, never invent a safety mechanism |
| Unresolved safety-critical behavior or significant architectural trade-off | Research and focused review; escalate unresolved consequential choices to owner |
| Research scope, benchmark fairness, frozen requirements, major changes to approved architecture | Owner approval before affected implementation or experiment changes |
| Pilot-determined parameters | Measure, record evidence, then freeze as required by specs; do not guess or tune after primary results |

Do not ask questions just because multiple routine implementation options exist. Choose a reasonable reversible solution and continue. If an issue is consequential, explain the concrete conflict, options and recommendation; block only the affected work. Record approved changes in the relevant existing specification and DECISIONS.md.

## 4. Engineering conventions

Java 21, Gradle multi-module monorepo and wrapper, pinned dependencies, Linux, Docker Compose, Java clients, Python orchestration/analysis and the external checker follow the master specification. The following are recommended engineering defaults, not new frozen research parameters:

- JUnit 5 for Java tests; YAML configuration with typed objects and validation; SLF4J + Logback with structured logs; Google Java Format enforced through Gradle. Choose and pin compatible library/plugin versions during bootstrap.
- Keep GitHub Actions minimal: one CI workflow (`.github/workflows/ci.yml`) on pushes to `main` and pull requests targeting `main`, using Java 21 and the Gradle wrapper. Run the normal fast Gradle verification command (build, formatting and unit tests; bounded fast simulations as they become available). Provide local commands for extended simulation, integration and benchmark smoke tests. Do not add separate extended-test, release, container-publication or benchmark workflows at bootstrap. Full benchmark campaigns run on the dedicated Linux host, not GitHub-hosted runners.
- Maintain a concise root README during repository bootstrap: build/test/run commands, prerequisites and links to the spec. Use Git history for change history; keep independent implementation provenance and exact paper revision information as required by PROTOCOL_REFERENCES.md.

Prefer simple, readable implementations over speculative extensibility. Preserve asynchronous I/O, durability gates, protocol-specific state and real/simulated environment seams. Optimize only after correctness and a measured bottleneck justify the change.

## GitHub and publication

- Host the Git monorepo on GitHub, public from the beginning, with `main` as the default branch. The suggested repository name is `geo-consensus-benchmark`; the owner/account and final remote URL are established at bootstrap.
- License project-owned material under Apache License 2.0 from the first public commit. Include the complete root `LICENSE` file, preserve third-party licenses and notices, and publish only material the project owner has the right to distribute. Check applicable university publication rules; do not publish confidential material, credentials or copyrighted third-party material without authorization.
- Use small coherent commits and lightweight feature branches for substantial or safety-critical changes. Direct commits to `main` are acceptable for small, validated changes. Pull requests and GitHub Issues are optional when useful; no mandatory GitHub Projects or elaborate branch policy. The existing implementation plan remains the milestone/backlog source of truth.
- Tag significant milestones when useful. GitHub Releases and GitHub Container Registry are optional, not bootstrap requirements. Do not add release automation without a concrete need.
- Track source, specs, configurations, build/deployment scripts, analysis code and shareable reproducibility metadata in Git. Keep raw histories, large datasets, generated logs, WALs, snapshots, build outputs and secrets outside Git; configure `.gitignore` at bootstrap. Publish selected small, verified figures or summary datasets when useful and permitted. Store large evidence externally with reproducible references/checksums when needed.
- Agents may make routine local branches and commits and push validated changes to explicitly authorized repositories/branches when the owner has granted that access. Do not create or alter remote visibility, publish sensitive material, force-push, rewrite shared history or perform destructive Git operations without explicit authorization. Never commit credentials.

## 5. Risk-based testing and review

| Risk / component | Appropriate verification |
|---|---|
| Low: build setup, plotting, trivial utilities | Build or smoke check, representative behavior only |
| Medium: configuration, metrics, orchestration | Representative valid/invalid inputs, accounting and failure handling |
| High: KV execution and deduplication | Behavioral tests, retry/ordering cases and regression tests |
| Critical: consensus transitions, recovery, quorums, WAL/snapshots | Source audit, invariants, targeted adversarial tests, deterministic simulation and real integration where relevant; fresh review when justified |

| When | Run |
|---|---|
| During edits | Targeted compilation/tests and relevant regressions |
| Before task completion | Affected component tests and fast regression suite |
| Before milestone completion | Applicable extended simulation, integration and fault tests |
| Before protocol benchmark admission | All mandatory applicable gates in TESTING_SPEC.md, including the minimum 1,000 randomized simulation seeds per fundamental protocol, extension tests, topology/fault coverage and mandatory linearizability checks |

The full acceptance coverage remains binding. Do not repeat expensive tests after unrelated small changes, require arbitrary code coverage targets, test trivial accessors or framework internals, overuse mocks, or insist on strict test-first ordering. Do not create a sophisticated general-purpose test framework beyond the project needs. Keep deterministic simulation and regression tests for meaningful bugs; preserve failure seeds/traces. A known safety violation or failed mandatory correctness gate blocks promotion. Benchmark history collection/checking remains configurable under WORKLOAD_SPEC.md; do not conflate an unchecked run with PASS.

## 6. Documentation policy

Keep these nine active specification documents: IMPLEMENTATION_SPEC, PROTOCOL_REFERENCES, PROTOCOL_SPEC, INFRASTRUCTURE_SPEC, WORKLOAD_SPEC, EXPERIMENT_SPEC, TESTING_SPEC, IMPLEMENTATION_PLAN and DECISIONS (all under `docs/spec/`). This file and root `AGENTS.md` are the two additional development policy documents. No separate PROGRESS.md or mandatory task/design tree.

- Routine implementation: code, meaningful tests and concise comments are sufficient.
- Significant decisions: update the relevant existing specification; use DECISIONS.md for material rationale and unresolved gates, not every local choice.
- Complex safety-critical mechanism: fulfill AUD-001 and TEST-004 with focused transition, persistence, execution and recovery evidence and source/test links. Extend the relevant protocol section or add a concise linked note only when it improves usability. Do not duplicate the whole paper or code.
- Progress: update the current checklist and blockers in IMPLEMENTATION_PLAN.md. Use Git history for completed detail. Keep the README practical, not another specification.
- Remove or revise obsolete content instead of stacking conflicting versions. A new standalone document requires a real need; no per-task Markdown, review or validation artifact by default.

## 7. Definition of done

An ordinary task is complete when the requested behavior is implemented, relevant tests and fast regressions pass, no known in-scope correctness problems remain, and significant decisions/progress are reflected in existing documentation. State actual test commands and results, skipped checks and their reasons. Unmet acceptance criteria must remain open; do not mark a task complete on compilation alone.

Safety-critical tasks additionally require the applicable source audit, invariant/failure checks and focused review where justified. A milestone or protocol is complete only when its required exit conditions and applicable mandatory gates are satisfied. This policy reduces repeated work, not the strength of the final correctness evidence.

## 8. Starting point

Use the M1 checklist in IMPLEMENTATION_PLAN.md. Bootstrap the repository and build/test tools; then establish the smallest usable scheduler/runtime/storage/transport seams and begin the Raft audit and simulated vertical slice. Add real persistence, snapshots, transport and benchmark orchestration incrementally. Resolve the open gates listed in DECISIONS.md at the appropriate component or pilot stage. Do not delay repository bootstrap for later protocol audits or WAN measurement acquisition.
