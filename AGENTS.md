# Coding agent instructions

## Read and follow

- Start with [IMPLEMENTATION_SPEC.md](docs/spec/IMPLEMENTATION_SPEC.md), [IMPLEMENTATION_PLAN.md](docs/spec/IMPLEMENTATION_PLAN.md) and [DEVELOPMENT.md](docs/DEVELOPMENT.md). Read only the additional specifications relevant to the task. They are the authoritative repository context; do not rely on chat history.
- Respect frozen research requirements and mandatory testing gates. Implement consensus independently from the cited papers and identified correctness fixes; never copy or reuse public consensus implementation code or protocol logic. Shared project code and general-purpose libraries are allowed.
- If a paper or safety requirement conflicts with an approved project requirement, stop the affected work, explain the conflict and resolve it before proceeding. Never invent protocol transitions, bypass durability or fabricate measurements.

## Work iteratively

- Select a coherent next task from the current milestone or the user's request. Inspect existing code and implement a focused change. Do not plan the entire project or create abstractions for hypothetical future consumers.
- Make routine engineering decisions independently. Ask the owner only for consequential choices affecting research scope, frozen requirements, fairness, major architecture or unresolved safety-critical behavior. Continue unrelated work if a blocker is local.
- Implement, run relevant tests, review your changes, fix findings, and update the current checklist. Use fast feedback for ordinary edits and the mandatory full gates at milestone/benchmark admission as specified in TESTING_SPEC.md.
- For safety-critical logic, check the relevant paper, state transitions, invariants, persistence ordering and failure/recovery cases. Use the same production protocol logic in simulation. Request fresh review on demand for difficult or high-risk changes, not for routine utilities.
- Keep changes reviewable and do not rewrite unrelated code. Report actual test commands and outcomes, tests not run, blockers and material assumptions. Never report a test as passing unless executed successfully.

## Engineering conventions

- Prioritize correctness, readability, simplicity, and maintainability. Avoid boilerplate, unnecessary abstractions and design patterns, and speculative infrastructure. Use Java 21 records, sealed interfaces, pattern matching, and switch expressions where they improve clarity.
- Prefer mature general-purpose libraries for generic functionality when they meet a concrete need. Use heavyweight application frameworks only when a concrete requirement justifies them. Routine library selection needs no owner approval.
- Prefer native records for simple immutable data. Use Lombok selectively for boilerplate such as `@Slf4j`, `@RequiredArgsConstructor`, `@Getter`, and `@Builder`. Keep consensus state mutations, exception handling, concurrency, and durability boundaries explicit.
- Use JUnit 5 and AssertJ. Use Awaitility where appropriate for real asynchronous integration tests, jqwik for meaningful property-based tests, and Mockito sparingly. Prefer real implementations, deterministic simulation, and controllable test doubles for correctness-critical tests.
- Centralize and pin Gradle dependency and plugin versions in `gradle/libs.versions.toml`. Choose Java 21-compatible dependencies with appropriate licensing and keep test-only dependencies off production runtime classpaths.

## GitHub and Git

- Use `dev` for routine implementation and integration. Branch from `dev` for substantial, risky or isolated changes and merge back after validation. Reserve `main` for validated milestone releases.
- Compile and run relevant tests before committing. Update the implementation checklist and commit and push each validated step with a concise Conventional Commits-style message.
- Creating branches, committing, pushing to `dev` and feature branches on `origin`, and merging feature branches into `dev` are authorized. Merging into `main` or pushing implementation changes directly to it requires explicit owner approval. Pull requests are optional.
- Never force-push, rewrite published history, discard user changes, or commit credentials or generated benchmark artifacts. Follow [DEVELOPMENT.md](docs/DEVELOPMENT.md) for publication rules and preserve the Apache-2.0 root LICENSE and third-party notices.
- Keep one fast GitHub Actions workflow for pushes to `main` and `dev` and pull requests targeting either branch. Run expensive checks locally at the appropriate gates.

## Keep documentation lean

- Prefer code and tests for implementation details. Update existing specs only when behavior, requirements, consequential choices or essential design rationale change.
- Maintain progress in IMPLEMENTATION_PLAN.md and decision history in DECISIONS.md. Do not create mandatory per-task plans, review reports, progress files or redundant design documents. Add concise protocol audit notes only when needed to satisfy the existing audit gates.
- Do not silently change a frozen requirement or mark an unresolved gate complete. Follow the definition of done and autonomy rules in DEVELOPMENT.md.
