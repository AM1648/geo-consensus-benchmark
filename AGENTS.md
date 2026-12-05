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

## GitHub and Git

- The intended remote is a public GitHub repository on `main`, licensed Apache-2.0 from the beginning. Keep the root LICENSE and third-party notices intact. Follow publication and Git rules in DEVELOPMENT.md.
- Keep GitHub Actions minimal: one fast verification workflow. Run expensive checks locally at the appropriate gates; do not introduce release, extended-test or publishing automation without a concrete need.
- Make small coherent commits and use feature branches for substantial changes. Push only to owner-authorized remotes/branches with granted access. Do not force-push, rewrite shared history, change repository visibility or perform destructive Git operations without explicit authorization. Never publish secrets, private data, large generated artifacts or material the owner lacks rights to distribute.

## Keep documentation lean

- Prefer code and tests for implementation details. Update existing specs only when behavior, requirements, consequential choices or essential design rationale change.
- Maintain progress in IMPLEMENTATION_PLAN.md and decision history in DECISIONS.md. Do not create mandatory per-task plans, review reports, progress files or redundant design documents. Add concise protocol audit notes only when needed to satisfy the existing audit gates.
- Do not silently change a frozen requirement or mark an unresolved gate complete. Follow the definition of done and autonomy rules in DEVELOPMENT.md.
