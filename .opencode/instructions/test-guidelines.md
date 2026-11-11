# Test Guidelines

Use these guidelines when writing or running Arque tests. Follow [Coding Guidelines](coding-guidelines.md) for implementation and compatibility rules.

## Test Commands

Run commands from the repository root using npm/npx. Prefer a relevant file or case before a broader suite.

```bash
# One project (Nx may also run dependency test targets via nx.json).
npx nx run @arque/core:test --runInBand --skip-nx-cache

# One file, with paths relative to the selected workspace.
npm test --workspace=@arque/core -- --runInBand --runTestsByPath src/libs/aggregate-process.test.ts
npm test --workspace=@arque/mongo-store-adapter -- --runInBand --runTestsByPath tests/finalize-aggregate.test.ts
npm test --workspace=@arque/kafka-stream-adapter -- --runInBand --runTestsByPath src/index.test.ts

# One named case within a selected file.
npm test --workspace=@arque/core -- --runInBand --runTestsByPath src/libs/aggregate-process.test.ts -t '<test name>'

# Broader checks, when warranted by the change and authorized.
npx nx affected --target=test --base=<base-ref> --head=HEAD --runInBand --skip-nx-cache
npm test

# Required repository validation after code changes.
npx nx run-many --target=typecheck,lint --skip-nx-cache
```

- Test-bearing Nx projects are `@arque/core`, `@arque/mongo-store-adapter`, and `@arque/kafka-stream-adapter`.
- `@arque/mongo-config-adapter` currently has no test script; do not assume a test target exists for every workspace.
- Root `npm test` runs `lerna run test`; it is a broad package test run, not an affected-only command.
- Choose actual base/head refs for affected runs. Use `--skip-nx-cache` when fresh execution is required, and report whether results were executed or cached.
- The Mongo store package script sets `NODE_OPTIONS=--experimental-vm-modules`. Use its workspace script or Nx target so that option is retained rather than invoking bare Jest from the root.
- Use `--runInBand` for a predictable low-concurrency run, especially with Mongo replica-set fixtures. Do not combine it with Jest's `--maxWorkers`.

## Test Environment and Fixtures

- Follow the target package's Jest configuration and existing fixtures before adding new setup or dependencies.
- Mongo store integration tests use `tests/helpers/fixture.ts`: `setupFixture()` starts a three-member `MongoMemoryReplSet` using MongoDB 8.0.3, supplies the store and connection, and returns `teardown()`.
- These tests need the MongoDB binary available locally or downloadable by `mongodb-memory-server`, plus permission to start processes and bind local ports. A binary-download or sandbox failure is an environment blocker, not evidence that assertions passed.
- Existing Kafka adapter unit tests mock `kafkajs`; do not require a live broker for those tests. Only provision external services when the selected suite actually requires them.
- Do not assume the example application's Docker Compose stack or a production `.env` file is required for package unit tests.
- Reuse `setupFixture()` when available. Keep helper APIs minimal and arrange scenario-specific data inside tests rather than adding configuration branches or multiple near-identical fixture helpers.
- Use a fixture's `teardown()` instead of manually closing its resources in each test. Await cleanup, including connections, stores, and replica sets. Retain exception-safe cleanup where resource ownership requires it.
- Restore Jest mocks, replaced properties, timers, and other shared state in the appropriate cleanup hook. Avoid routine `try/finally` in otherwise straight-line unit tests when hooks provide reliable cleanup.

## Writing Tests

1. Follow existing placement: core and Kafka tests are colocated under `src/**/*.test.ts`; Mongo store integration tests are under `tests/`.
2. Use one root `describe` per new test file, nesting method or scenario groups beneath it. Keep reusable fixture helpers outside the suite; use `describe('#methodName', ...)` where appropriate for method-focused groups.
3. Keep each test focused on one behavior and boundary. Prefer one action under test, with setup helpers for prerequisites; use separate tests or uniform `test.each` rows for independent scenarios. Replay, retry, and concurrency tests may require multiple calls to demonstrate the behavior.
4. Use realistic but minimal data. Name fixtures `fixture`, not `f`, and give regression cases descriptive names that explain the expected behavior.
5. Assert observable results and required side effects rather than incidental implementation details. Do not mock away the persistence behavior an integration test is intended to verify.
6. Cover success, empty and boundary inputs, relevant errors, and compatibility with existing contracts. Add a reproducing test for a bug before changing implementation when feasible.
7. For aggregate changes, cover the affected version checks, state transitions, replay, and ordering. For store changes, cover persisted results and failure atomicity. For stream changes, cover serialization, ordering, and publishing failures as applicable.
8. Add round-trip tests when serialized payloads or runtime types change. Include nested values and arrays when relevant, and preserve compatibility with existing stored events or messages.
9. For batch failures, verify per-item outcomes if failures are isolated, or verify later items are not processed if the contract is fail-fast. For retries, verify the relevant duplicate-effect or idempotency guarantee.
10. Use `test.concurrent()` only when scenarios and fixtures are independent. Do not parallelize tests that share mutable mocks, databases, timers, or lifecycle resources without isolation.
11. Do not add tests that exercise only TypeScript declarations unless they validate a runtime or generated contract. Update obsolete tests after intentional behavior changes rather than leaving them disabled with `test.skip`.

## Scope and Verification

- Start with the affected files or cases. Broaden to project, affected, or full-suite runs only when justified; explain the reason and obtain approval for broader runs through the main agent when delegated.
- When a public contract changes, cover it at the owning package boundary, not only through private helpers. Include negative and backward-compatibility scenarios relevant to the change.
- After code changes, run the repository typecheck/lint command above and `graphify update .`, as required by repository instructions. Documentation-only changes do not require full code validation.
- Record exact commands and results, including test counts, failures, cache use, and environmental blockers. If a required suite cannot run, state what remains unverified and why; do not weaken assertions or skip tests to hide a failure.
