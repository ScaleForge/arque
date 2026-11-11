# Coding Guidelines

Use these guidelines for Arque's event-sourcing core and MongoDB/Kafka adapters. Follow [Test Guidelines](test-guidelines.md) for regression coverage and verification.

## Types, IDs, and Serialization

1. Keep event, aggregate, snapshot, and adapter payload types precise. Reuse existing contracts rather than using `any` casts to bypass type errors or introducing redundant type aliases.
2. Preserve the established ID types and encodings. Do not impose MongoDB `ObjectId` conventions on core aggregate IDs or Kafka message keys; convert only at the boundary that requires it.
3. Preserve runtime types through serialization and deserialization, including nested objects and array elements. When changing serialization, add round-trip coverage for the affected types rather than field-specific conversion workarounds.
4. Preserve absent or unchanged optional values as `undefined`; use `null` only when the existing contract represents an intentionally cleared value. Do not default absent values to empty strings or indiscriminately convert empty strings to `null`.
5. Do not rely on `undefined` as a database query filter. Use explicit conditions supported by the MongoDB/Mongoose API, and preserve the difference between missing and null fields where relevant.

## Public APIs and Package Boundaries

1. Preserve compatibility for exported types, method signatures, event envelopes, persisted records, and serialized messages. Do not abruptly remove fields or change their meaning; identify compatibility implications before changing public contracts.
2. Keep backend-specific behavior in its adapter. Core code should depend on its adapter contracts, not MongoDB/Mongoose or Kafka client details.
3. Expose only the intended public API through each package's `src/index.ts`. Keep implementation helpers private or protected when they are not part of that API.
4. Use explicitly typed parameter objects rather than passing unstructured request or client objects across boundaries. Keep results consistent across success, empty, and error paths according to the existing contract.
5. Prefer extending the existing owning package or component for closely related behavior over introducing a new module or abstraction prematurely.
6. Preserve adapter lifecycle behavior, including initialization and closing resources. Do not add thin wrappers around third-party clients unless they add behavior or isolate a real boundary.

## Aggregates, Events, and Concurrency

1. Evaluate state-dependent transitions and persist their changes against the same aggregate version. Avoid checking state and then reloading it through a generic update that can invalidate the decision.
2. Preserve optimistic-concurrency checks, event ordering, and replay behavior. A retry must not silently bypass a conflict or duplicate a persisted effect.
3. Use past-tense names for completed facts; distinguish requests from completed events when defining examples or new event contracts. Keep consumer-domain terminology out of shared library contracts.
4. Domain events describe facts rather than replacing the snapshot mechanism. Keep payloads minimal, but do not remove fields that existing replay or consumer contracts require.
5. Prefer explicit, single-purpose methods over generic methods driven by unrelated modes or branching configuration. Necessary validation, state transitions, and error handling are not violations of this rule.
6. Do not introduce asynchronous event indirection for local operations without a clear boundary or asynchronous-processing reason.
7. Keep event payloads flat unless nesting has domain meaning. Avoid new generic property bags for backend-specific attributes.

## Async Operations and Failure Handling

1. Await asynchronous work whose completion affects the operation's result. Preserve existing acknowledgement, checkpoint, and persistence ordering rather than reporting success before required work completes.
2. For fail-fast operations, stop on error rather than continuing with later items. Where the existing contract isolates failures per item, retain that behavior and report failures at the appropriate boundary.
3. Bound concurrency for fan-out or batch work. Do not turn a bounded queue or ordered stream into an unbounded `Promise.all` over input-sized work.
4. Keep retries scoped to recoverable failures under the existing adapter policy. Do not swallow storage or publishing errors, or retry a non-idempotent operation without accounting for duplicate effects.
5. Avoid catch-and-rethrow and no-op `try/catch` blocks. Catch errors only to change behavior, add useful context, clean up resources, or implement recovery.

## Simplicity and Naming

1. Prefer direct implementations over unnecessary indirection. A little duplication is acceptable when clearer than a one-off helper, wrapper, type parameter, or abstraction.
2. Extract helpers for actual reuse or to make long or complex methods understandable, not merely to rename a single expression. Reuse existing components instead of duplicating their behavior.
3. Minimize intermediate variables and unnecessary destructuring when direct access is clearer; retain names that explain a meaningful concept or calculation.
4. Use clear names such as `aggregate`, `event`, `snapshot`, `checkpoint`, and `fixture`, not vague abbreviations or single-character names. Use established technical abbreviations where appropriate.
5. Name methods after their result or behavior rather than generic implementation actions. Match nearby class, dependency, and file naming conventions.
6. Match the repository's TypeScript and ESLint style. Do not mix unrelated formatting or refactoring into a behavior change.

## Database Queries, Caches, and Integrations

1. When changing frequent MongoDB lookups, verify that existing indexes support their filters and sort order. Keep index changes in the owning adapter's established initialization/schema flow; consider compatibility with existing data.
2. Use explicit projections when a lookup needs only part of a record, without omitting fields required for decoding or consistency checks.
3. Keep caches bounded and choose expiry according to freshness requirements. Do not derive an uncapped cache size from caller input.
4. When writes require cache invalidation, invalidate only after success and preserve unrelated entries. Use the existing cache API instead of rebuilding the cache unnecessarily; test write-failure behavior.
5. Keep credentials and connection secrets out of source, logs, fixtures, and event payloads. Use the existing configuration contract rather than hardcoded environment identifiers.
6. Validate integration configuration at the established boundary. Do not silently construct partially configured clients or introduce environment-specific behavior unrelated to the adapter contract.
