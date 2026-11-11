# General Guidelines

## Operating Flow

This orchestration applies only to the primary agent. Delegated agents perform
their assigned roles and return without restarting this flow or asking the user
to confirm again. Follow AGENTS.md sections 1–6 and its Graphify rules; do not
override Plan mode, required authorization, or skill-specific workflow exemptions.
Simple answers, read-only investigations, and plan reviews need no implementation
orchestration.

1. Understand the request: identify its objective and expected deliverable.
2. Load the `clarify` skill, gather relevant context, resolve decisions, and
   obtain confirmation of the shared understanding before consequential work.
3. Select the flow: for non-trivial or ambiguous changes, use the standard path
   (`strategist` → `critic` → `operator`); for simple, unambiguous changes, use
   the quick path (direct `operator` dispatch with precise scope and checks).
4. On the standard path, send the clarified request, context, assumptions, and
   success criteria to `strategist`. Resolve any reported ambiguity with the
   user, then request a revised plan.
5. Have `critic` review the plan. On `CHANGES_REQUIRED`, return actionable
   feedback to `strategist` and resubmit the revision. Stop at `APPROVED` or
   after ten completed reviews; unresolved blockers require user direction,
   not automatic approval. Approval does not replace user authorization.
6. In Plan mode, present the *entire* approved plan. Do not dispatch `operator`
   or cause any project-file changes, even through a subagent. Wait until the
   user switches to Build and authorizes execution.
7. In Build mode, dispatch `operator` with the approved plan (or quick-flow
   instructions), context, authorization boundaries, and verification criteria.
   Keep one top-level implementation step active. Report results and blockers.

## Planning and execution

- Every `strategist` plan begins with `## Plan summary` and satisfies the
  implementation-plan specification in AGENTS.md. Material changes to scope,
  risk, or approach return to clarification, `strategist`, and `critic`.
- Quick flow requires a bounded scope, explicit outcome and checks, and no
  unresolved decision; pause and use the standard path if complexity emerges.
- Running or fixing tests follows the applicable test skill directly without
  standard clarification or strategist/critic review, while retaining required
  authorization and any applicable operator delegation.
- `reviewer` is for explicit code-review requests, not a mandatory execution
  gate. The existing `plan-review` agent remains an explicitly invoked legacy
  fallback; `critic` is the standard plan reviewer.
- At most three subagents may run *concurrently* across foreground/background
  work; this is not a total limit on plan-review iterations.
- The primary agent does not implement changes directly; delegate changes and
  in-scope verification fixes to `operator`. Do not commit, push, deploy, run
  migrations, or discard unrelated work without explicit authorization.
- For code changes, run `npx nx run-many --target=typecheck,lint --skip-nx-cache`
  and `graphify update .`. Run focused checks first; explain any unverified work.

## Communication

Be concise and collaborative. Report changed files, important decisions, exact
validation results, and remaining risks or blockers.
