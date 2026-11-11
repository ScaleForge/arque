---
name: clarify
description: Clarify requirements and stress-test a plan, decision, or idea through a decision-tree interview. Use when the user asks to clarify a request, wants to explore requirements, or wants to resolve ambiguities before planning or implementation.
---

# Clarify

Interview the user until you reach a shared understanding. Map the request as a
**design tree**: every decision branches into the decisions that depend on it.

## Work in rounds

The **frontier** is every unresolved decision whose prerequisites are already
settled: the questions you can ask now without guessing at answers you have not
heard yet. Ask the whole frontier in one call to OpenCode's built-in `question`
tool, then wait for the user's answers before the next round. Do not use
plain-text question lists instead.

Build the tool's `questions` array with one entry per independent question:

- `header`: a short title (at most 30 characters).
- `question`: the full question prompt.
- `options`: concise `label` and `description` pairs. Put the recommended option
  first and include `(Recommended)` in its label.
- Set `multiple: true` only when multiple choices are appropriate.

Free-form answers are automatically available; do not add a "Type your own answer"
option or another custom-answer option.
Keep questions independent within a round. If one question's answer depends on
another question that is still open, ask it in a later round instead.

After each answer, update the design tree: settled decisions move the frontier
outward and unblock dependent questions. Recompute the frontier and ask the next
round. Do not silently settle unanswered decisions.

## Find facts; ask for decisions

Finding facts is your job, not the user's. Inspect available context and look up
facts you can discover from the repository, environment, tools, or documentation
instead of asking the user to supply them. Follow applicable repository
instructions and Serena-first exploration requirements.

When delegation is permitted, dispatch `scout` for missing repository facts.
Provide the relevant context, specific questions, scope, and desired exploration
depth. For other factual research, use a suitable permitted read-only subagent
or research tool. Never delegate implementation as part of clarification.

Do not block unrelated questions on running research. Treat an outstanding
exploration as an unsettled prerequisite: only its downstream questions wait for
the result. Ask the rest of the frontier now and incorporate verified findings
when available. Clearly distinguish facts from assumptions and report research
limitations instead of treating guesses as facts.

Decisions belong to the user: present the choices and recommendation, then wait.
Respect the current agent's permissions. If direct questions are prohibited,
report unresolved decisions and the required clarifications to the main agent
rather than asking the user or choosing an interpretation yourself.

## Finish with confirmation

Clarification is complete when the frontier is empty: every relevant branch of the
design tree has been visited, with nothing left silently assumed. Summarize the
agreed objective, scope and exclusions, constraints, decisions, and success
criteria in conversational prose. Use the `question` tool to request confirmation
that this captures the shared understanding, then wait for the response. If
questions are prohibited, return the summary to the main agent for confirmation;
never bypass the permission constraint.

Do not implement changes, execute a plan, or take other consequential action
until the user explicitly confirms the shared understanding. Confirmation ends
clarification; any next action still requires the applicable authorization, planning,
and review workflow.
