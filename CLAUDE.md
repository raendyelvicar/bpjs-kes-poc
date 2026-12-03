# CLAUDE.md

## Change documentation (required)

For every change to this project (code, ksqlDB queries, scripts, connector or Kibana config, env examples), write a
change document in `docs/` as part of the same change. Do this without being asked.

- **Name:** `docs/<topic>-changes.md`. If the change continues a topic that already has a document, update that
  document instead of creating a new one.
- **Audience:** team members and reviewers who did not write the change.
- **Content:** follow `docs/telegram-grouping-changes.md`:
  1. Summary: what changed and why.
  2. Files changed, and the base commit if the change is not committed yet.
  3. Details of each change.
  4. Before/after examples. Run them; do not guess. For ksqlDB regexes, note that ksqlDB uses Java's regex engine.
  5. Things to know: risks, side effects, edge cases.
  6. Deploy steps for each environment (`--env local | dev | staging`).
- If the change affects what `README.md` says, update `README.md` too.
- In the final reply, link the document.
