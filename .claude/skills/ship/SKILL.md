---
name: ship
description: Verify, commit, push and open a PR for the current branch following this repo's workflow.
disable-model-invocation: true
---
1. Stop and ask if on main or if nothing changed.
2. Run `./mvnw -B verify` in every module with changed files. Stop on failure and show the output.
3. Stage only intended files (never `git add .`). Commit with a Conventional Commit message explaining why.
4. Push, then `gh pr create` using .github/pull_request_template.md. Use "Part of #N" or "Closes #N".
5. Run `gh pr checks --watch` and report. Never merge.