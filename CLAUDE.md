# Rules for Claude Code in this repo

Read PROJECT_CONTEXT.md first. I am ROLE A (scraper). Work only in my scope.

## Git rules (STRICT)
- NEVER run: git add, git commit, git push, git merge, git rebase, git reset, git stash, git tag.
- ALLOWED: git pull (run it first, before starting work), git fetch, git status, git diff, git log, git branch, and creating a branch (git switch -c / git checkout -b).
- Work only on the branch feature/scraper. Never work directly on main.
- When changes are ready, STOP and give me the git commands as plain text (add / commit / push). I run them myself.
- Commit messages: do not mention Claude or any AI, no Co-Authored-By or similar lines.

## Style
- Code and comments in English, explanations to me in simple Russian.
- Give steps one by one, briefly explain what was done and why.
