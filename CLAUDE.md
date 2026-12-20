# CLAUDE.md

All project instructions live in `AGENTS.md` (shared by every AI coding
tool) and are imported here:

@AGENTS.md

## Claude Code specifics

- Skills in `.claude/skills/`: `pipeline-scaffolder` (add an entity end to
  end) and `dq-auditor` (investigate data-quality results).
- Subagents in `.claude/agents/`: `code-reviewer` (checks the hard rules
  above; use it after changing pipelines, contracts or the gold job) and
  `docs-writer` (READMEs, ADRs, architecture docs).
- Keep `AGENTS.md` the single source of truth: put new rules there, not here.
