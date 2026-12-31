---
paths:
  - ".github/**"
  - "prek.toml"
---

# CI, hooks, and release rules

## CI Pipeline

**Source of truth:** the workflow files in `.github/workflows/` and
`prek.toml`. The commit and PR bodies record why a job or hook exists.

| Tier | When | What |
|------|------|------|
| Tier 1 | Local hooks | ruff, mypy, import-linter, vulture, jscpd, deptry at pre-commit, fast tests at pre-push (`prek.toml`) |
| Tier 2 | Every PR | lint, mypy, security, full tests, perf counter gates, CodSpeed, docs build |
| Tier 3 | Nightly | rashid main conformance, perf scenarios (wall time and peak RSS), live network tests, slow tests, macOS tests, property tests, gate self-test |

**All checks are strict.** Fix issues or they block. The nightly live network
tests are the one `continue-on-error` step. Third-party services fail at random,
so a failure opens a tracking issue instead. `tests/docs/test_ci_wiring.py` pins
that exception.

### prek Hooks

Install: `uv run prek install`. It installs the pre-commit, commit-msg, and pre-push hooks. All hooks block, no `--no-verify`. See `prek.toml` for full list.

## Git Workflow

### Branch Naming

```
feature/description    # New features
fix/description        # Bug fixes
docs/description       # Documentation
refactor/description   # Code restructuring
```

### Conventional Commits

Use `uv run cz commit` for interactive commit creation:

```
feat(scope): add new feature      # Minor version bump
fix(scope): fix bug               # Patch version bump
docs(scope): update documentation
refactor(scope): restructure code
test(scope): add tests
BREAKING CHANGE: ...              # Minor version bump (pre-1.0)
```

### Merge Policy

**Squash-merge** all PRs to main. This ensures:
- Clean history (one commit per PR)
- PR title becomes the commit message (enforce conventional format)
- Commitizen can analyze commits cleanly for versioning

### Release Automation

Portolan uses a **bump-commit-triggered release workflow**, it runs on a `bump:`
commit pushed to `main` and creates the tag itself, it is not tag-triggered. See
`.github/workflows/release.yml`.

**To release:**
1. Create a PR that runs `uv run cz bump --changelog`
2. Merge the bump PR
3. Release workflow detects the bump commit and creates tag + publishes

**What happens automatically:**
1. Version extracted from `pyproject.toml`, and a check that the
   `portolan-core` version and the `portolan-core==` pin agree with it
2. Git tag created (e.g., `v0.3.0`)
3. Both packages built, then `portolan-core` published to PyPI before
   `portolan-cli`, each with `skip-existing`
4. GitHub Release created with both sets of files

**PyPI trusted publishing.** Both PyPI projects, `portolan-core` and
`portolan-cli`, trust one GitHub publisher:

| Field | Value |
|-------|-------|
| Owner | `portolan-sdi` |
| Repository | `portolan-cli` |
| Workflow file | `release.yml` |
| Environment | none (leave blank) |

The release job has no `environment:` key, so the PyPI publisher must not name
one. If you rename `release.yml` or add an environment, update both PyPI
publishers first, or the upload fails with `invalid-publisher`. The 0.10.0
provenance on PyPI records the same tuple.

The `package` CI job runs `scripts/wheel_smoke.py`, which installs the
`portolan-core` wheel alone and writes a catalog with it. The same job runs
pip-audit and builds both packages.

**Versioning policy:** the project is pre-1.0. `major_version_zero = true` in
`[tool.commitizen]` holds the major number at zero, so a `BREAKING CHANGE:`
commit bumps the minor number.

See `docs/contributing.md` for the full release process.
