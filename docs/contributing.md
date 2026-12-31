# Contributing to portolan-cli

Thank you for your interest in contributing to portolan-cli!

Most of the code here is written by AI agents, so the bar is set by **automation,
not by reviewer attention**: every quality gate is enforced in CI, and a PR is
trustable exactly to the degree it turns those gates green. AI-assisted
contributions are welcome and encouraged — the strict CI is what makes them safe
to merge.

## What a finished PR looks like

Before you ask for review, a PR should clear this bar:

- [ ] **Tests first, and they exercise real behavior.** New/changed product code
      ships with tests written before the implementation (TDD is required, see
      [Testing](#testing)). Prefer a reproducible failing test as the starting
      point.
- [ ] **Integration coverage across boundaries.** If the change spans layers
      (CLI → API → format handlers → backend), there is a test that crosses them,
      not only unit tests.
- [ ] **All CI is green.** Every required check passes — see
      [What CI checks](#what-ci-checks). "Green means green": nothing merges red.
- [ ] **Changed lines are covered.** The `codecov/patch` gate (changed-line
      coverage) is satisfied by the fast test suite.
- [ ] **At least one adversarial review.** A human or agent has actively tried to
      break the change (edge cases, failure modes), not just skimmed it.
- [ ] **Greptile comments addressed.** The automated reviewer's findings are
      resolved or explicitly answered.
- [ ] **Docs and ADRs updated.** User-facing behavior is documented; non-obvious
      decisions are recorded where they apply.

If you run `uv run prek run --all-files` locally and it is green, you have cleared most of
this bar before pushing.

## Development Setup

1. **Clone the repository**
   ```bash
   git clone https://github.com/portolan-sdi/portolan-cli.git
   cd portolan-cli
   ```

2. **Install uv** (if not already installed)
   ```bash
   curl -LsSf https://astral.sh/uv/install.sh | sh
   ```

3. **Install dependencies**
   ```bash
   uv sync --all-extras
   ```

4. **Install the git hooks**. `uv sync` installs prek. This command installs
   the pre-commit, commit-msg, and pre-push hooks.
   ```bash
   uv run prek install
   ```

5. **Verify setup**
   ```bash
   uv run pytest
   uv run portolan --help
   ```

## Making Changes

### Branch Naming

- Feature: `feature/description`
- Bug fix: `fix/description`
- Documentation: `docs/description`
- Refactor: `refactor/description`

### Commit Messages

We use [Conventional Commits](https://www.conventionalcommits.org/) enforced by commitizen:

```
feat(scope): add new feature
fix(scope): fix bug
docs(scope): update documentation
refactor(scope): restructure code
test(scope): add tests
```

Use `uv run cz commit` for interactive commit creation. PRs are **squash-merged**,
so the PR title becomes the commit message — write it in conventional form.

### Pull Request Process

1. Create a branch from `main`
2. Write tests first, then implement (TDD is required — see [Testing](#testing))
3. Run `uv run prek run --all-files` and
   `uv run prek run --all-files --stage pre-push` to check everything locally
4. Push and open a PR — CI runs automatically
5. Fill in the PR template and link related issues

## What CI checks

There is **one rule source**: CI runs the *same* hooks you run locally via
`prek run --all-files` (see `prek.toml`), rather than re-listing each tool with its
own arguments. So a green local `prek` run is a faithful preview of the CI `quality`
job. That single job covers:

- **ruff** — lint + format
- **mypy** — type checking (strict)
- **import-linter** — architecture contracts
- **codespell** — spelling
- **vulture** / **jscpd** — dead code, duplication
- **deptry** — dependency hygiene
- **actionlint** / **zizmor** — GitHub Actions workflow linting + supply-chain audit

Alongside `quality`, CI runs the **test matrix** (Python 3.11 and 3.13 on Linux,
Python 3.13 on Windows), the **docs build**, and one **package** job. The
nightly workflow runs the tests on macOS. The package job runs **pip-audit**
(dependency CVEs, ignores tracked in `.pip-audit-ignores` with expiry dates),
builds both packages, and installs the `portolan-core` wheel alone.

Each pull request also runs the perf gates. **Perf counter gates** run each
scenario in `tests/perf` at two sizes and compare how each work counter grows
with the constants in `tests/perf/expected/`. A change that adds a read, a
write, or a parse per file fails the gate. **CodSpeed** counts the CPU
instructions of the benchmarks in `tests/benchmark` and reports a slower hot
path on the pull request. To profile a scenario, run
`uv run python scripts/profile.py add-many-collections --mode time`.

**Required checks** (enforced by branch-protection rulesets, applied via
`scripts/apply_branch_protection.sh`): `CI Success` (a single job that aggregates
every gate above — so adding a Python/OS never drops a required check),
`codecov/patch`, and `codecov/project`. All checks are strict; none allow failures.

### Heavier gates run nightly, not per-PR

To keep PR feedback fast, the expensive gates run on a schedule and don't block
your PR:

- **Perf scenarios** — runs fixed `add`, re-add, and `check --metadata`
  scenarios at full size. The job fails when wall time doubles or peak RSS
  grows by more than 15% over `.benchmarks/scenarios.json`. A fixed
  calibration workload measures the speed of the runner first. The wall-time
  limit scales by the ratio of the two calibrations.
- **Live-network tests** — hit real third-party services; because those can be
  flaky, this job is **non-blocking** and a failure opens a single self-closing
  tracking issue instead of turning the nightly red.

### Self-healing automation

- **Dependency vulnerabilities** — the security-audit workflow opens/updates/closes
  a single tracking issue automatically as CVEs appear and get resolved.
- **Dependabot auto-merge** — patch/minor dependency bumps are approved and
  auto-merged once the full green check set passes; majors stay for a human.

## Testing

Tests use pytest with markers to categorize test types:

| Marker | Description |
|--------|-------------|
| `@pytest.mark.unit` | Fast, isolated, no I/O (< 100ms each) |
| `@pytest.mark.integration` | Multi-component, may touch filesystem |
| `@pytest.mark.network` | Requires network (mocked locally, real in CI nightly) |
| `@pytest.mark.realdata` | Uses real-world fixtures from `tests/fixtures/realdata/` |
| `@pytest.mark.snapshot` | Compares output against golden files |
| `@pytest.mark.benchmark` | Performance measurement, tracked over time |
| `@pytest.mark.slow` | Takes > 5 seconds |

```bash
# All tests
uv run pytest

# Only unit tests
uv run pytest -m unit

# With coverage report
uv run pytest --cov=portolan_cli --cov=portolan_core --cov-report=html
```

**Test-driven development is required.** Write tests before implementation. Tests must fail before the implementation exists and pass after. This is not optional.

A test that clears the environment uses `cleared_environ` from
`tests/conftest.py`. It keeps the AWS isolation and proxy variables, so the test
cannot read real credentials or reach a remote host.

## Release Process

Releases are **bump-commit-triggered**, not tag-triggered: pushing a `bump:` commit
to `main` drives the release workflow, which creates the tag itself. Version bumps
follow conventional commits:

| Commit type | Version bump |
|-------------|--------------|
| `feat:` | Minor (0.x.0) |
| `fix:` | Patch (0.0.x) |
| `BREAKING CHANGE:` | Minor (0.x.0), see the versioning policy below |
| `docs:`, `refactor:`, `test:`, `chore:` | No release |

To cut a release, open a PR that runs:
```bash
uv run cz bump --changelog
```

When that PR merges, the release workflow finds the `bump:` commit and creates the
git tag. Then it builds both packages. It publishes `portolan-core` to PyPI first,
then `portolan-cli`, which pins `portolan-core` to the same version. Both use
trusted publishing. Last, it creates a GitHub Release with both sets of files.

### Versioning Policy

The project is pre-1.0. Any minor release can break the interface. Pin an exact
version if you need a stable interface.

`major_version_zero = true` in `[tool.commitizen]` holds the major number at
zero. A `BREAKING CHANGE:` commit therefore bumps the minor number. The major
number moves to 1 only when a human decides the interface is stable.

## Code Standards

- All code requires type annotations (`mypy --strict`)
- Use `portolan_cli/output.py` for all user-facing terminal messages
- Use `logging.getLogger(__name__)` for diagnostic messages. The root `-v` flag
  shows them on stderr. See [Diagnose a run](guides/diagnostics.md).
- Wrap each new stage of a command in `portolan_core.trace.span`, and count
  repeated expensive work with `portolan_core.trace.count`. Submit thread pool
  work through `portolan_core.trace.submit`, so the worker keeps the open span
- Record a non-obvious decision next to what it governs. User-facing behavior
  goes in `docs/`. Maintainer rationale goes in the docstring or comment at the
  site that enforces it. An accepted upstream limit goes in its `skipif` or
  `xfail(strict=True)` reason, with the upstream issue URL

## Spec Changes

The Portolan specification lives in the
[portolan-spec](https://github.com/portolan-sdi/portolan-spec) repository, which
is the source of truth. Propose spec changes there.

The CLI consumes the spec through
[rashid](https://github.com/portolan-sdi/rashid), the validator behind
`portolan check`: rashid implements each requirement as a `PTL-*` rule citing
the `PORTO-*` requirement it enforces. A spec change therefore lands in three
steps — the requirement in portolan-spec, the rule in rashid, then whatever
generation change the CLI needs so freshly generated catalogs still pass
`tests/integration/test_generated_catalog_conformance.py`.

## Questions?

- **Bug reports / feature requests:** Open an issue
- **Questions:** Use GitHub Discussions

## Code of Conduct

Be respectful and constructive. Help create a welcoming environment.

## License

By contributing, you agree your contributions will be licensed under Apache 2.0.
