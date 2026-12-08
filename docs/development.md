# Development

For using Mongoeco in an application, start with the
[package quickstart](../README.md#install-and-try-it) or
[pytest guide](pytest.md). The commands below work on a repository checkout.

```bash
git clone https://github.com/menudoproblema/mongoeco.git
cd mongoeco
python -m venv .venv
source .venv/bin/activate
python -m pip install -e ".[dev,wire]"
python -m pytest -q
```

The [testing and compatibility policy](architecture/testing-and-compatibility.md)
owns the required gates, native references and coverage expectations.
New public behavior needs sync/async coverage when both APIs expose it, and
Memory/SQLite coverage where the engine contract is shared. Pin observable
errors and partial effects, including inherited options after facade
reconstruction, rather than testing only internal implementation details.

CI tests the installed wheel. The [release checklist](release-checklist.md)
covers reproducible wheel/sdist builds, typing, compatibility snapshots, clean
installs, the pytest matrix and anonymous consumer evidence. A source-only
pytest run is useful feedback and does not replace those artifact gates.

For a release tag, [GitHub Actions](../.github/workflows/ci.yml) retrieves the
wheel and sdist from a successful push to `main` at the tagged commit. It checks
the versions and SHA-256 hashes before requesting approval from the `pypi`
environment. The optional GitLab job `contract:pypi-release`
probes the published version selected by `MONGOECO_PYPI_CONTRACT_VERSION`,
whose default is 3.3.0. Set that variable to the release you intend to verify
if using this job after publication. [GitLab configuration](../.gitlab-ci.yml)

## Repository size

Keep inputs read by tests in `tests/fixtures/`. Write local reports to the
ignored `.tmp/` directory and upload CI diagnostics as workflow artifacts.
For long-lived release evidence, record the commit, run, environment, outcomes
and artifact hashes in the release note. Use a durable archive for raw evidence
that still needs to be retrieved after CI artifact retention expires.

The GitHub Actions **Repository size** job checks pull requests and pushes to
`main`. It allows up to 1 MiB per new Git blob and 5 MiB total per change,
including blobs introduced in intermediate commits. Exact-path exceptions with
an explicit byte limit can be reviewed in the check script and count toward the total.
The checkout limit for `docs/evidence` is 70 MiB. Run the same check locally on
candidate commits with `python scripts/check_repository_size.py --base origin/main`.

To check direct updates to an existing `main` before Git sends them, install
the project's pre-push hook from the checkout root in a clone using Git's
default hooks directory:

```bash
ln -s "$PWD/scripts/pre-push" "$(git rev-parse --git-path hooks)/pre-push"
```

The hook checks the old SHA advertised by the remote and the proposed SHA,
including when pushing a named commit or several refs. If a pre-push hook
already exists, integrate this check into it and pass it the original stdin.
Local hooks are optional for each clone. For repository-wide enforcement,
protect `main` on GitHub, require pull requests, require the **Repository size**
status check against the up-to-date base, and apply the rule to administrators
without bypasses. This lets the existing PR workflow evaluate each proposed
range before it reaches `main`.

To track history growth, record `size-pack` from `git count-objects -vH` monthly
in a fresh mirror with the same set of references. Review growth beyond 10 MiB
in 30 days.

Storage engine authors can run the independent public conformance CLI:

```bash
python -m mongoeco.conformance package.engine:factory \
  --format json --output conformance.json --require-success
```

See [engine conformance](engine-conformance.md) for profiles and the optional
`engine-testing` extra. See the [benchmark guide](../benchmarks/README.md) for
reproducible performance comparisons; do not infer general performance claims
from a single local run.

Mongoeco 4.x uses Semantic Versioning with documented exceptions for the SPI v1
removal in [4.7](migrating-to-4.7.md) and the legacy CXP removal in
[4.8](cxp-c4-migration.md). The public surface and future removals are tracked
in the [deprecation catalog](deprecations.md).
