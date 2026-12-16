# Contributing

## Development

Install the project and its development dependencies:

```shell
uv sync --locked
```

Run formatting and linting before opening a pull request:

```shell
uv run ruff format --check .
uv run ruff check .
```

The unit tests need no database: `uv run pytest -m unit`. The integration and
ecosystem tests fail without endpoint credentials. To run all tests, configure the
MotherDuck endpoint used for disposable test databases:

```shell
export DBT_ENV_SECRET_MOTHERDUCK_TOKEN="<a MotherDuck token>"
export MOTHERDUCK_TEST_RUN_ID="$(whoami)-local-$(date +%s)"
uv run pytest
```

Python models run on MotherDuck Flights, so their tests fail on an account that
does not have Flights. Leave them out with the `flights` marker:

```shell
uv run pytest -m "not flights"
```

## Changelog entries

Pull requests that change adapter source code or package metadata must include a
changelog entry. Install [Changie](https://changie.dev/guide/installation/) and
run:

```shell
changie new
```

Choose the category that best describes the change and write a concise
user-oriented description. Commit the generated YAML file under
`.changes/unreleased`. Preparing a release links each entry to the pull request
that added it.

Do not edit `CHANGELOG.md` or the version in `pyproject.toml` as part of an
ordinary pull request. The production publishing workflow accepts the target
PEP 440 version, updates `pyproject.toml` and `uv.lock`, batches unreleased
entries for that version, and commits the release preparation before building.
TestPyPI publishes the version already present on the selected branch or tag
without changing it.

Maintainers may apply the `skip:changelog-check` label to changes that do not
need release notes, such as documentation-only or CI-only pull requests.

## How to release
- Run the `release-prepare` workflow with the tag to release.
- It will open a new PR that runs CI on the release candidate.
- Merging that PR triggers the release. It will fail if main has advanced.
- If any issues, rerunning `release-prepare` will overwrite the release branch with a new version off main.
