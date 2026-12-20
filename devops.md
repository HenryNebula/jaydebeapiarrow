# DevOps Guide: Release and Pre-Release Workflow

This document outlines the workflow for creating pre-releases (Release Candidates) for User Acceptance Testing (UAT) and final releases using `bump-my-version`.

## Prerequisites

`bump-my-version` is included as a project dependency. Use `uv` to run it:

```bash
uv sync
```

## `[tool.bumpversion]` Configuration

The versioning configuration lives in `pyproject.toml` under `[tool.bumpversion]`. It handles release phases (`dev`, `rc`, `final`).

```toml
[tool.bumpversion]
current_version = "2.1.1"
commit = true
tag = true
parse = "(?P<major>\\d+)\\.(?P<minor>\\d+)\\.(?P<patch>\\d+)(?:(?P<release>[a-zA-Z]+)(?P<build>\\d+))?"
serialize = [
    "{major}.{minor}.{patch}{release}{build}",
    "{major}.{minor}.{patch}",
]

[[tool.bumpversion.files]]
filename = "pyproject.toml"

[tool.bumpversion.parts.release]
optional_value = "final"
values = ["dev", "rc", "final"]
```

Every bump commits and tags automatically (`commit = true`, `tag = true`), so a bump is not complete until the commit and the `v{version}` tag are pushed.

## Publishing Paths (`.github/workflows/publish.yml`)

Pushing a tag never uploads anything by itself. The publish workflow has two
triggers, each with its own destination:

| Trigger | Destination | Version uploaded |
| --- | --- | --- |
| `workflow_dispatch`, run on a `v*` tag | TestPyPI | the tag version plus `.dev<run number>` (e.g. tag `v2.1.2rc1` → `2.1.2rc1.dev48`) |
| GitHub Release published | PyPI (production) | the exact tag version (e.g. `2.1.2`) |

The `.dev<run number>` suffix exists because PyPI indexes never allow
re-uploading the same filename: re-dispatching the same tag produces a fresh,
strictly greater TestPyPI version instead of a collision.

Both paths run the same build first (JAR build, wheel/sdist build, packaged-data
and import verification). The TestPyPI path additionally installs the package
*from TestPyPI* in a clean job and runs the mock-driver tests against it — that
job is the last line of defense before UAT.

## Workflow: From Dev to UAT to Production

Development happens on `dev` (PRs target `dev`, not `master`); final releases
are cut on `master`.

### 1. Creating a Release Candidate (RC) for UAT

When the `dev` branch is ready for User Acceptance Testing, cut a Release
Candidate, push it, and dispatch the publish workflow on the tag:

```bash
# This will update the version (e.g., from 2.1.1 to 2.1.2rc1), commit, and tag v2.1.2rc1.
uv run bump-my-version bump patch --new-version 2.1.2rc1
git push origin dev --tags

# Publish the RC to TestPyPI (the run must be dispatched on the tag ref)
gh workflow run publish.yml --ref v2.1.2rc1
```

**How UAT testers install it** (the `--extra-index-url` is needed because
TestPyPI does not mirror dependencies like `JPype1`/`pyarrow`):

```bash
pip install --pre \
  --index-url https://test.pypi.org/simple/ \
  --extra-index-url https://pypi.org/simple/ \
  JayDeBeApiArrow
```

### 2. Incrementing the RC (Iterating during UAT)

If UAT uncovers bugs, fix them on the `dev` branch (via PRs as usual), then cut
a new RC:

```bash
# This automatically bumps the build number (e.g., 2.1.2rc1 -> 2.1.2rc2), commits, and tags.
uv run bump-my-version bump build
git push origin dev --tags
gh workflow run publish.yml --ref v2.1.2rc2
```

### 3. Making the Final Release

Once UAT is approved and the RC is confirmed stable:

1. Merge the `dev` branch into `master`.
2. Checkout the `master` branch.
3. Run the bump command to drop the `rc` suffix.

```bash
# This transitions the version from 'rc' to 'final' (which is the optional_value and omitted).
# Example: 2.1.2rc2 -> 2.1.2. It will commit and tag automatically.
uv run bump-my-version bump release
git push origin master --tags
```

4. Create a GitHub Release for the tag (e.g. `gh release create v2.1.2`) with
   the release notes. **Publishing the Release is what triggers the production
   upload to PyPI** — there is no other publish step.

After shipping, `master` carries the final version while `dev` still shows the
last `rc` — that is expected; the next cycle's first bump moves `dev` forward.
