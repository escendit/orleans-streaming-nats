# AGENTS.md

Guidance for coding agents (and humans) working in this repository. `CLAUDE.md` is a symlink to this file.

## Project

`Escendit.Orleans.Streaming.Nats`: an Orleans stream provider for NATS JetStream.

| Path | Purpose |
| --- | --- |
| `src/Orleans/Escendit.Orleans.Streaming.Nats` | The library (NuGet package). |
| `tests/Orleans/Escendit.Orleans.Streaming.Nats.Tests` | Unit tests (xUnit v3, Microsoft.Testing.Platform). |
| `tests/Orleans/Escendit.Orleans.Streaming.Nats.IntegrationTests` | Integration tests (xUnit v3, Orleans TestingHost). |

## Commands

Run from the repository root. The SDK is pinned by `global.json` (.NET 10).

```sh
# Restore exactly what the committed lock files say (this is what CI does)
dotnet restore --locked-mode

# Build (warnings are errors)
dotnet build -c Release

# Test (Microsoft.Testing.Platform runner, configured in global.json)
dotnet test

# Pack (only the library is packable)
dotnet pack -c Release -o artifacts
```

The full local gate is:

```sh
dotnet restore --locked-mode && dotnet build -c Release && dotnet test
```

## Build configuration

- `Directory.Build.props`: shared settings for every project: `net10.0`, nullable, implicit usings,
  `TreatWarningsAsErrors`, NuGet audit, lock files, SourceLink, symbol packages, package metadata, and
  versioning. Test projects are detected by the `*Tests` suffix and get xUnit v3 automatically.
- `Directory.Packages.props`: central package management. **Exact versions only** (no floating versions, no ranges).
  - Every `Microsoft.Orleans.*` entry uses `$(OrleansVersion)`.
  - The package `Version` is `$(OrleansVersion)`, or `$(OrleansVersion).$(PackageRevision)` when `PackageRevision` is set.
- `.globalconfig`: analyzer severities. All CA2xxx/CA3xxx/CA5xxx rules are errors, except CA2007
  (`ConfigureAwait`), which is off because provider code runs on the Orleans scheduler.
- `nuget.config`: nuget.org only, with package source mapping.

## Dependencies and lock files

- Add or update a package version **only** in `Directory.Packages.props`. Never put `Version` on a `PackageReference`.
- After changing dependencies, run `dotnet restore` (without `--locked-mode`) and commit the updated
  `packages.lock.json` files. CI restores in locked mode (`CI=true`) and fails on a stale lock file.
- Lock files must not be edited by hand.

## CI

`.github/workflows/ci.yml` runs on pushes to `main`, on pull requests, and on manual dispatch. It has two jobs:

- **Build, test, pack**:
  1. Guard: fails if a `Microsoft.Orleans.*` `PackageVersion` doesn't use `$(OrleansVersion)`, or if a project sets
     `Version`/`VersionOverride` on a `Microsoft.Orleans.*` `PackageReference`.
  2. `dotnet restore --locked-mode`, then build Release.
  3. Unit tests, then integration tests (these use Docker on `ubuntu-latest`).
  4. `dotnet pack`.

  The job uploads xUnit TRX test results (`test-results` artifact) and the packages (`packages` artifact).
- **Secret scan**: runs [Betterleaks](https://github.com/betterleaks/betterleaks) over the full git history with
  `.gitleaks.toml`.

`.github/workflows/codeql.yml` runs CodeQL (C#, manual build) on the same triggers. Results are uploaded to code
scanning, and the job fails if any alert is high or critical (security severity 7.0 or higher).

`.github/workflows/dependency-review.yml` has two jobs:

- **Submit dependency snapshot** (pushes to `main` and pull requests): restores the solution and submits the resolved
  NuGet graph (Component Detection) to the dependency graph. The static graph cannot resolve central package
  management or transitive packages.
- **Review dependencies** (pull requests): fails on any new dependency with a known vulnerability, or on a license
  outside the allow-list: MIT, Apache-2.0, BSD-2-Clause, BSD-3-Clause, ISC.

`.github/workflows/conventional-commits.yml` runs on pull requests (opened, edited, synchronized, reopened) and in
the merge queue. It checks the rules in *Commit messages* with `scripts/check-commit-message.sh --strict`. All three
jobs are required checks on `main`:

- **PR title**: checks the PR title. Editing the title re-runs it.
- **Commit messages**: checks every non-merge commit in the PR (the only job with `pull-requests: read`).
- **Checker tests**: runs `scripts/tests/check-commit-message.test.sh`.

The workflow has no `paths` filter, because a required check that a path filter skips stays pending forever. PRs
opened by `renovate[bot]` are exempt from the 72-character limit only (`RENOVATE_LOGIN` in the workflow).

Workflow rules:

- The workflow has `permissions: contents: read`. Grant more only per job, and only when that job needs it.
- Pin every action to a full commit SHA and put the version in a comment
  (`uses: actions/checkout@<sha> # v7.0.1`). When you update an action, update the SHA and the comment together.
- Pin downloaded tools to a version and a SHA-256 checksum (see the Betterleaks install step).

## Secrets

Betterleaks runs in CI and as a [pre-commit](https://pre-commit.com) hook (`.pre-commit-config.yaml`). Install the hooks
once per clone:

```sh
pre-commit install    # installs the pre-commit (Betterleaks) and commit-msg (Conventional Commits) hooks
```

After that, every commit scans the staged diff and is rejected if it contains a secret, or if its message doesn't
follow *Commit messages*. If you installed the hooks before the commit-msg hook existed, run `pre-commit install`
again. To scan by hand:

```sh
pre-commit run betterleaks                                # staged changes
betterleaks git . --config .gitleaks.toml --redact        # full history, like CI
```

- `.gitleaks.toml` extends the built-in Betterleaks rules. Betterleaks never loads it automatically, so always
  pass `--config .gitleaks.toml`.
- If a finding is a false positive, add a narrow `filter` to `.gitleaks.toml` with a comment explaining why, or put
  `betterleaks:allow` on that line. Never disable a rule wholesale.
- If a real secret is committed, rotate it. Removing it from history is not enough.
- Keep the Betterleaks version in `.pre-commit-config.yaml` (`rev`) the same as in `ci.yml` (`BETTERLEAKS_VERSION`).

## Conventions

- C# files: UTF-8 with BOM, file-scoped namespaces, `using` directives inside the namespace, and the
  Escendit license header:

  ```csharp
  // Licensed to the Escendit GmbH under one or more agreements.
  // The Escendit GmbH licenses this file to you under the Apache License 2.0.
  ```

- Public APIs require XML documentation (StyleCop and .NET analyzers run as part of the build).
- Do not suppress analyzer findings to make the build pass; fix the code. If a suppression really is
  justified, keep it local (`#pragma` or `[SuppressMessage]` with a `Justification`).
- Do not use `ConfigureAwait(false)` in code that runs inside Orleans (grains, stream adapters and receivers).

## Git & PR workflow

### Commit messages

Every PR title and every non-merge commit in a PR follows
[Conventional Commits 1.0.0](https://www.conventionalcommits.org/en/v1.0.0/). CI enforces this (see *Enforcement*
below).

```text
<type>(<scope>)!: <summary>
```

- `<type>` is one of the types below. `(<scope>)` is optional. `!` marks a breaking change.
- One space after the colon. The summary is in the imperative mood ("add", not "added" or "adds"), starts with a
  lower-case letter or a digit, and has no trailing period.
- The whole header is 72 characters or fewer, with no trailing whitespace.
- The body and footers are free-form. Reference the issue there (`Closes #37`, `Refs #36`).

| Type | Use for |
| --- | --- |
| `feat` | A new feature or public API |
| `fix` | A bug fix, including bugs a review finds |
| `refactor` | A code change with no behaviour change, including review clean-ups |
| `perf` | A performance improvement |
| `style` | Formatting only |
| `test` | Adding or changing tests only |
| `docs` | Documentation only |
| `build` | Build configuration, packaging, and dependencies (`Directory.*.props`, lock files) |
| `ci` | CI workflows and the scripts they run |
| `chore` | Anything else that doesn't change the library or its tests |
| `revert` | Reverting an earlier commit |

- **Scopes are free-form**: one lower-case scope made of ASCII letters, digits and single hyphens, starting with a
  letter, e.g. `feat(streaming): …`, `fix(subject-builder): …`. No empty `()`, and no lists such as `(a,b)`.
- Revert with `revert: <original summary>`, not git's default `Revert "…"`.
- The old `review:` and `qa:` prefixes are not types. Use `test:` for test-only changes, `refactor:` for review
  clean-ups with no behaviour change, and `fix:` when a review finds a bug.
- PRs are merged with merge commits. The checker skips merge commits, so every other commit in the PR must pass.
  Squash `fixup!`, `squash!` and `amend!` commits (`git rebase -i --autosquash`) before merging; CI rejects them.

**Enforcement.** `.github/workflows/conventional-commits.yml` runs `scripts/check-commit-message.sh` on every pull
request. `PR title`, `Commit messages` and `Checker tests` are required checks on `main`. To check by hand:

```sh
scripts/check-commit-message.sh --title "feat(streaming): add queue adapter"   # a PR title
scripts/check-commit-message.sh .git/COMMIT_EDITMSG                           # a message file
scripts/tests/check-commit-message.test.sh                                    # the checker's tests
```

`pre-commit install` also installs a `commit-msg` hook that runs the checker on every commit (without `--strict`, so
`fixup!` commits are allowed locally).

**Renovate.** Renovate runs on every Escendit repository through the organization preset, with semantic commits
enabled (`chore(deps): …`, `fix(deps): …`). Its titles can be longer than 72 characters, so a PR opened by
`renovate[bot]` is exempt from the length limit, for its title and all of its commits, and only from that. The
exemption depends on the PR author, which GitHub sets; never on the message text or the commit author.

Keep the type table in sync with `TYPES` in `scripts/check-commit-message.sh`; the checker's tests fail if they drift.
