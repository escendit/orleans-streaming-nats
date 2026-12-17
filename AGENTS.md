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

Workflow rules:

- The workflow has `permissions: contents: read`. Grant more only per job, and only when that job needs it.
- Pin every action to a full commit SHA and put the version in a comment
  (`uses: actions/checkout@<sha> # v7.0.1`). When you update an action, update the SHA and the comment together.
- Pin downloaded tools to a version and a SHA-256 checksum (see the Betterleaks install step).

## Secrets

Betterleaks runs in CI and as a [pre-commit](https://pre-commit.com) hook (`.pre-commit-config.yaml`). Install the hook
once per clone:

```sh
pre-commit install
```

After that, every commit scans the staged diff and is rejected if it contains a secret. To scan by hand:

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
