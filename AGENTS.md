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
