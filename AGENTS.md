# AGENTS.md

Guidance for coding agents (Claude Code, Codex, Copilot, Cursor, …) and humans working in this repository.
`CLAUDE.md` is a symlink to this file, so keep all agent guidance here and don't replace the symlink with a regular
file.

The working principles, test-first workflow, Git & PR workflow, security rules, and agent routing are adapted from
`escendit/platform` `AGENTS.md` @ `85096da`. When you sync with it again, compare against that commit, and update the
reference here.

## Project

`Escendit.Orleans.Streaming.Nats`: an Orleans stream provider for NATS JetStream. Apache 2.0 (see `LICENSE`); new
source files and dependencies must be compatible with it.

| Path | Purpose |
| --- | --- |
| `src/Orleans/Escendit.Orleans.Streaming.Nats` | The library (NuGet package). |
| `tests/Orleans/Escendit.Orleans.Streaming.Nats.Tests` | Unit tests (xUnit v3, Microsoft.Testing.Platform). |
| `tests/Orleans/Escendit.Orleans.Streaming.Nats.IntegrationTests` | Integration tests (xUnit v3, Orleans TestingHost). |
| `asyncapi/` | The AsyncAPI 3 document of the wire contract: subjects, headers, and partitioning (see [CI](#ci)). |
| `.agents/` | Vendored agent skills, agents, and plugins, and our overlays (see [Vendored agent skills](#vendored-agent-skills)). |
| `.claude/agents/` | Claude Code subagents: hand-written ones, and copies generated from vendored plugins. |

## Working principles

1. **Understand before changing.** Read the relevant code, its tests, and the issue before you edit. A nested
   `AGENTS.md` in a subdirectory overrides this one for files under it.
2. **Keep changes small and focused.** One logical change per commit or PR. Don't reformat or refactor unrelated code.
3. **Match existing conventions:** naming, file layout, formatting, and patterns already used in the surrounding code
   (see [Conventions](#conventions)).
4. **Work test-first and verify your work.** Follow the [test-first workflow](#test-first-workflow), and build and
   run the relevant tests before you call a task done. If you can't run them, say so explicitly.
5. **Don't guess.** If a requirement is ambiguous, ask instead of inventing behaviour.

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

Test commands use native Microsoft.Testing.Platform (MTP) mode, so there's no positional project path and no `--`:

```sh
dotnet test --project tests/Orleans/Escendit.Orleans.Streaming.Nats.Tests              # unit tests only
dotnet test --project tests/Orleans/Escendit.Orleans.Streaming.Nats.IntegrationTests   # integration tests (Docker)
dotnet test --solution Solution.slnx -c Release --list-tests --no-build               # discovery check
```

The discovery check doesn't build, so run it after `dotnet build -c Release`. On a tree that isn't built, it reports
"No test projects were found." and exits with 1.

The integration tests start a NATS server with Testcontainers, in an assembly fixture (`NatsContainerFixture`) that
every test of the project uses. So every integration test needs a container runtime, even one that never connects to
NATS. Without one, they all fail with `DockerUnavailableException`. That's expected, and reported as **blocked** (see
[Writing and fixing tests with agents](#writing-and-fixing-tests-with-agents)).

Testcontainers finds Docker by itself. With rootless Podman, point it at the Podman socket and turn Ryuk off:

```sh
systemctl --user enable --now podman.socket   # once, if the socket isn't running yet
DOCKER_HOST=unix://$XDG_RUNTIME_DIR/podman/podman.sock TESTCONTAINERS_RYUK_DISABLED=true \
  dotnet test --project tests/Orleans/Escendit.Orleans.Streaming.Nats.IntegrationTests
```

- `DOCKER_HOST` tells Testcontainers where the Podman API socket is.
- `TESTCONTAINERS_RYUK_DISABLED=true` turns off Ryuk, the container that cleans up after a test run. Ryuk needs a
  privileged socket that rootless Podman doesn't provide. Without Ryuk, a crashed or killed test run can leave the
  NATS container running: find it with `podman ps -a` and remove it with `podman rm -f <id>`.

Code coverage uses `coverlet.MTP`, which `Directory.Build.props` adds to every test project. To collect it locally the
way CI does, with the reports written outside the repository:

```sh
dotnet test --project tests/Orleans/Escendit.Orleans.Streaming.Nats.Tests -c Release \
  --results-directory "$(mktemp -d)" --coverlet --coverlet-output-format opencover \
  --coverlet-include '[Escendit.Orleans.Streaming.Nats]*' --coverlet-exclude-by-attribute GeneratedCodeAttribute
```

Coverage covers the library only: `--coverlet-include` drops the test and third-party assemblies, and
`--coverlet-exclude-by-attribute` drops generated code (Orleans code generation marks its output with
`GeneratedCodeAttribute`). Use the same options for the integration tests.

An agent's scoped run in a fix cycle narrows the scope with an xUnit v3 filter and sets the expected test count (see
[Writing and fixing tests with agents](#writing-and-fixing-tests-with-agents)):

```sh
dotnet test --project tests/Orleans/<Project>.Tests --no-restore \
  --filter-class <Namespace>.<TypeUnderTest>Tests \
  --minimum-expected-tests <n> --results-directory <TESTAGENT_DIR>/results
```

The commit message checker (see [Commit messages](#commit-messages)) needs only `bash`; its commands are listed there.

The package version tests (see [Build configuration](#build-configuration)) need `bash` and the SDK pinned in
`global.json`. They evaluate the library project with MSBuild and don't restore or build:

```sh
scripts/tests/package-version.test.sh
```

The release checks (see [Releasing](#releasing)) need `bash`, `git`, and `jq`, and no network:

```sh
scripts/tests/release-check.test.sh
```

The release SBOM is generated with the CycloneDX tool pinned in `.config/dotnet-tools.json`, after a restore. To
generate it locally, write it outside the repository:

```sh
dotnet tool restore
dotnet tool run dotnet-CycloneDX -- src/Orleans/Escendit.Orleans.Streaming.Nats/Escendit.Orleans.Streaming.Nats.csproj \
  --output "$(mktemp -d)" --output-format Json --disable-package-restore
```

The AsyncAPI document is validated with the pinned `asyncapi/cli` image, the same way as in CI (Docker or Podman, no
network; the image is the `ASYNCAPI_CLI_IMAGE` in `.github/workflows/asyncapi.yml`):

```sh
docker run --rm --network none --env CI=true --volume "$PWD/asyncapi:/spec:ro" \
  docker.io/asyncapi/cli:6.3.0@sha256:c77f5fa85318eca31f6a51eba3aea62bb67aa59d671bb8ad64497844ab86a7dd \
  validate /spec/asyncapi.yaml --fail-severity=warn
```

With Podman on SELinux, mount the volume with `:ro,Z`.

Vendored agent skills (see [Vendored agent skills](#vendored-agent-skills)). These need `bash`, `curl`, `tar`, `jq`,
and `git`, plus network access to GitHub:

```sh
scripts/sync-agent-skills.sh                 # re-vendor every skill, agent, and plugin in .agents/vendor.lock.json
scripts/sync-agent-skills.sh --check         # CI gate: fail if vendored files or generated copies drifted
scripts/tests/sync-agent-skills.test.sh      # tests for the sync script
scripts/check-skill-overlays.sh              # CI gate: fail if an overlay no longer binds its skill
scripts/tests/check-skill-overlays.test.sh   # tests for the overlay checker (no network)
```

The `find-untested-sources` Roslyn engine is a vendored file-based app. Its test needs the SDK pinned in
`global.json`, `jq`, `git`, and network access to nuget.org:

```sh
scripts/tests/find-untested-sources.test.sh   # the engine restores, runs, and pairs a fixture
dotnet restore .agents/skills/find-untested-sources/scripts/Find-UntestedSources.cs \
  --force-evaluate                            # regenerate its lock file in .agents/locks/
dotnet run --no-cache .agents/skills/find-untested-sources/scripts/Find-UntestedSources.cs -- .   # pair sources and tests
```

## Build configuration

- `Directory.Build.props`: shared settings for every project: `net10.0`, nullable, implicit usings,
  `TreatWarningsAsErrors`, NuGet audit, lock files, SourceLink, symbol packages, package metadata, and
  versioning. Test projects are detected by the `*Tests` suffix and get xUnit v3 automatically.
- `Directory.Packages.props`: central package management. **Exact versions only** (no floating versions, no ranges).
  - Every `Microsoft.Orleans.*` entry uses `$(OrleansVersion)`.
  - `OrleansVersion` stays in the **first** `PropertyGroup`. Renovate's nuget manager reads properties only from
    there, and that's how it bumps `OrleansVersion` (see `renovate.json`).
  - Don't repeat the Orleans version anywhere else in this file. Renovate bumps `OrleansVersion` by replacing the old
    version string, and can rewrite another occurrence along with it.
- Package version (`Directory.Build.props`): `$(OrleansVersion)`, or `$(OrleansVersion).$(PackageRevision)` for a
  re-release of our own fixes against the same Orleans version.
  - To re-release, set `PackageRevision` and set `PackageRevisionOrleansVersion` to the current `OrleansVersion`.
    The build fails when a revision has no `PackageRevisionOrleansVersion`.
  - The revision applies only while `OrleansVersion` equals `PackageRevisionOrleansVersion`. So the next Orleans bump
    resets the package version to the Orleans version, and nobody has to clear the revision.
  - Both properties stay in `Directory.Build.props`, never in `Directory.Packages.props` (see above).
  - A prerelease appends `-$(VersionSuffix)`: `10.4.2-rc.1`, or `10.4.2.1-rc.1` for a revision. `VersionSuffix` is
    never committed, so `main` always builds a stable version: the release workflow takes it from the release tag
    (see [Releasing](#releasing)). Only `rc.N` is released.
  - `scripts/tests/package-version.test.sh` checks all of this.
- `renovate.json`: per-repository override of the organization Renovate preset, which it extends. Every
  `Microsoft.Orleans.*` package and `OrleansVersion` move in one `orleans` PR. Orleans majors and prereleases are
  never auto-merged.
- `.globalconfig`: analyzer severities. All CA2xxx/CA3xxx/CA5xxx rules are errors, except CA2007
  (`ConfigureAwait`), which is off because provider code runs on the Orleans scheduler.
- `nuget.config`: nuget.org only, with package source mapping.

## Dependencies and lock files

- Add or update a package version **only** in `Directory.Packages.props`. Never put `Version` on a `PackageReference`.
- After changing dependencies, run `dotnet restore` (without `--locked-mode`) and commit the updated
  `packages.lock.json` files. CI restores in locked mode (`CI=true`) and fails on a stale lock file.
- Lock files must not be edited by hand.
- Don't add a dependency without a reason in the PR. Prefer well-maintained packages with a licence on the
  dependency review allow-list (see [CI](#ci)). The allow-list is for code; unaltered CI and build tools follow the
  tool exemption there.

## Test-first workflow

Every change that adds or changes behaviour starts with a test.

### Red → Green → Refactor

1. **Red:** write a failing test that captures the requirement or reproduces the bug.
2. Run it and confirm it fails *for the expected reason*, not because of a compile error or a broken setup.
3. **Green:** write the minimal implementation that makes the test pass.
4. **Refactor:** clean up the code and tests while all tests stay green.

**Bug fixes** always start with a regression test that reproduces the bug. Keep that test after the fix.

### Definition of done

- New or changed behaviour is covered by tests.
- The full local gate (see [Commands](#commands)) passes before a PR is opened. If the integration tests can't run
  (no Docker), say so in the PR.

### Test conventions (.NET)

- **Framework:** [xUnit v3](https://xunit.net/) (`xunit.v3.mtp-v2`) on Microsoft.Testing.Platform, added to every
  `*Tests` project by `Directory.Build.props`, together with the xUnit analyzers. `dotnet test` runs in native MTP
  mode (`"test": { "runner": "Microsoft.Testing.Platform" }` in `global.json`).
  - Don't add VSTest-only packages or switches: `Microsoft.NET.Test.Sdk`, `xunit.runner.visualstudio`, xUnit v2
    (`xunit`), `--collect`, `coverlet.collector`, or `coverlet.msbuild`.
  - Don't add `Microsoft.Testing.Extensions.CodeCoverage` or use `--coverage`: its licence isn't on the allow-list.
- **Coverage:** `coverlet.MTP` (MIT), the Coverlet extension for Microsoft.Testing.Platform, is added to every
  `*Tests` project by `Directory.Build.props`. Collect coverage with `--coverlet` (see [Commands](#commands)).
  SonarQube Cloud reports it and applies the coverage conditions of its quality gate (see [CI](#ci)); there's no local
  minimum.
- **Assertions:** xUnit's built-in `Assert`. Don't add an assertion library (FluentAssertions, Shouldly,
  AwesomeAssertions) without agreeing on it in an issue first.
- **Layout:** test projects live under `tests/`, grouped by namespace, and mirror the project under test:
  `tests/Orleans/<Project>.Tests` for unit tests and `tests/Orleans/<Project>.IntegrationTests` for integration tests.
  Inside a project, folders mirror the source folders (`Conventions/` ↔ `Conventions/`).
- **Test namespaces** match the project under test with a `.Tests` suffix, plus the folder
  (`Escendit.Orleans.Streaming.Nats.Tests.Conventions`).
- **Test classes** are named `<TypeUnderTest>Tests`, and have an XML `<summary>` like the rest of the code.
- **Test methods** are named as a sentence that states the behaviour, in PascalCase, matching the existing tests:
  `PartitionIsHashModuloCount`, `HashOfEmptyInputIsOffsetBasis`. Each has an XML `<summary>`. Shell test
  functions use snake case instead (see [Shell scripts](#shell-scripts)).
- Structure each test body as Arrange / Act / Assert, and test one behaviour per test.
- Use `[Theory]` with `[InlineData]`, `[MemberData]`, or `TheoryData<…>` for input variations instead of copying
  tests.
- Pass `TestContext.Current.CancellationToken` to async APIs under test.

### Kinds of tests

- **Unit tests** are the default. They are fast and isolated, with no I/O, network, clock, or shared state. Replace
  those dependencies with fakes. They go in `<Project>.Tests`.
- **Integration tests** cover behaviour across the NATS and Orleans boundaries: publishing to and consuming from
  JetStream, the queue adapter and receivers, and stream subscription. They go in `<Project>.IntegrationTests`, so the
  unit tests can run on their own.
  - They run a silo with **`Microsoft.Orleans.TestingHost`**, and a real NATS server in Docker (available on
    `ubuntu-latest` in CI).
  - Cover activation, deactivation, and reactivation of the grains and stream consumers that use the provider, not
    only the happy path.
  - Give each test its own stream namespace or subject, so tests can run in parallel.

### Test doubles

- **Fakes first.** Use hand-written in-memory fakes for infrastructure and anything with behaviour or state: NATS,
  Orleans storage, clocks, and ID generators.
- If a mock really is the better tool (to verify an interaction, or to stub a narrow interface for one test), propose
  **NSubstitute** together with `NSubstitute.Analyzers.CSharp` in the PR, pinned in `Directory.Packages.props`, and
  only in test projects.
- Don't use Moq or FakeItEasy.

### Writing and fixing tests with agents

These rules apply to every agent that writes, repairs, or audits tests, including the vendored `dotnet-test` agents
(see [Testing with agents](#testing-with-agents)). Where a vendored agent or skill says otherwise, these rules win.

- **Test-first still applies.** New behaviour and bug fixes start with a failing test, written *before* the code.
  Generating tests for existing code is only for backfilling untested code, characterization tests before a refactor,
  or deepening weak tests.
- **Don't encode bugs.** Update an assertion to match the actual behaviour only when the *test* is wrong. If the
  behaviour contradicts the issue, the docs, or the NATS or Orleans contract, keep the test red and report a
  suspected bug. For a suspected security bug, follow [`SECURITY.md`](SECURITY.md) instead.
- **Deterministic.** No `Thread.Sleep`, no `Task.Delay` to wait, and no wall clock. Use an injected fake
  `TimeProvider`, completion signals, or a TestingHost integration test.
- **Test doubles** follow [Test doubles](#test-doubles), not "mock all external dependencies".
- **Conventions** follow [Test conventions](#test-conventions-net).
- **Commands** come from [Commands](#commands), and are never inferred from READMEs, project files, or scripts. If a
  command you need isn't listed there, report it as a blocker instead of guessing.
- **Research** is read-only and writes only to `<TESTAGENT_DIR>`. Pair sources and tests with the
  `find-untested-sources` Roslyn engine only (see [Commands](#commands)), and don't install its tree-sitter engine.
  Use its suggested test path only when it matches `tests/<Namespace>/<Project>.Tests/`. If the engine can't restore
  or run, report it and pair by hand within the scope. Search the targets for `Guid.NewGuid`, `System.Random`,
  `Task.Delay`, `Thread.Sleep`, and `DateTime`/`DateTimeOffset` `.Now`/`.UtcNow`, and list every hit as a
  `testability-migration` follow-up instead of fixing it.
- **Plans:** every planned test names its project, its kind (unit or integration), its class, and its method name.
  If a plan has more than one phase or creates a new test project, show the summary and wait for approval before
  implementing. Each phase is one `test(<scope>): …` commit.
- **Running tests:** restore once with `dotnet restore --locked-mode`, then use the scoped run from
  [Commands](#commands). Report one outcome for the run and for each failing test:
  - **passed:** every test ran and passed, and at least `<n>` tests ran. Zero tests, or fewer than `<n>`, is never a
    pass;
  - **expected red:** a test written before its code fails. That's the red step;
  - **unexpected failure:** a new test fails that was expected to pass;
  - **regression:** an existing test fails;
  - **flaky:** the same test passes and fails without a code change. Report both outputs;
  - **blocked:** the toolchain or infrastructure (the pinned SDK, Docker, NATS) isn't available. Blocked is not
    failed;
  - **build failure:** including analyzer warnings treated as errors, with the diagnostic ID and file:line.
- **Baseline:** a failure counts as pre-existing only if it also fails in the latest green CI run on `main`.
- **Auditing tests:** on top of generic quality findings, report as false confidence (P0 or P1): wall-clock time,
  `Guid.NewGuid`, `System.Random`, `Task.Delay`, or `Thread.Sleep` in tests or the code they cover; infrastructure
  replaced with a mock instead of a fake; provider behaviour tested without TestingHost, or without a deactivation
  case; skipped tests. Report as dependency findings (P1) any package banned in
  [Test conventions](#test-conventions-net) or [Test doubles](#test-doubles). Audits change no files; the report goes
  in chat or a PR comment.
- **Never** skip, delete, or weaken a test, and never retry a failing test until it passes. No `Skip`, `[Trait]`
  exclusions, or `--filter-not-*` options to get a green run.
- **Edit boundaries:** existing test files are append-only during test generation, test generation doesn't touch
  production code, and never run `git reset`, `git restore`, `git clean`, or `git stash`.
- **Pipeline state** (`<TESTAGENT_DIR>`: `research.md`, `plan.md`, `status.md`, results) lives in a temporary
  directory outside the repository (`mktemp -d`), never inside it, not even under `.git/`. Delete it after the run.

### Rules for agents

- Don't delete, skip (`Skip = ...`), or weaken existing tests to make a change pass.
- Don't change test expectations without explaining why in the PR description.
- Report the test commands you ran and their results in the PR description.

## General C# development

Use this section for C# work that no specialist section below owns: options and their validation, silo and client
builder extensions, dependency injection, NATS client wiring, subject and partitioning helpers, and public API shape.

- **Claude Code:** delegate to the `csharp-developer` subagent (`.claude/agents/csharp-developer.md`).
- **Other agents (Codex, Copilot, Cursor, …):** follow [Conventions](#conventions) and the
  [Test-first workflow](#test-first-workflow), and switch to the specialist section as soon as a change enters its
  area.
- **Split by concern, not by file.** `csharp-developer` may implement provider code inside an existing design, and
  applies the [Orleans development](#orleans-development) rules and the overrides in
  `.claude/agents/orleans-specialist.md` when it does. Orleans design goes to `orleans-specialist`: the adapter,
  receiver, and cache shape, queue mapping and partitioning, delivery semantics, the subject layout, and
  serialization versioning.
- **Hand-offs:** slow builds go to `build-perf`, slow code to `dotnet-performance`, test work at scale to
  `test-engineer`, and review to `dotnet-reviewer`. Claude Code subagents can't call each other, so a hand-off means:
  stop, and say which agent continues and why.
- **Precedence:** when guidance conflicts, the first source in this list wins:
  1. this file (a nested `AGENTS.md` overrides it for files under its directory);
  2. for Orleans code, the repository overrides in `.claude/agents/orleans-specialist.md`;
  3. the repository overrides in `.claude/agents/csharp-developer.md`;
  4. the vendored `orleans` skill and its references.

## Orleans development

Use this section when a change touches Orleans: the stream provider, queue adapters and receivers, grain interfaces,
`[GenerateSerializer]` types, `Microsoft.Orleans.*` packages, or tests that use `Microsoft.Orleans.TestingHost`.

- **Claude Code:** delegate to the `orleans-specialist` subagent (`.claude/agents/orleans-specialist.md`), or use the
  `orleans` skill.
- **Other agents (Codex, Copilot, Cursor, …):** read `.agents/skills/orleans/SKILL.md`, then only the reference file
  under `.agents/skills/orleans/references/` that you need. Apply the overrides in
  `.claude/agents/orleans-specialist.md` as well.
- **Provider code is C#.** `csharp-developer` may implement it inside an existing design under these rules, and
  hands Orleans design to `orleans-specialist` (see [General C# development](#general-c-development)).
- **Precedence:** when guidance conflicts, the first source in this list wins:
  1. this file (a nested `AGENTS.md` overrides it for files under its directory);
  2. the repository overrides in `.claude/agents/orleans-specialist.md`;
  3. the vendored `orleans` skill and its references.

Rules for this provider:

- Inject `TimeProvider` and ID generators. Don't call `DateTime.UtcNow`, `DateTimeOffset.UtcNow`, or `Guid.NewGuid`
  directly in provider code.
- Cover activation, deactivation, and reactivation of the components that use the provider with
  `Microsoft.Orleans.TestingHost` in integration tests.
- Don't use `ConfigureAwait(false)`, `Task.Run`, `Task.Factory.StartNew`, `Parallel.*`, or blocking calls (`.Result`,
  `.Wait()`, `GetAwaiter().GetResult()`) in code that runs on the Orleans scheduler.
- Don't use alpha or preview Orleans packages. Every `Microsoft.Orleans.*` package uses `$(OrleansVersion)` (see
  [Build configuration](#build-configuration)).
- Never change the wire format by accident: `[GenerateSerializer]` types keep their `[Id]` and `[Alias]` attributes,
  and NATS subjects keep their layout (see `NatsSubjectBuilder` and `Fnv1a32`). A deliberate change is a breaking
  change (`!`) with tests on both sides.

## Testing with agents

Use this section when you're asked to write, generate, repair, run, or audit tests, to backfill coverage, or to make
code testable. The work runs on the vendored first-party
[`dotnet-test`](https://github.com/dotnet/skills/tree/main/plugins/dotnet-test) plugin in `.agents/plugins/dotnet-test/`.
Its entry point is `test-engineer`, which hands broad work to its `code-testing-*` workers, `test-quality-auditor`,
and `testability-migration`.

- **Claude Code:** delegate to the `test-engineer` subagent (`.claude/agents/test-engineer.md`).
  - A subagent can't start further subagents, so as a subagent `test-engineer` runs its workers' steps inline. That's
    upstream's documented fallback.
  - For the full delegated pipeline on a large task, start a session with `claude --agent test-engineer`.
- **Other agents:** read `.agents/plugins/dotnet-test/agents/test-engineer.agent.md`, and load the skills it names
  from `.agents/skills/<skill>/SKILL.md`.
- **Repository overlays:** the `run-tests` and `scaffold-dotnet-test-project` skills read
  `.agents/skill-overlays/dotnet-test/<skill>.md`. These files are ours. They bind the skills to the commands and
  layout in this file, so change a rule here first and then update the overlay.
- **Rules:** [Writing and fixing tests with agents](#writing-and-fixing-tests-with-agents) applies to every run.
- **Out of scope:** framework migrations (upstream's separate `test-migration` plugin isn't vendored), and MSTest.
  `writing-mstest-tests` comes with the plugin but doesn't apply, because this repository uses xUnit v3.
- **Routing:** tests on `Microsoft.Orleans.TestingHost` go to `orleans-specialist`, review-only requests go to
  `dotnet-reviewer`, and an in-depth test-quality audit goes to `test-quality-auditor`.
- **Precedence:** when guidance conflicts, the first source in this list wins:
  1. this file;
  2. the repository overlays in `.agents/skill-overlays/dotnet-test/`;
  3. the vendored `dotnet-test` agents and skills.

## Reviewing changes

Use this section when you're asked to review a PR, diff, or patch, to say what's risky in a change, or to find
missing tests.

- **Claude Code:** delegate to the `dotnet-reviewer` subagent (`.claude/agents/dotnet-reviewer.md`). It's read-only,
  and it works alongside the built-in `/code-review` and `/security-review` commands.
- **Other agents:** read `.agents/skills/code-review/SKILL.md`, then apply the checklist and the overrides in
  `.claude/agents/dotnet-reviewer.md`.
- **Domain review:** Orleans changes go to `orleans-specialist` (see [Orleans development](#orleans-development)).
- **Performance claims:** a `perf(<scope>)` PR needs measured before and after numbers (see
  [Performance work](#performance-work)). Measurements go to `dotnet-performance`, and build-time claims to
  `build-perf`.
- **Precedence:** when guidance conflicts, the first source in this list wins:
  1. this file;
  2. the repository overrides in `.claude/agents/orleans-specialist.md`;
  3. the review checklist and the overrides in `.claude/agents/dotnet-reviewer.md`;
  4. the vendored `code-review`, `code-analysis`, `analyzer-config`, `quality-ci`, `coverlet`, `reportgenerator`,
     and `grade-tests` skills and their references.
- **Single source of truth:** the rules stay in this file. The review checklist summarises them and links here, so
  change a rule here first and then update the checklist.

## Performance work

Use this section when there's a measured or reported slowdown, a hot path named in a PR or issue (such as `Fnv1a32`
partitioning or `NatsSubjectBuilder`), or an explicit request to benchmark or trace. Not as a routine scan on every PR.

The work runs on the `analyzing-dotnet-performance` and `microbenchmarking` skills and the
`optimizing-dotnet-performance` agent, vendored from Microsoft's
[`dotnet-diag`](https://github.com/dotnet/skills/tree/main/plugins/dotnet-diag) plugin.

- **Claude Code:** delegate to the `dotnet-performance` subagent (`.claude/agents/dotnet-performance.md`). It's
  adapted from the upstream agent and adds the repository overrides.
- **Other agents (Codex, Copilot, Cursor, …):** read
  `.agents/agents/optimizing-dotnet-performance/optimizing-dotnet-performance.agent.md`, load the skills it names
  from `.agents/skills/<skill>/SKILL.md` (`dotnet-trace-collect` and `dump-collect` aren't vendored, so treat them
  as unavailable), and apply the overrides in `.claude/agents/dotnet-performance.md` and the rules below.
- **Routing:** adapter, receiver, cache, and queue-mapping design goes to `orleans-specialist`, and slow builds go to
  `build-perf` (see [Slow builds](#slow-builds)).
- **Precedence:** when guidance conflicts, the first source in this list wins:
  1. this file;
  2. the repository overrides in `.claude/agents/dotnet-performance.md`;
  3. the vendored `optimizing-dotnet-performance` agent and the two skills and their references.

Rules for performance changes:

- **Measure, don't estimate.** A `perf(<scope>)` change needs measured before and after numbers, from BenchmarkDotNet
  or a trace, in the PR description. Both sides are measured the same way, and the setup (runtime, job, hardware) is
  stated. No numbers, no merge.
- **Behaviour doesn't change.** Existing tests stay green. If the changed path has no test, add one first. Benchmarks
  don't replace tests.
- **Contracts:** never change the wire format for speed (see [Orleans development](#orleans-development)). The
  partition a key maps to is part of the contract.
- **Time:** product code takes time from the injected `TimeProvider`. `Stopwatch` is only for benchmarks.
- **Pinning:** BenchmarkDotNet goes through `Directory.Packages.props` with an exact version. Diagnostic tools get an
  exact version in a local tool manifest. Never download and run unpinned binaries or scripts.
- **Artifacts:** benchmark results, traces, and dumps go to a scratch directory outside the repository, are never
  committed, and are deleted after the analysis.
- **Benchmark projects** live in `benchmarks/Orleans/<Project>.Benchmarks`, not under `tests/`, and aren't test
  projects (no `Tests` suffix). CI builds them but never runs them.
- **Read-only by default:** the agent edits code only after the user confirms the change.

### Slow builds

Use this section when a restore or build works but is slow: a slow clean build, an incremental build that rebuilds
when nothing changed, a CI job whose build step got slower, or an explicit request to profile the build. A build that
fails isn't a performance problem; fix it directly. The work runs on the `build-perf` agent and nine skills vendored
from Microsoft's [`dotnet-msbuild`](https://github.com/dotnet/skills/tree/main/plugins/dotnet-msbuild) plugin:
`build-perf-baseline`, `build-perf-diagnostics`, `incremental-build`, `build-parallelism`, `eval-performance`,
`check-bin-obj-clash`, `copy-to-output-directory`, `eliminate-redundant-restores`, and `resolve-project-references`.

- **Claude Code:** delegate to the `build-perf` subagent (`.claude/agents/build-perf.md`). It's adapted from the
  upstream agent and adds the repository overrides.
- **Other agents (Codex, Copilot, Cursor, …):** read `.agents/agents/build-perf/build-perf.agent.md`, load the skills
  it names from `.agents/skills/<skill>/SKILL.md`, and apply the overrides in `.claude/agents/build-perf.md` and the
  rules below.
- **Precedence:** when guidance conflicts, the first source in this list wins:
  1. this file;
  2. the repository overrides in `.claude/agents/build-perf.md`;
  3. the vendored `build-perf` agent and the nine skills and their references.
- **Not vendored:** `binlog-generation`, `troubleshoot-binlog-mcp`, and `find-repeated-work-within-one-build`. The
  vendored skills mention them. Treat them as unavailable.
- **No binlog MCP server.** The upstream plugin starts `Microsoft.AITools.BinlogMcp` without a version, with
  `--prerelease`. Analysis replays the binlog to a text log instead.
- **Binlogs** record environment variables and every property value, so they can contain secrets. So can the text
  logs replayed from them. Write them only to a scratch directory outside the repository (`mktemp -d`), never commit,
  upload, or attach them, and delete them after the analysis. `*.binlog` is in `.gitignore`.
- **Never trade a guarantee for speed:** no `RunAnalyzers=false` (except as a one-off comparison sample on the
  command line), no lower `TreatWarningsAsErrors` or analyzer severity, no `NoWarn`, no weaker `NuGetAudit`, no
  `GenerateDocumentationFile=false`, no dropped `--locked-mode` or lock files, no `Deterministic` or
  `ContinuousIntegrationBuild` turned off in CI, no skipped tests, and no removed Orleans code generation.
- **Evidence:** a speed-up is a `build(<scope>)` change (`ci(<scope>)` for a workflow-only change). Its PR description
  has before and after numbers for a clean and an incremental (no-change) build, measured the same way. No numbers,
  no merge.
- **Read-only by default:** the agent edits files only after the user confirms the change.

## CI

`.github/workflows/ci.yml` runs on pushes to `main`, on pull requests, and on manual dispatch. It has two jobs:

- **Build, test, pack**:
  1. Guard: fails if a `Microsoft.Orleans.*` `PackageVersion` doesn't use `$(OrleansVersion)`, or if a project sets
     `Version`/`VersionOverride` on a `Microsoft.Orleans.*` `PackageReference`. Then the package version tests
     (`scripts/tests/package-version.test.sh`) and the release check tests (`scripts/tests/release-check.test.sh`).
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
  - The allow-list applies to **code**: the library, the tests, and every package they reference or ship.
  - **Tools** are exempt when we run them unaltered in CI or the build, and they aren't referenced by or shipped with
    the software: GitHub Actions, the .NET tools in `.config/dotnet-tools.json`, and the container images that CI
    runs, such as `asyncapi/cli` (Apache-2.0). They may use another open-source licence, such as LGPL-3.0. We don't
    modify or redistribute them, so the licence puts no obligations on our code.
  - An exempt action gets its own `allow-dependencies-licenses` entry (a purl without a version) with a comment in
    `dependency-review.yml`. Never widen `allow-licenses` for a tool. Today's exemptions:
    `SonarSource/sonarqube-auth-action` (LGPL-3.0). `dotnet-sonarscanner` (LGPL-3.0) is a .NET tool, which the
    dependency graph doesn't list.

`.github/workflows/conventional-commits.yml` runs on pull requests (opened, edited, synchronized, reopened) and in
the merge queue. It checks the rules in *Commit messages* with `scripts/check-commit-message.sh --strict`. It has
three jobs:

- **PR title**: checks the PR title. Editing the title re-runs it.
- **Commit messages**: checks every non-merge commit in the PR (the only job with `pull-requests: read`).
- **Checker tests**: runs `scripts/tests/check-commit-message.test.sh`.

The workflow has no `paths` filter, because a required check that a path filter skips stays pending forever. PRs
opened by `renovate[bot]` are exempt from the 72-character limit only (`RENOVATE_LOGIN` in the workflow).

`.github/workflows/agent-skills.yml` runs on pull requests, in the merge queue, and on pushes to `main`. It has two
jobs:

- **Detect changes** (the only job with `pull-requests: read`): on a pull request, checks whether the PR touches
  `.agents/`, `.claude/agents/`, `.claude/skills`, the sync and overlay scripts or their tests, the workflow, or a
  root build file that the vendored `find-untested-sources` engine picks up (`Directory.*.props`/`.targets`,
  `nuget.config`, `global.json`, `.editorconfig`, `.globalconfig`). Other events always run the checks.
- **Vendored agent skills**: when something relevant changed, runs the sync script's tests,
  `scripts/sync-agent-skills.sh --check`, the overlay checker's tests, `scripts/check-skill-overlays.sh`, and
  `scripts/tests/find-untested-sources.test.sh`. Otherwise it reports success without checking. If **Detect changes**
  doesn't succeed, it fails instead of being skipped, because GitHub counts a skipped required check as passed. Like
  the conventional commit checks, it has no `paths` filter.

`.github/workflows/asyncapi.yml` runs on pull requests, in the merge queue, on pushes to `main`, and on manual
dispatch. Its **Validate AsyncAPI document** job validates `asyncapi/asyncapi.yaml` against the AsyncAPI 3
specification and the CLI's governance rules, and fails on warnings too (`--fail-severity=warn`). It runs the
`asyncapi/cli` container image pinned by tag and digest (`ASYNCAPI_CLI_IMAGE`), with no network, and `CI=true` so the
CLI doesn't send usage metrics. The official `asyncapi/github-action-for-cli` isn't used: it's archived, and installs
whatever CLI is latest. Like the conventional commit checks, it has no `paths` filter. Update the document in the same
PR as any change to the conventions it describes.

`.github/workflows/sonar.yml` runs CI-based
[SonarQube Cloud](https://sonarcloud.io/project/overview?id=escendit_orleans-streaming-nats) analysis (project
`escendit_orleans-streaming-nats`) on pushes to `main`, on pull requests, and on manual dispatch. Its
**SonarQube Cloud analysis** job:

1. Checks out the full history (`fetch-depth: 0`), so SonarQube Cloud can tell new code from old.
2. Installs the SDK from `global.json`, a JDK (the scanner runs on Java), and `dotnet-sonarscanner`, which is pinned
   in the local tool manifest `.config/dotnet-tools.json`.
3. Wraps a locked restore, a Release build, and the unit and integration tests in `dotnet-sonarscanner begin` and
   `end`. The tests collect coverage with `coverlet.MTP` in OpenCover format (`sonar.cs.opencover.reportsPaths`) and
   write TRX files (`sonar.cs.vstest.reportsPaths`). SonarQube Cloud shows test execution data only for `main`.
4. Sends the analysis only when the build and every test passed, and uploads the coverage reports (`coverage`
   artifact).

Notes:

- **Secretless analysis:** there's no stored token. The job (the only one with `id-token: write`) exchanges its GitHub
  OIDC token for a short-lived, project-scoped SonarQube Cloud token with `SonarSource/sonarqube-auth-action`. It does
  that once before `begin` and once before `end`, and passes each token only to that step (`export-env: false`).
  Secretless analysis is turned on in the SonarQube Cloud organization settings, and the repository must stay bound
  to the project. Any workflow in this repository can get a token for the project, so treat changes to workflows
  as security-relevant.
- It's skipped for pull requests from forks: GitHub doesn't grant `id-token: write` to them.
- It doesn't wait for the quality gate. SonarQube Cloud reports the gate on the pull request through its GitHub app.
- **Automatic analysis** in SonarQube Cloud (*Administration → Analysis Method*) must stay **off**. It can't import
  coverage, and a scanner run fails while it's on.
- The analysis builds the solution a second time, so the main build job never gets `id-token: write`.

`.github/workflows/release-drafter.yml` runs on pushes to `main` and on manual dispatch (from `main` only). Its
**Update release drafts** job (`contents: write` for the drafts, `pull-requests: read` for the PR titles) keeps a
stable and a prerelease draft up to date with [Release Drafter](https://github.com/release-drafter/release-drafter).
It never publishes. `.github/release-drafter.yml` sorts the changes by their Conventional Commit PR title.

`.github/workflows/release.yml` runs only when a GitHub release is published, never on a push or a pull request. Its
jobs run in order, and each one has only the permissions it needs:

1. **Verify release** (`contents: read`): the tag is on `main`; it's `v$(PackageVersion)`, or
   `v$(PackageVersion)-rc.N` for a release marked as a pre-release; and the version isn't on nuget.org yet.
2. **Build, test, pack** (`id-token: write` and `attestations: write`, for the attestations): a locked restore, a
   Release build, the unit and integration tests, `dotnet pack`, a CycloneDX JSON SBOM, a build provenance
   attestation for the packages and the SBOM (`actions/attest-build-provenance`), and an SBOM attestation for the
   package (`actions/attest`).
3. **Attach to release** (`contents: write`): uploads the SBOM, the `.nupkg`, and the `.snupkg` to the release.
4. **Publish to nuget.org** (`id-token: write`, environment `nuget`): `NuGet/login` exchanges the GitHub OIDC token
   for a short-lived nuget.org API key, and `dotnet nuget push` publishes the package and its symbols.

Notes:

- **Trusted publishing:** no NuGet API key is stored anywhere. The nuget.org trusted publishing policy names the
  repository, the workflow file `release.yml`, and the environment `nuget`, so renaming either one breaks
  publishing. `NUGET_USER` is a repository variable (the nuget.org profile that owns the package), not a secret.
- The decisions of both workflows are in `scripts/release-check.sh`, so CI tests them without a release.
- Neither workflow is a merge check.

Which of these checks block a merge is listed in [Gate status](#gate-status).

Workflow rules:

- The workflow has `permissions: contents: read`. Grant more only per job, and only when that job needs it.
- Pin every action to a full commit SHA and put the version in a comment
  (`uses: actions/checkout@<sha> # v7.0.1`). When you update an action, update the SHA and the comment together.
- Pin downloaded tools to a version and a SHA-256 checksum (see the Betterleaks install step).
- Pin container images to a tag and a `sha256` digest (`image:<tag>@sha256:<digest>`, see `asyncapi.yml`). When you
  update an image, update the tag and the digest together.
- Pin .NET tools to an exact version in the local tool manifest (`.config/dotnet-tools.json`), and install them with
  `dotnet tool restore`.

## Releasing

Every release is published by hand from a draft. Nothing publishes automatically.

1. Release Drafter keeps two drafts on the releases page: the next stable release (`v10.4.2`) and the next
   prerelease (`v10.4.2-rc.1`, marked as a pre-release). Their notes list the merged PRs by Conventional Commit type.
   Label a PR `skip-changelog` to leave it out.
2. Review a draft and publish it. Keep the pre-release flag as the draft has it: `release.yml` fails when the flag and
   the `-rc.N` suffix of the tag disagree.
3. `release.yml` verifies, builds, tests, packs, attests, attaches the SBOM and the packages to the release, and
   pushes to nuget.org.
4. After a stable release, merge a `build(api)` PR that moves the entries of `PublicAPI.Unshipped.txt` to
   `PublicAPI.Shipped.txt` in the library, so the public API analyzer reports a later removal or change of a released
   API. A prerelease doesn't ship its API.

The version is always the package version (see [Build configuration](#build-configuration)), never a SemVer bump:

- Once the version on `main` is released, the drafts propose the next revision (`v10.4.2.1`, `v10.4.2.1-rc.1`) with a
  note. To publish them, first merge a `build(version)` PR that sets `PackageRevision` and
  `PackageRevisionOrleansVersion` in `Directory.Build.props`. The next Orleans update moves the drafts to the new
  Orleans version instead, and drops the revision by itself.
- A prerelease is numbered after the highest published `rc` of its version: `rc.1`, `rc.2`, and so on.
- If a release is published before `main` builds its version, `release.yml` fails in **Verify release** and nothing
  is pushed. Delete the release and its tag, merge the PR, and publish the draft again.
- A failed **Publish to nuget.org** can be re-run: the build, the attestations, and the release assets don't change.

To verify a package, download it from the release assets (nuget.org re-signs the package it serves, which changes its
digest):

```sh
gh attestation verify Escendit.Orleans.Streaming.Nats.<version>.nupkg --repo escendit/orleans-streaming-nats
```

## Security

Report vulnerabilities as described in [`SECURITY.md`](SECURITY.md). Never in a public issue, PR, or discussion.

### Gate status

Not every check blocks a merge. Each gate has one of these states:

- **Enforced:** it runs, and a failure blocks the merge or the push.
- **Runs:** it runs on every PR, but a failure doesn't block the merge, because it isn't a required check. Treat a
  red result as blocking anyway.
- **Planned:** it doesn't run yet. The rule that describes it is the target, not a protection.

The repository is public, so the `main` ruleset can require status checks, signatures, and code scanning results.

| Gate | Status | Enforced when |
| --- | --- | --- |
| Pull request required for `main`; no force-push or deletion (`main` ruleset) | Enforced | — |
| Signed commits on `main` (`main` ruleset, see [Git & PR workflow](#git--pr-workflow)) | Enforced | — |
| CodeQL results (`main` ruleset code scanning rule: security alerts high or higher, and errors and warnings) | Enforced | — |
| `PR title`, `Commit messages`, `Checker tests` (`conventional-commits.yml`, see [Commit messages](#commit-messages)) | Enforced | — |
| `Vendored agent skills` (`agent-skills.yml`, see [Vendored agent skills](#vendored-agent-skills)) | Enforced | — |
| `Analyze (C#)` (`codeql.yml`) | Runs | It's added to the ruleset's required status checks |
| `Build, test, pack`, `Secret scan` (`ci.yml`) | Runs | They're added to the ruleset's required status checks |
| `SonarQube Cloud analysis` (`sonar.yml`), and the SonarQube Cloud quality gate on pull requests | Runs | They're added to the ruleset's required status checks |
| `Submit dependency snapshot`, `Review dependencies` (`dependency-review.yml`) | Runs | `Review dependencies` is added to the ruleset's required status checks |
| `Validate AsyncAPI document` (`asyncapi.yml`) | Runs | It's added to the ruleset's required status checks |
| Betterleaks and the commit message checker as local hooks (`.pre-commit-config.yaml`) | Runs | Never: local hooks are opt-in. The CI jobs above are the gate |

- Organization admins can bypass the ruleset. Don't ask for a bypass to get a change through.
- Update this table in the same PR that adds, removes, or turns on a gate, and in the PR that changes a gate's state
  in the repository settings.
- A rule elsewhere in this file that says a check "fails CI" describes the check. This table says whether it blocks a
  merge today. Where they disagree, the table wins.

### Secrets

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

- Never commit secrets, tokens, keys, certificates, or connection strings, not even in tests, samples, or docs. Use
  obviously fake placeholders instead. Locally, use environment variables or `dotnet user-secrets`; in CI, use GitHub
  Actions secrets.
- `.gitleaks.toml` extends the built-in Betterleaks rules. Betterleaks never loads it automatically, so always
  pass `--config .gitleaks.toml`.
- If a finding is a false positive, add a narrow `filter` to `.gitleaks.toml` with a comment explaining why, or put
  `betterleaks:allow` on that line. Never disable a rule wholesale.
- If a real secret is committed, rotate it **first**, then tell the maintainers (see [`SECURITY.md`](SECURITY.md)).
  Removing it from history is not enough, and needs a force-push, so it needs explicit approval.
- Keep the Betterleaks version in `.pre-commit-config.yaml` (`rev`) the same as in `ci.yml` (`BETTERLEAKS_VERSION`).

### Vendored agent skills

Agent skills, agents, and plugins from other repositories are vendored into `.agents/` as plain files.
`.claude/skills` is a symlink to `../.agents/skills`. The source of truth is `.agents/vendor.lock.json`, which records
each entry's repository, tag or branch, commit SHA, path, and license. The set follows `escendit/platform`, trimmed
to what a library needs.

- **Skills** (the default kind) are vendored to `.agents/skills/<name>/`, with a generated `UPSTREAM.md`.
- **Plugins.** An entry with `"kind": "plugin"` vendors a whole plugin directory to `.agents/plugins/<name>/`. The
  sync script also writes unchanged copies of the plugin's agents and skills where agents look for them, and lists
  them in the plugin's `UPSTREAM.md`:
  - `agents/<agent>.agent.md` → `.claude/agents/<agent>.md`;
  - `skills/<skill>/` → `.agents/skills/<skill>/`, plus a generated `UPSTREAM.md`.

  The sync script never overwrites an agent or skill that no plugin generated, such as the hand-written agents in
  `.claude/agents/`.
- **Agents.** An entry with `"kind": "agent"` vendors one upstream agent file to `.agents/agents/<name>/`. It writes no
  copy to `.claude/agents/`: the agent there is ours (`dotnet-performance`, `build-perf`), adapted from the vendored
  file with the repository overrides, and the vendored file shows the upstream prompt diff on every pin bump.
- **Hand-written agents** in `.claude/agents/` (`orleans-specialist`, `dotnet-reviewer`, `csharp-developer`,
  `dotnet-performance`, `build-perf`) are ours and can be edited. Each one names its upstream source and licence.
- **Pins.** An entry pins its commit SHA to a release tag (`"tag"`, which must point at the SHA) or, when upstream has
  no usable tags, to a branch (`"ref"`, which must contain the SHA in its history). `dotnet/skills` has no usable
  release tags, so its entries track `main`.
- **Licences.** The sync script only accepts MIT entries, and checks the upstream `LICENSE` on every sync. MIT is
  compatible with Apache-2.0. Adding another licence needs a change to the script and a review.
- Never edit files under a vendored skill, agent, or plugin directory, or a generated copy. Put repository-specific
  guidance in a hand-written agent, in a repository overlay, or in this file instead.
- **Repository overlays** in `.agents/skill-overlays/<plugin>/<skill>.md` are ours and can be edited. A skill ignores
  an overlay whose `core`, `binding-revision`, or `mode` doesn't match, so `scripts/check-skill-overlays.sh` fails CI
  when they drift. Re-review the overlay when an update bumps a skill's `binding-revision`.
- **To update,** bump `tag` and `sha` (only `sha` for a `ref` entry) in `.agents/vendor.lock.json`, run
  `scripts/sync-agent-skills.sh`, and commit the result (signed). For an `agent` entry, carry the upstream changes
  over into the hand-written agent. There are no automated lock bumps yet.
- Keep `repository`, `tag` (or `ref`), and `sha` adjacent and in that order in each lock entry, so automated bumps can
  match them later.
- `scripts/sync-agent-skills.sh --check` is the CI gate (see [CI](#ci)). An update PR stays red until someone runs
  the sync script and commits the files.
- **Vendored file-based apps**, such as the Roslyn engine of `find-untested-sources`
  (`dotnet run <script>.cs`), build under `.agents/Directory.Build.props`, `.agents/Directory.Build.targets`, and
  `.agents/Directory.Packages.props`, not the root baseline. Each one shadows its root counterpart, because MSBuild
  looks up each file separately. That's on purpose: vendored code can't be edited to follow our analyzers and code
  style, and Central Package Management rejects a `#:package` version (NU1008).
  - The scoped files keep the supply-chain gates: NuGet audit with moderate-or-higher advisories as errors, and a lock
    file per script in `.agents/locks/`, restored in locked mode in CI. Don't add `NoWarn`, a lower audit level, or a
    looser source mapping there.
  - Package source mapping can't be scoped, because `nuget.config` files merge. The root `nuget.config` maps every
    package to nuget.org, which covers the scripts' packages.
  - An update that changes a script's `#:package` version stays red until someone regenerates its lock file (see
    [Commands](#commands)) and commits it.
  - `scripts/tests/find-untested-sources.test.sh` runs the engine as-is and under a simulated strict baseline, with
    an empty package cache.
- Reviewers read the prompt diff in every update PR. Vendored skills are pinned, justified, and never auto-merged.

### Rules for agents

- Don't disable, suppress, or bypass security checks to make a change pass. That includes analyzers, NuGet audit,
  CodeQL, dependency review, secret scanning, and commit signing. Examples of bypasses:
  - `#pragma warning disable`, `[SuppressMessage]`, or `NoWarn` on security rules (CA2xxx, CA3xxx, CA5xxx).
  - Lowering a severity in `.globalconfig`, or lowering `NuGetAuditLevel`.
  - `git commit --no-verify`, `--no-gpg-sign`, or `-c commit.gpgsign=false`.
  - Adding scanner allowlist entries for real findings.
- **A gate that only runs isn't a protection.** Check [Gate status](#gate-status) before you rely on a gate. Do the
  check yourself (review your diff for secrets, check a dependency's licence and advisories), and say in the PR what
  you checked by hand.
- Don't add a dependency, action, or tool without pinning it as described in this file, and explain in the PR why
  it's needed.
- Call out security-relevant changes in their own **Security** section of the PR description. That covers input
  handling, secrets, permissions, dependencies, CI workflows, and build or release configuration.
- If you find a vulnerability while working, stop and report it as described in [`SECURITY.md`](SECURITY.md). Don't
  disclose it in a public issue, commit message, or PR.

## Safety

- Don't run destructive commands (`rm -rf`, `git reset --hard`, `git clean`, deleting branches, etc.) without
  explicit confirmation.
- Don't add new third-party dependencies without justification. Prefer well-maintained, permissively licensed
  packages compatible with Apache 2.0.
- Don't send repository content or personal data to external services unless asked to.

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

### Shell scripts

Scripts in `scripts/` and their tests in `scripts/tests/` are Bash (`set -euo pipefail`). SonarCloud analyses them
with its built-in shell rules, which can't be configured per repository, so follow them instead of excluding them:

- **Function names are snake_case** (`shell:S100`). Test functions keep the given/when/then shape in snake case:
  `given_<context>_when_<action>_then_<expected_result>`, e.g. `given_type_and_summary_when_checking_then_succeeds`.
  C# tests keep their PascalCase names (see [Test conventions](#test-conventions-net)).
- **Copy positional parameters into named locals** before using them (`shell:S7679`):
  `local expected="$1"`, then use `$expected`. This applies to one-line helpers too.
- **Name a literal that repeats** as a constant (`shell:S1192`), e.g. `readonly KIND_PLUGIN="plugin"`.
- **Every `case` has a default `*)` branch** (`shell:S131`), which fails loudly on an unexpected value.
- Don't add a SonarCloud issue exclusion or turn a rule off to get a clean analysis. If a rule really doesn't fit,
  raise it in an issue first.
- When you port a script from `escendit/platform`, apply these conventions and say so in the script's header comment.

## Git & PR workflow

- Never commit directly to `main`; work on a feature branch and open a PR.
- Write every commit message and PR title as a Conventional Commit (see [Commit messages](#commit-messages)).
- Reference the related issue in the PR description (`Closes #123`, or `Refs #123` for partial work).
- Don't commit secrets, credentials, `.env` files, or local tool state (e.g. `.kandev/`,
  `.claude/settings.local.json`).
- Sign every commit (GPG or SSH: `git commit -S`, or `commit.gpgsign=true`). `main` requires signed commits, so an
  unsigned commit in a PR blocks its merge. Don't turn signing off to get a commit through.
- Don't rewrite published history (force-push to shared branches) without explicit approval. Force-pushing your own
  PR branch, e.g. after `git rebase --autosquash`, is fine.
- In the PR description, list the test commands you ran and their results, and add a **Security** section when the
  change is security-relevant (see [Rules for agents](#rules-for-agents-1)).

### Commit messages

Every PR title and every non-merge commit in a PR follows
[Conventional Commits 1.0.0](https://www.conventionalcommits.org/en/v1.0.0/). CI checks this (see *Enforcement*
below).

```text
<type>(<scope>)!: <summary>
```

- `<type>` is one of the types below. `(<scope>)` is optional. `!` marks a breaking change.
- One space after the colon. The summary is in the imperative mood ("add", not "added" or "adds"), starts with a
  lower-case letter or a digit, and has no trailing period.
- The whole header is 72 characters or fewer, with no trailing whitespace.
- The body and footers are free-form. The body explains *why*. Reference the issue there (`Closes #37`, `Refs #36`),
  and add `BREAKING CHANGE: …` and `Co-Authored-By:` footers when needed.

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
- A `fix` starts with a regression test (see [Test-first workflow](#test-first-workflow)). A `perf` PR needs before
  and after numbers (see [Performance work](#performance-work)).
- PRs are merged with merge commits. The checker skips merge commits, so every other commit in the PR must pass.
  Squash `fixup!`, `squash!` and `amend!` commits (`git rebase -i --autosquash`) before merging; CI rejects them.

**Enforcement.** `.github/workflows/conventional-commits.yml` runs `scripts/check-commit-message.sh` on every pull
request, in the `PR title`, `Commit messages` and `Checker tests` jobs. All three are required checks on `main` (see
[Gate status](#gate-status)). To check by hand:

```sh
scripts/check-commit-message.sh --title "feat(streaming): add queue adapter"   # a PR title
scripts/check-commit-message.sh --strict --title "<title>"                    # a PR title, like CI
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
