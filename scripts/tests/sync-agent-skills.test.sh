#!/usr/bin/env bash
# Tests for scripts/sync-agent-skills.sh.
#
# Each test copies .agents/, .claude/ and scripts/ into a fresh temporary root and
# runs the copied script there, so the working tree is never modified. Tests that
# sync or check need network access to github.com and codeload.github.com.
#
# Ported from escendit/platform (scripts/tests/sync-agent-skills.test.sh @ 85096da). The
# hand-written agent the tests protect is csharp-developer, because this repository has no
# dotnet-build agent.
#
# Usage: scripts/tests/sync-agent-skills.test.sh [test-name...]
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

passed=0
failed=0
ROOT=""
OUT=""
STATUS=0

# A dotnet/skills commit on main that the plugin tests vendor. Fixed on purpose,
# so the tests don't depend on the commit currently in the lock file.
PLUGIN_SHA="be664fd4c036057473bf46a31023b243a45e00d4"
# A commit that exists on GitHub but isn't on dotnet/skills main.
FOREIGN_SHA="066b68af2c22e36803622e6fd733435cbda5d07c"

# Creates a fresh copy of the repository's .agents/, .claude/ and scripts/ in $ROOT.
setup() {
  ROOT="$(mktemp -d "$WORK/root.XXXXXX")"
  cp -R "$REPO_ROOT/.agents" "$ROOT/.agents"
  cp -R "$REPO_ROOT/.claude" "$ROOT/.claude"
  cp -R "$REPO_ROOT/scripts" "$ROOT/scripts"
}

# Replaces the copied lock and vendored files with a lock that only lists the
# dotnet-test plugin, so the plugin tests run on their own. Takes the SHA.
use_plugin_only_lock() {
  local sha="${1:-$PLUGIN_SHA}" notice agent
  # Remove the committed plugins' agent copies too; without their notices, sync
  # would rightly treat them as hand-written and refuse to overwrite them.
  for notice in "$ROOT"/.agents/plugins/*/UPSTREAM.md; do
    [[ -f "$notice" ]] || continue
    while IFS= read -r agent; do
      rm -f "$ROOT/.claude/agents/$agent.md"
    done < <(sed -n "s/^| \`\.claude\/agents\/\([a-z0-9-]*\)\.md\` |.*/\1/p" "$notice")
  done
  rm -rf "$ROOT/.agents/skills" "$ROOT/.agents/plugins" "$ROOT/.agents/agents"
  jq -n --arg sha "$sha" '{skills: [{
    name: "dotnet-test",
    kind: "plugin",
    repository: "dotnet/skills",
    ref: "main",
    sha: $sha,
    path: "plugins/dotnet-test",
    license: "MIT"
  }]}' > "$ROOT/.agents/vendor.lock.json"
}

# Like use_plugin_only_lock, then fills $ROOT with the synced plugin. The first
# call syncs into a shared seed; later calls copy it, so upstream is downloaded once.
use_synced_plugin() {
  local seed="$WORK/plugin-seed"
  use_plugin_only_lock
  if [[ ! -d "$seed" ]]; then
    "$ROOT/scripts/sync-agent-skills.sh" > /dev/null 2>&1 || fail "seeding the plugin sync failed"
    mkdir -p "$seed.tmp"
    cp -R "$ROOT/.agents" "$ROOT/.claude" "$seed.tmp/"
    mv "$seed.tmp" "$seed"
  fi
  rm -rf "$ROOT/.agents" "$ROOT/.claude"
  cp -R "$seed/.agents" "$seed/.claude" "$ROOT/"
}

# The upstream agent that the agent tests vendor, and its path in dotnet/skills.
AGENT_NAME="optimizing-dotnet-performance"
AGENT_PATH="plugins/dotnet-diag/agents/$AGENT_NAME.agent.md"

# Replaces the copied lock and vendored files with a lock that only lists one
# upstream agent file, so the agent tests run on their own. Takes the name.
use_agent_only_lock() {
  local name="${1:-$AGENT_NAME}"
  rm -rf "$ROOT/.agents/skills" "$ROOT/.agents/plugins" "$ROOT/.agents/agents"
  jq -n --arg name "$name" --arg path "$AGENT_PATH" --arg sha "$PLUGIN_SHA" '{skills: [{
    name: $name,
    kind: "agent",
    repository: "dotnet/skills",
    ref: "main",
    sha: $sha,
    path: $path,
    license: "MIT"
  }]}' > "$ROOT/.agents/vendor.lock.json"
}

# Like use_agent_only_lock, then fills $ROOT with the synced agent. The first call
# syncs into a shared seed; later calls copy it, so upstream is downloaded once.
use_synced_agent() {
  local seed="$WORK/agent-seed"
  use_agent_only_lock
  if [[ ! -d "$seed" ]]; then
    "$ROOT/scripts/sync-agent-skills.sh" > /dev/null 2>&1 || fail "seeding the agent sync failed"
    mkdir -p "$seed.tmp"
    cp -R "$ROOT/.agents" "$ROOT/.claude" "$seed.tmp/"
    mv "$seed.tmp" "$seed"
  fi
  rm -rf "$ROOT/.agents" "$ROOT/.claude"
  cp -R "$seed/.agents" "$seed/.claude" "$ROOT/"
}

# Runs the copied sync script with the given arguments; captures output and status.
run_sync() {
  STATUS=0
  OUT="$("$ROOT/scripts/sync-agent-skills.sh" "$@" 2>&1)" || STATUS=$?
}

# Rewrites one field of the first lock entry in the copied lock file.
set_lock_field() {
  local field="$1" value="$2" lock="$ROOT/.agents/vendor.lock.json"
  jq --arg f "$field" --arg v "$value" '.skills[0][$f] = $v' "$lock" > "$lock.tmp"
  mv "$lock.tmp" "$lock"
}

# Deletes one field of the first lock entry in the copied lock file.
delete_lock_field() {
  local field="$1" lock="$ROOT/.agents/vendor.lock.json"
  jq --arg f "$field" 'del(.skills[0][$f])' "$lock" > "$lock.tmp"
  mv "$lock.tmp" "$lock"
}

fail() {
  echo "    $1"
  echo "    exit status: $STATUS"
  printf '    output: %s\n' "${OUT//$'\n'/$'\n            '}"
  return 1
}

expect_status() {
  [[ "$STATUS" -eq "$1" ]] || fail "expected exit status $1"
}

expect_output() {
  grep -qF -- "$1" <<< "$OUT" || fail "expected output to contain: $1"
}

run_test() {
  local name="$1" rc=0
  # Not inside an `if`: errexit is ignored in conditions, and the first failed
  # assertion must stop the test.
  set +e
  (
    set -e
    setup
    "$name"
  )
  rc=$?
  set -e
  if [[ "$rc" -eq 0 ]]; then
    echo "PASS $name"
    passed=$((passed + 1))
  else
    echo "FAIL $name"
    failed=$((failed + 1))
  fi
}

Given_CommittedTree_When_Checking_Then_Succeeds() {
  run_sync --check
  expect_status 0
}

Given_ModifiedVendoredFile_When_Checking_Then_ReportsDrift() {
  echo "tampered" >> "$ROOT/.agents/skills/orleans/SKILL.md"
  run_sync --check
  expect_status 1
  expect_output "differs from upstream"
}

Given_ExtraFileInSkill_When_Checking_Then_ReportsDrift() {
  echo "extra" > "$ROOT/.agents/skills/orleans/EXTRA.md"
  run_sync --check
  expect_status 1
  expect_output "differs from upstream"
}

Given_SkillNotInLock_When_Checking_Then_ReportsOrphan() {
  mkdir -p "$ROOT/.agents/skills/stray"
  echo "stray" > "$ROOT/.agents/skills/stray/SKILL.md"
  run_sync --check
  expect_status 1
  expect_output "not listed in"
}

Given_ShortSha_When_Syncing_Then_RejectsLockBeforeDownload() {
  set_lock_field sha "066b68af"
  run_sync
  expect_status 2
  expect_output "invalid sha"
}

Given_UppercaseSha_When_Syncing_Then_RejectsLock() {
  set_lock_field sha "066B68AF2C22E36803622E6FD733435CBDA5D07C"
  run_sync
  expect_status 2
  expect_output "invalid sha"
}

Given_TagPointingElsewhere_When_Syncing_Then_RefusesToReplace() {
  set_lock_field tag "catalog-v2026.12.5.0"
  local before
  before="$(cat "$ROOT/.agents/skills/orleans/SKILL.md")"
  run_sync
  expect_status 1
  expect_output "does not point at"
  [[ "$(cat "$ROOT/.agents/skills/orleans/SKILL.md")" == "$before" ]] \
    || fail "vendored files changed although the tag check failed"
}

Given_PathWithParentSegment_When_Syncing_Then_RejectsLock() {
  set_lock_field path "catalog/../../etc"
  run_sync
  expect_status 2
  expect_output "invalid path"
}

Given_AbsolutePath_When_Syncing_Then_RejectsLock() {
  set_lock_field path "/etc"
  run_sync
  expect_status 2
  expect_output "invalid path"
}

Given_NameWithSlash_When_Syncing_Then_RejectsLock() {
  set_lock_field name "../orleans"
  run_sync
  expect_status 2
  expect_output "invalid name"
}

Given_RepositoryWithExtraSegment_When_Syncing_Then_RejectsLock() {
  set_lock_field repository "managedcode/dotnet-skills/../x"
  run_sync
  expect_status 2
  expect_output "invalid repository"
}

Given_TagWithShellCharacters_When_Syncing_Then_RejectsLock() {
  set_lock_field tag 'catalog;rm -rf'
  run_sync
  expect_status 2
  expect_output "invalid tag"
}

Given_MissingLockFile_When_Syncing_Then_Fails() {
  rm "$ROOT/.agents/vendor.lock.json"
  run_sync
  expect_status 2
  expect_output "lock file not found"
}

Given_NonObjectLockEntry_When_Syncing_Then_RejectsLock() {
  echo '{"skills": [1]}' > "$ROOT/.agents/vendor.lock.json"
  run_sync
  expect_status 2
  expect_output "must be JSON with a \"skills\" array of objects"
}

Given_UnknownOption_When_Running_Then_PrintsUsage() {
  run_sync --bogus
  expect_status 2
  expect_output "Usage:"
}

Given_EmptySkillsDirectory_When_Syncing_Then_RecreatesCommittedFiles() {
  rm -rf "$ROOT/.agents/skills"
  run_sync
  expect_status 0
  diff -r "$REPO_ROOT/.agents/skills" "$ROOT/.agents/skills" > /dev/null \
    || fail "synced files differ from the committed files"
}

Given_SyncedSkill_When_Inspecting_Then_UpstreamNoticeRecordsPinAndLicense() {
  local notice="$REPO_ROOT/.agents/skills/orleans/UPSTREAM.md"
  [[ -f "$notice" ]] || fail "UPSTREAM.md is missing"
  grep -qF "066b68af2c22e36803622e6fd733435cbda5d07c" "$notice" || fail "UPSTREAM.md lacks the SHA"
  grep -qF "catalog-v2026.12.6.0" "$notice" || fail "UPSTREAM.md lacks the tag"
  grep -qF "MIT License" "$notice" || fail "UPSTREAM.md lacks the MIT notice"
  grep -qF "Do not edit" "$notice" || fail "UPSTREAM.md lacks the do-not-edit warning"
}

Given_InvalidKind_When_Syncing_Then_RejectsLock() {
  set_lock_field kind "bundle"
  run_sync
  expect_status 2
  expect_output "invalid kind"
}

Given_EntryWithTagAndRef_When_Syncing_Then_RejectsLock() {
  set_lock_field ref "main"
  run_sync
  expect_status 2
  expect_output "exactly one of"
}

Given_EntryWithoutTagOrRef_When_Syncing_Then_RejectsLock() {
  delete_lock_field tag
  run_sync
  expect_status 2
  expect_output "exactly one of"
}

Given_RefWithShellCharacters_When_Syncing_Then_RejectsLock() {
  use_plugin_only_lock
  set_lock_field ref 'main;rm -rf'
  run_sync
  expect_status 2
  expect_output "invalid ref"
}

Given_ShaNotReachableFromRef_When_Syncing_Then_RefusesToReplace() {
  use_plugin_only_lock "$FOREIGN_SHA"
  run_sync
  expect_status 1
  expect_output "is not reachable from branch main"
  [[ ! -e "$ROOT/.agents/plugins" ]] || fail "files were written although the ref check failed"
  [[ ! -e "$ROOT/.claude/agents/test-engineer.md" ]] \
    || fail "an agent copy was written although the ref check failed"
}

Given_PluginEntry_When_Syncing_Then_VendorsPluginAndGeneratesCopies() {
  use_plugin_only_lock
  run_sync
  expect_status 0
  local plugin="$ROOT/.agents/plugins/dotnet-test"
  [[ -f "$plugin/plugin.json" ]] || fail "plugin.json was not vendored"
  [[ -f "$plugin/.claude-plugin/plugin.json" ]] || fail "dot-directories were not vendored"
  cmp -s "$plugin/agents/test-engineer.agent.md" "$ROOT/.claude/agents/test-engineer.md" \
    || fail ".claude/agents/test-engineer.md is not an unchanged copy"
  cmp -s "$plugin/skills/run-tests/SKILL.md" "$ROOT/.agents/skills/run-tests/SKILL.md" \
    || fail ".agents/skills/run-tests is not an unchanged copy"
  [[ "$(find "$ROOT/.claude/agents" -name 'code-testing-*.md' | wc -l)" -eq 7 ]] \
    || fail "expected 7 code-testing-* agent copies"
  cmp -s "$REPO_ROOT/.claude/agents/csharp-developer.md" "$ROOT/.claude/agents/csharp-developer.md" \
    || fail "a hand-written agent was changed"
  [[ -z "$(find "$plugin" -type f -perm /111)" ]] || fail "vendored files are executable"
}

Given_SyncedPlugin_When_Checking_Then_Succeeds() {
  use_synced_plugin
  run_sync --check
  expect_status 0
  expect_output "ok: .agents/plugins/dotnet-test matches dotnet/skills@main"
}

Given_SyncedPlugin_When_Inspecting_Then_UpstreamNoticeRecordsRefShaLicenseAndCopies() {
  use_synced_plugin
  local notice="$ROOT/.agents/plugins/dotnet-test/UPSTREAM.md"
  grep -qF "$PLUGIN_SHA" "$notice" || fail "UPSTREAM.md lacks the SHA"
  grep -qF "| Branch | \`main\` |" "$notice" || fail "UPSTREAM.md lacks the branch"
  grep -qF "The MIT License (MIT)" "$notice" || fail "UPSTREAM.md lacks the MIT notice"
  grep -qF "| \`.claude/agents/test-engineer.md\` | \`agents/test-engineer.agent.md\` |" "$notice" \
    || fail "UPSTREAM.md doesn't list the generated agent copy"
  grep -qF "| \`.agents/skills/run-tests/\` | \`skills/run-tests/\` |" "$notice" \
    || fail "UPSTREAM.md doesn't list the generated skill copy"
  grep -qF "Do not edit" "$ROOT/.agents/skills/run-tests/UPSTREAM.md" \
    || fail "the generated skill copy lacks its do-not-edit notice"
}

Given_ModifiedPluginFile_When_Checking_Then_ReportsDrift() {
  use_synced_plugin
  echo "tampered" >> "$ROOT/.agents/plugins/dotnet-test/OVERLAYS.md"
  run_sync --check
  expect_status 1
  expect_output ".agents/plugins/dotnet-test differs from upstream"
}

Given_ModifiedGeneratedAgent_When_Checking_Then_ReportsDrift() {
  use_synced_plugin
  echo "tampered" >> "$ROOT/.claude/agents/code-testing-implementer.md"
  run_sync --check
  expect_status 1
  expect_output ".claude/agents/code-testing-implementer.md differs from"
}

Given_MissingGeneratedAgent_When_Checking_Then_ReportsDrift() {
  use_synced_plugin
  rm "$ROOT/.claude/agents/test-engineer.md"
  run_sync --check
  expect_status 1
  expect_output ".claude/agents/test-engineer.md is missing"
}

Given_ModifiedGeneratedSkill_When_Checking_Then_ReportsDrift() {
  use_synced_plugin
  echo "tampered" >> "$ROOT/.agents/skills/run-tests/SKILL.md"
  run_sync --check
  expect_status 1
  expect_output ".agents/skills/run-tests differs from"
}

Given_PluginNotInLock_When_Checking_Then_ReportsOrphan() {
  use_synced_plugin
  mkdir -p "$ROOT/.agents/plugins/stray"
  echo "{}" > "$ROOT/.agents/plugins/stray/plugin.json"
  run_sync --check
  expect_status 1
  expect_output ".agents/plugins/stray is not listed in"
}

Given_HandWrittenAgentWithSameName_When_Syncing_Then_RefusesToOverwrite() {
  use_plugin_only_lock
  echo "hand-written" > "$ROOT/.claude/agents/test-engineer.md"
  run_sync
  expect_status 1
  expect_output "refusing to overwrite .claude/agents/test-engineer.md"
  [[ "$(cat "$ROOT/.claude/agents/test-engineer.md")" == "hand-written" ]] \
    || fail "the hand-written agent was overwritten"
  [[ ! -e "$ROOT/.agents/plugins" ]] || fail "files were written although sync refused"
}

Given_HandWrittenSkillWithSameName_When_Syncing_Then_RefusesToOverwrite() {
  use_plugin_only_lock
  mkdir -p "$ROOT/.agents/skills/run-tests"
  echo "hand-written" > "$ROOT/.agents/skills/run-tests/SKILL.md"
  run_sync
  expect_status 1
  expect_output "refusing to overwrite .agents/skills/run-tests"
  [[ "$(cat "$ROOT/.agents/skills/run-tests/SKILL.md")" == "hand-written" ]] \
    || fail "the hand-written skill was overwritten"
}

Given_CopyNoLongerUpstream_When_Syncing_Then_RemovesStaleCopies() {
  use_synced_plugin
  local notice="$ROOT/.agents/plugins/dotnet-test/UPSTREAM.md"
  {
    echo "| \`.claude/agents/retired-agent.md\` | \`agents/retired-agent.agent.md\` | none |"
    echo "| \`.agents/skills/retired-skill/\` | \`skills/retired-skill/\` | adds \`UPSTREAM.md\` |"
  } >> "$notice"
  echo "old" > "$ROOT/.claude/agents/retired-agent.md"
  mkdir -p "$ROOT/.agents/skills/retired-skill"
  echo "old" > "$ROOT/.agents/skills/retired-skill/SKILL.md"
  run_sync
  expect_status 0
  [[ ! -e "$ROOT/.claude/agents/retired-agent.md" ]] || fail "the stale agent copy was kept"
  [[ ! -e "$ROOT/.agents/skills/retired-skill" ]] || fail "the stale skill copy was kept"
  [[ -f "$ROOT/.claude/agents/csharp-developer.md" ]] || fail "a hand-written agent was removed"
}

Given_AgentEntry_When_Syncing_Then_VendorsAgentFileWithoutGeneratedCopy() {
  use_agent_only_lock
  local agents_before
  agents_before="$(find "$ROOT/.claude/agents" -mindepth 1 | sort)"
  run_sync
  expect_status 0
  local dir="$ROOT/.agents/agents/$AGENT_NAME"
  [[ -f "$dir/$AGENT_NAME.agent.md" ]] || fail "the agent file was not vendored"
  # C collation, so the expected order doesn't depend on the runner's locale.
  [[ "$(find "$dir" -mindepth 1 -printf "%P\n" | LC_ALL=C sort | tr "\n" " ")" == "UPSTREAM.md $AGENT_NAME.agent.md " ]] \
    || fail "expected only the agent file and UPSTREAM.md in $dir"
  [[ "$(find "$ROOT/.claude/agents" -mindepth 1 | sort)" == "$agents_before" ]] \
    || fail ".claude/agents/ changed, but an agent entry generates no copy"
  [[ -z "$(find "$dir" -type f -perm /111)" ]] || fail "vendored files are executable"
}

Given_SyncedAgent_When_Inspecting_Then_UpstreamNoticeRecordsRefShaAndLicense() {
  use_synced_agent
  local notice="$ROOT/.agents/agents/$AGENT_NAME/UPSTREAM.md"
  grep -qF "# Vendored agent: $AGENT_NAME" "$notice" || fail "UPSTREAM.md lacks the agent heading"
  grep -qF "$PLUGIN_SHA" "$notice" || fail "UPSTREAM.md lacks the SHA"
  grep -qF "| Path | \`$AGENT_PATH\` |" "$notice" || fail "UPSTREAM.md lacks the path"
  grep -qF "| Branch | \`main\` |" "$notice" || fail "UPSTREAM.md lacks the branch"
  grep -qF "The MIT License (MIT)" "$notice" || fail "UPSTREAM.md lacks the MIT notice"
  grep -qF "Do not edit" "$notice" || fail "UPSTREAM.md lacks the do-not-edit warning"
}

Given_SyncedAgent_When_Checking_Then_Succeeds() {
  use_synced_agent
  run_sync --check
  expect_status 0
  expect_output "ok: .agents/agents/$AGENT_NAME matches dotnet/skills@main"
}

Given_ModifiedVendoredAgent_When_Checking_Then_ReportsDrift() {
  use_synced_agent
  echo "tampered" >> "$ROOT/.agents/agents/$AGENT_NAME/$AGENT_NAME.agent.md"
  run_sync --check
  expect_status 1
  expect_output ".agents/agents/$AGENT_NAME differs from upstream"
}

Given_AgentNotInLock_When_Checking_Then_ReportsOrphan() {
  use_synced_agent
  mkdir -p "$ROOT/.agents/agents/stray"
  echo "stray" > "$ROOT/.agents/agents/stray/stray.agent.md"
  run_sync --check
  expect_status 1
  expect_output ".agents/agents/stray is not listed in"
}

Given_AgentPathNotAgentFile_When_Syncing_Then_RejectsLock() {
  use_agent_only_lock
  set_lock_field path "plugins/dotnet-diag/skills/microbenchmarking"
  run_sync
  expect_status 2
  expect_output "must end in .agent.md"
}

Given_AgentNameNotMatchingUpstream_When_Syncing_Then_RefusesToVendor() {
  use_agent_only_lock "renamed-agent"
  run_sync
  expect_status 1
  expect_output "is named '$AGENT_NAME' upstream, not 'renamed-agent'"
  [[ ! -e "$ROOT/.agents/agents" ]] || fail "files were written although the name check failed"
}

tests=(
  Given_CommittedTree_When_Checking_Then_Succeeds
  Given_ModifiedVendoredFile_When_Checking_Then_ReportsDrift
  Given_ExtraFileInSkill_When_Checking_Then_ReportsDrift
  Given_SkillNotInLock_When_Checking_Then_ReportsOrphan
  Given_ShortSha_When_Syncing_Then_RejectsLockBeforeDownload
  Given_UppercaseSha_When_Syncing_Then_RejectsLock
  Given_TagPointingElsewhere_When_Syncing_Then_RefusesToReplace
  Given_PathWithParentSegment_When_Syncing_Then_RejectsLock
  Given_AbsolutePath_When_Syncing_Then_RejectsLock
  Given_NameWithSlash_When_Syncing_Then_RejectsLock
  Given_RepositoryWithExtraSegment_When_Syncing_Then_RejectsLock
  Given_TagWithShellCharacters_When_Syncing_Then_RejectsLock
  Given_MissingLockFile_When_Syncing_Then_Fails
  Given_NonObjectLockEntry_When_Syncing_Then_RejectsLock
  Given_UnknownOption_When_Running_Then_PrintsUsage
  Given_EmptySkillsDirectory_When_Syncing_Then_RecreatesCommittedFiles
  Given_SyncedSkill_When_Inspecting_Then_UpstreamNoticeRecordsPinAndLicense
  Given_InvalidKind_When_Syncing_Then_RejectsLock
  Given_EntryWithTagAndRef_When_Syncing_Then_RejectsLock
  Given_EntryWithoutTagOrRef_When_Syncing_Then_RejectsLock
  Given_RefWithShellCharacters_When_Syncing_Then_RejectsLock
  Given_ShaNotReachableFromRef_When_Syncing_Then_RefusesToReplace
  Given_PluginEntry_When_Syncing_Then_VendorsPluginAndGeneratesCopies
  Given_SyncedPlugin_When_Checking_Then_Succeeds
  Given_SyncedPlugin_When_Inspecting_Then_UpstreamNoticeRecordsRefShaLicenseAndCopies
  Given_ModifiedPluginFile_When_Checking_Then_ReportsDrift
  Given_ModifiedGeneratedAgent_When_Checking_Then_ReportsDrift
  Given_MissingGeneratedAgent_When_Checking_Then_ReportsDrift
  Given_ModifiedGeneratedSkill_When_Checking_Then_ReportsDrift
  Given_PluginNotInLock_When_Checking_Then_ReportsOrphan
  Given_HandWrittenAgentWithSameName_When_Syncing_Then_RefusesToOverwrite
  Given_HandWrittenSkillWithSameName_When_Syncing_Then_RefusesToOverwrite
  Given_CopyNoLongerUpstream_When_Syncing_Then_RemovesStaleCopies
  Given_AgentEntry_When_Syncing_Then_VendorsAgentFileWithoutGeneratedCopy
  Given_SyncedAgent_When_Inspecting_Then_UpstreamNoticeRecordsRefShaAndLicense
  Given_SyncedAgent_When_Checking_Then_Succeeds
  Given_ModifiedVendoredAgent_When_Checking_Then_ReportsDrift
  Given_AgentNotInLock_When_Checking_Then_ReportsOrphan
  Given_AgentPathNotAgentFile_When_Syncing_Then_RejectsLock
  Given_AgentNameNotMatchingUpstream_When_Syncing_Then_RefusesToVendor
)

if [[ $# -gt 0 ]]; then
  tests=("$@")
fi

for t in "${tests[@]}"; do
  run_test "$t"
done

echo
echo "$passed passed, $failed failed"
[[ "$failed" -eq 0 ]]
