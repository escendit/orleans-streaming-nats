#!/usr/bin/env bash
# Tests for scripts/check-skill-overlays.sh.
#
# Each test copies .agents/ and scripts/ into a fresh temporary root and runs the
# copied script there, so the working tree is never modified. No network access.
#
# Ported from escendit/platform (scripts/tests/check-skill-overlays.test.sh @ 85096da),
# unchanged apart from this note.
#
# Usage: scripts/tests/check-skill-overlays.test.sh [test-name...]
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

passed=0
failed=0
ROOT=""
OUT=""
STATUS=0
OVERLAYS=".agents/skill-overlays/dotnet-test"

# Creates a fresh copy of the repository's .agents/ and scripts/ in $ROOT.
setup() {
  ROOT="$(mktemp -d "$WORK/root.XXXXXX")"
  cp -R "$REPO_ROOT/.agents" "$ROOT/.agents"
  cp -R "$REPO_ROOT/scripts" "$ROOT/scripts"
}

# Runs the copied checker with the given arguments; captures output and status.
run_check() {
  STATUS=0
  OUT="$("$ROOT/scripts/check-skill-overlays.sh" "$@" 2>&1)" || STATUS=$?
}

# Replaces line $2 of overlay $1 (relative to the overlay directory) with $3.
replace_line() {
  local file="$ROOT/$OVERLAYS/$1" pattern="$2" replacement="$3"
  grep -q -- "$pattern" "$file" || fail "pattern '$pattern' not found in $1"
  sed "s|^$pattern.*|$replacement|" "$file" > "$file.tmp"
  mv "$file.tmp" "$file"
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
  ( set -e; setup; "$name" )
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

Given_CommittedOverlays_When_Checking_Then_Succeeds() {
  run_check
  expect_status 0
  expect_output "ok: $OVERLAYS/run-tests.md binds dotnet-test/run-tests"
  expect_output "ok: $OVERLAYS/scaffold-dotnet-test-project.md binds dotnet-test/scaffold-dotnet-test-project"
}

Given_StaleBindingRevision_When_Checking_Then_ReportsMismatch() {
  replace_line run-tests.md 'binding-revision:' 'binding-revision: "0"'
  run_check
  expect_status 1
  expect_output "binding-revision mismatch"
}

Given_CoreForAnotherSkill_When_Checking_Then_ReportsMismatch() {
  replace_line run-tests.md 'core:' 'core: dotnet-test/filter-syntax'
  run_check
  expect_status 1
  expect_output "core is 'dotnet-test/filter-syntax', expected 'dotnet-test/run-tests'"
}

Given_UnsupportedMode_When_Checking_Then_ReportsMode() {
  replace_line run-tests.md 'mode:' 'mode: replace'
  run_check
  expect_status 1
  expect_output "mode is 'replace', expected 'extend'"
}

Given_MissingFrontmatterField_When_Checking_Then_ReportsMissingField() {
  replace_line run-tests.md 'mode:' ''
  run_check
  expect_status 1
  expect_output "mode is '', expected 'extend'"
}

Given_OverlayForUnknownSkill_When_Checking_Then_ReportsUnknownSkill() {
  cp "$ROOT/$OVERLAYS/run-tests.md" "$ROOT/$OVERLAYS/no-such-skill.md"
  run_check
  expect_status 1
  expect_output "no-such-skill.md: dotnet-test has no skill no-such-skill"
}

Given_SkillWithoutOverlaySupport_When_Checking_Then_ReportsNoBinding() {
  sed 's|^core:.*|core: dotnet-test/filter-syntax|' "$ROOT/$OVERLAYS/run-tests.md" \
    > "$ROOT/$OVERLAYS/filter-syntax.md"
  run_check
  expect_status 1
  expect_output "filter-syntax.md: skill dotnet-test/filter-syntax doesn't support overlays"
}

Given_OverlayForUnknownPlugin_When_Checking_Then_ReportsUnknownPlugin() {
  mkdir -p "$ROOT/.agents/skill-overlays/no-such-plugin"
  cp "$ROOT/$OVERLAYS/run-tests.md" "$ROOT/.agents/skill-overlays/no-such-plugin/run-tests.md"
  run_check
  expect_status 1
  expect_output "no-such-plugin/run-tests.md: no vendored plugin no-such-plugin"
}

Given_UnknownOption_When_Running_Then_PrintsUsage() {
  run_check --bogus
  expect_status 2
  expect_output "Usage:"
}

Given_OverlayOutsidePluginDirectory_When_Checking_Then_ReportsMisplacedFile() {
  cp "$ROOT/$OVERLAYS/run-tests.md" "$ROOT/.agents/skill-overlays/run-tests.md"
  run_check
  expect_status 1
  expect_output ".agents/skill-overlays/run-tests.md: not an overlay path"
}

Given_OverlayInNestedDirectory_When_Checking_Then_ReportsMisplacedFile() {
  mkdir -p "$ROOT/$OVERLAYS/nested"
  cp "$ROOT/$OVERLAYS/run-tests.md" "$ROOT/$OVERLAYS/nested/run-tests.md"
  run_check
  expect_status 1
  expect_output "$OVERLAYS/nested/run-tests.md: not an overlay path"
}

Given_OverlayWithWrongExtension_When_Checking_Then_ReportsMisplacedFile() {
  mv "$ROOT/$OVERLAYS/run-tests.md" "$ROOT/$OVERLAYS/run-tests.MD"
  run_check
  expect_status 1
  expect_output "$OVERLAYS/run-tests.MD: not an overlay path"
}

tests=(
  Given_CommittedOverlays_When_Checking_Then_Succeeds
  Given_StaleBindingRevision_When_Checking_Then_ReportsMismatch
  Given_CoreForAnotherSkill_When_Checking_Then_ReportsMismatch
  Given_UnsupportedMode_When_Checking_Then_ReportsMode
  Given_MissingFrontmatterField_When_Checking_Then_ReportsMissingField
  Given_OverlayForUnknownSkill_When_Checking_Then_ReportsUnknownSkill
  Given_SkillWithoutOverlaySupport_When_Checking_Then_ReportsNoBinding
  Given_OverlayForUnknownPlugin_When_Checking_Then_ReportsUnknownPlugin
  Given_UnknownOption_When_Running_Then_PrintsUsage
  Given_OverlayOutsidePluginDirectory_When_Checking_Then_ReportsMisplacedFile
  Given_OverlayInNestedDirectory_When_Checking_Then_ReportsMisplacedFile
  Given_OverlayWithWrongExtension_When_Checking_Then_ReportsMisplacedFile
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
