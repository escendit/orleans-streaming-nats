#!/usr/bin/env bash
# Tests for scripts/check-commit-message.sh.
#
# Ported from escendit/platform (scripts/tests/check-commit-message.test.sh @
# 85096da). Scopes are free-form here, so the scope list tests are replaced by
# scope format tests.
#
# The checker is pure text processing: no network, no git repository, and the
# working tree is never modified. Message files are written to a temporary
# directory that is removed on exit.
#
# Usage: scripts/tests/check-commit-message.test.sh
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
CHECK="$REPO_ROOT/scripts/check-commit-message.sh"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

passed=0
failed=0
OUT=""
STATUS=0

# Runs the checker with the given arguments; captures output and status.
run_check() {
  STATUS=0
  OUT="$("$CHECK" "$@" 2>&1)" || STATUS=$?
}

# Writes stdin to a fresh message file and prints its path.
message_file() {
  local file
  file="$(mktemp "$WORK/msg.XXXXXX")"
  cat > "$file"
  echo "$file"
}

# Checks a single header the way a PR title is checked.
run_title() {
  run_check --title "$1"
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

expect_no_output() {
  if grep -qF -- "$1" <<< "$OUT"; then
    fail "expected output not to contain: $1"
  fi
}

run_test() {
  local name="$1" rc=0
  # Not inside an `if`: errexit is ignored in conditions, and the first failed
  # assertion must stop the test.
  set +e
  ( set -e; "$name" )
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

# --- Valid headers -----------------------------------------------------------

Given_TypeAndSummary_When_Checking_Then_Succeeds() {
  run_title "feat: add subject builder"
  expect_status 0
}

Given_TypeScopeAndSummary_When_Checking_Then_Succeeds() {
  run_title "feat(streaming): add JetStream queue adapter"
  expect_status 0
}

Given_BreakingChangeMarker_When_Checking_Then_Succeeds() {
  run_title "fix(subjects)!: use CloudEvents id as Nats-Msg-Id"
  expect_status 0
}

Given_BreakingChangeMarkerWithoutScope_When_Checking_Then_Succeeds() {
  run_title "refactor!: drop the legacy envelope"
  expect_status 0
}

Given_EveryAllowedType_When_Checking_Then_Succeeds() {
  local type
  for type in feat fix refactor perf style test docs build ci chore revert; do
    run_title "$type: change something"
    expect_status 0
  done
}

Given_HeaderOfExactly72Characters_When_Checking_Then_Succeeds() {
  local header="docs: "
  while [[ "${#header}" -lt 72 ]]; do header+="x"; done
  run_title "$header"
  expect_status 0
}

Given_MessageFileWithBodyFootersAndComments_When_Checking_Then_ChecksOnlyTheHeader() {
  local file
  file="$(message_file <<'EOF'
# Please enter the commit message for your changes.

chore(deps): bump NATS.Net to 2.6.0

The new client fixes a reconnect race. Body lines can be Anything.

Refs #14
Co-Authored-By: Someone <someone@example.com>
# On branch feature/x
# ------------------------ >8 ------------------------
# Do not modify or remove the line above.
diff --git a/README.md b/README.md
EOF
)"
  run_check "$file"
  expect_status 0
}

# --- Scopes (free-form, one lower-case kebab-case scope) ---------------------

Given_ArbitraryLowerCaseScope_When_Checking_Then_Succeeds() {
  local scope
  for scope in billing streaming subject-builder deps deps-dev nats2 a; do
    run_title "feat($scope): change something"
    expect_status 0
  done
}

Given_EmptyScope_When_Checking_Then_Fails() {
  run_title "feat(): add subject builder"
  expect_status 1
  expect_output "empty scope"
}

Given_UpperCaseScope_When_Checking_Then_Fails() {
  local scope
  for scope in Streaming NuGet DEPS; do
    run_title "feat($scope): change something"
    expect_status 1
    expect_output "invalid scope '$scope'"
  done
}

Given_MultipleScopes_When_Checking_Then_Fails() {
  local scope
  for scope in "a,b" "a, b" "a b" "a/b" "a.b" "a_b"; do
    run_title "feat($scope): change something"
    expect_status 1
    expect_output "invalid scope '$scope'"
  done
}

Given_ScopeWithLeadingOrTrailingOrDoubleHyphen_When_Checking_Then_Fails() {
  local scope
  for scope in "-x" "x-" "a--b"; do
    run_title "feat($scope): change something"
    expect_status 1
    expect_output "invalid scope '$scope'"
  done
}

Given_ScopeStartingWithDigit_When_Checking_Then_Fails() {
  run_title "feat(2fa): change something"
  expect_status 1
  expect_output "invalid scope '2fa'"
}

Given_ScopeWithSurroundingWhitespace_When_Checking_Then_Fails() {
  local scope
  for scope in " deps" "deps "; do
    run_title "feat($scope): change something"
    expect_status 1
    expect_output "invalid scope"
  done
}

Given_NonAsciiLowerCaseScope_When_Checking_Then_Fails() {
  local scope
  for scope in "é" "straße"; do
    run_title "feat($scope): change something"
    expect_status 1
    expect_output "invalid scope '$scope'"
  done
}

Given_NestedParentheses_When_Checking_Then_Fails() {
  run_title "feat((x)): change something"
  expect_status 1
}

Given_InvalidScope_When_Checking_Then_ExplainsTheScopeFormat() {
  run_title "feat(Streaming): change something"
  expect_status 1
  expect_output "lower-case"
}

# --- Invalid headers ---------------------------------------------------------

Given_HeaderWithoutType_When_Checking_Then_Fails() {
  run_title "Add subject builder"
  expect_status 1
  expect_output "not a Conventional Commits header"
}

Given_UnknownType_When_Checking_Then_FailsAndListsAllowedTypes() {
  run_title "feature: add subject builder"
  expect_status 1
  expect_output "unknown type 'feature'"
  expect_output "feat, fix, refactor"
}

Given_UppercaseType_When_Checking_Then_Fails() {
  run_title "Feat: add subject builder"
  expect_status 1
  expect_output "unknown type 'Feat'"
}

Given_LegacyReviewAndQaPrefixes_When_Checking_Then_Fail() {
  local type
  for type in review qa; do
    run_title "$type: spell out the non-breaking space"
    expect_status 1
    expect_output "unknown type '$type'"
  done
}

Given_SummaryStartingUppercase_When_Checking_Then_Fails() {
  run_title "feat: Add subject builder"
  expect_status 1
  expect_output "must start with a lower-case letter"
}

Given_SummaryWithTrailingPeriod_When_Checking_Then_Fails() {
  run_title "feat: add subject builder."
  expect_status 1
  expect_output "must not end with a period"
}

Given_NoSpaceAfterColon_When_Checking_Then_Fails() {
  run_title "feat:add subject builder"
  expect_status 1
  expect_output "not a Conventional Commits header"
}

Given_TwoSpacesAfterColon_When_Checking_Then_Fails() {
  run_title "feat:  add subject builder"
  expect_status 1
  expect_output "must start with a lower-case letter"
}

Given_TrailingWhitespace_When_Checking_Then_Fails() {
  run_title "feat: add subject builder "
  expect_status 1
  expect_output "trailing whitespace"
}

Given_EmptySummary_When_Checking_Then_Fails() {
  run_title "feat: "
  expect_status 1
}

Given_HeaderOf73Characters_When_Checking_Then_Fails() {
  local header="docs: "
  while [[ "${#header}" -lt 73 ]]; do header+="x"; done
  run_title "$header"
  expect_status 1
  expect_output "73 characters"
}

Given_EmptyTitle_When_Checking_Then_Fails() {
  run_title ""
  expect_status 1
  expect_output "empty"
}

Given_MessageFileWithOnlyComments_When_Checking_Then_Fails() {
  local file
  file="$(message_file <<'EOF'
# Please enter the commit message for your changes.

# On branch feature/x
EOF
)"
  run_check "$file"
  expect_status 1
  expect_output "empty"
}

Given_GitDefaultRevertMessage_When_Checking_Then_Fails() {
  run_title 'Revert "feat: add subject builder"'
  expect_status 1
}

# --- Autosquash commits ------------------------------------------------------

Given_FixupCommit_When_CheckingLocally_Then_Succeeds() {
  local file
  file="$(message_file <<< "fixup! feat: add subject builder")"
  run_check "$file"
  expect_status 0
}

Given_FixupCommit_When_CheckingStrictly_Then_Fails() {
  local file
  file="$(message_file <<< "fixup! feat: add subject builder")"
  run_check --strict "$file"
  expect_status 1
  expect_output "autosquash"
}

Given_SquashAndAmendCommits_When_CheckingStrictly_Then_Fails() {
  local prefix
  for prefix in "squash!" "amend!"; do
    run_check --strict --title "$prefix feat: add subject builder"
    expect_status 1
    expect_output "autosquash"
  done
}

Given_ValidHeader_When_CheckingStrictly_Then_Succeeds() {
  run_check --strict --title "ci: check pull request titles"
  expect_status 0
}

# --- --no-length-limit (CI passes it only for Renovate) ----------------------

# Renovate titles that are valid Conventional Commits but longer than 72.
RENOVATE_TITLE="chore(deps): update dependency microsoft.extensions.ai.abstractions to v9.10.0"
RENOVATE_DIGEST_TITLE="chore(deps): update mcr.microsoft.com/dotnet/aspnet:9.0 docker digest to 1a2b3c4"
# The shape Renovate builds from a groupName in the escendit/.github preset.
RENOVATE_GROUP_TITLE="chore(deps): update NuGet: Microsoft.Extensions update to v10.1.0 (minor)"

Given_HeaderOver72Characters_When_CheckingWithNoLengthLimit_Then_Succeeds() {
  run_check --strict --no-length-limit --title "$RENOVATE_TITLE"
  expect_status 0
}

Given_RenovateDigestTitle_When_CheckingWithNoLengthLimit_Then_Succeeds() {
  run_check --strict --no-length-limit --title "$RENOVATE_DIGEST_TITLE"
  expect_status 0
}

Given_OrgPresetGroupTitle_When_CheckingWithNoLengthLimit_Then_Succeeds() {
  [[ "${#RENOVATE_GROUP_TITLE}" -gt 72 ]] || fail "the group title is not over 72 characters"
  run_check --strict --no-length-limit --title "$RENOVATE_GROUP_TITLE"
  expect_status 0
}

Given_HeaderOver72Characters_When_CheckingWithoutNoLengthLimit_Then_Fails() {
  run_check --strict --title "$RENOVATE_TITLE"
  expect_status 1
  expect_output "${#RENOVATE_TITLE} characters"
}

Given_InvalidLongHeader_When_CheckingWithNoLengthLimit_Then_StillFails() {
  local tail="update dependency microsoft.extensions.ai.abstractions to v9.10.0"
  local headers=(
    "feature(deps): $tail"
    "chore(NuGet): $tail"
    "chore(deps): Update dependency microsoft.extensions.ai.abstractions to v9.10.0"
    "chore(deps): $tail."
    "chore(deps): $tail "
    "chore(deps) $tail"
  )
  local reasons=(
    "unknown type"
    "invalid scope"
    "lower-case"
    "period"
    "trailing whitespace"
    "not a Conventional Commits header"
  )
  local i
  for i in "${!headers[@]}"; do
    [[ "${#headers[$i]}" -gt 72 ]] || fail "test header $i is not over 72 characters"
    run_check --strict --no-length-limit --title "${headers[$i]}"
    expect_status 1
    expect_output "${reasons[$i]}"
  done
}

Given_FixupCommit_When_CheckingStrictlyWithNoLengthLimit_Then_Fails() {
  run_check --strict --no-length-limit --title "fixup! $RENOVATE_TITLE"
  expect_status 1
  expect_output "autosquash"
}

Given_MessageFileWithLongHeader_When_CheckingWithNoLengthLimit_Then_Succeeds() {
  local file
  file="$(message_file <<EOF
$RENOVATE_TITLE

This PR contains the following updates.
EOF
)"
  run_check --strict --no-length-limit "$file"
  expect_status 0
}

Given_NoLengthLimitBeforeStrict_When_Checking_Then_Succeeds() {
  run_check --no-length-limit --strict --title "$RENOVATE_TITLE"
  expect_status 0
}

# --- Usage -------------------------------------------------------------------

Given_NoArguments_When_Running_Then_PrintsUsage() {
  run_check
  expect_status 2
  expect_output "Usage:"
}

Given_UnknownOption_When_Running_Then_PrintsUsage() {
  run_check --bogus
  expect_status 2
  expect_output "Usage:"
}

Given_TitleWithoutValue_When_Running_Then_PrintsUsage() {
  run_check --title
  expect_status 2
  expect_output "Usage:"
}

Given_MissingMessageFile_When_Running_Then_FailsWithUsageError() {
  run_check "$WORK/does-not-exist"
  expect_status 2
  expect_output "not found"
}

Given_ListOption_When_Running_Then_PrintsOnlyTypes() {
  run_check --list
  expect_status 0
  expect_output "type feat"
  expect_output "type revert"
  expect_no_output "scope"
}

# --- Drift guard -------------------------------------------------------------

# Prints the first-column backticked values of the Markdown table whose header
# row starts with "| $1 |" inside AGENTS.md -> "Git & PR workflow". Tables may
# be indented under a list item.
agents_table_values() {
  awk -v header="| $1 |" '
    /^## / { in_section = ($0 == "## Git & PR workflow") }
    !in_section { next }
    { line = $0; sub(/^[ \t]+/, "", line) }
    index(line, header) == 1 { in_table = 1; next }
    in_table && line !~ /^\|/ { in_table = 0 }
    in_table && match(line, /^\| `[^`]+`/) { print substr(line, 4, RLENGTH - 4) }
  ' "$REPO_ROOT/AGENTS.md"
}

Given_AgentsMd_When_ListingTypes_Then_MatchesTheChecker() {
  local documented checked
  documented="$(agents_table_values Type)"
  run_check --list
  expect_status 0
  checked="$(sed -n 's/^type //p' <<< "$OUT")"
  [[ -n "$documented" ]] || fail "no type table found in AGENTS.md -> Git & PR workflow"
  [[ "$documented" == "$checked" ]] \
    || fail "AGENTS.md types [${documented//$'\n'/ }] differ from the checker [${checked//$'\n'/ }]"
}

tests=(
  Given_TypeAndSummary_When_Checking_Then_Succeeds
  Given_TypeScopeAndSummary_When_Checking_Then_Succeeds
  Given_BreakingChangeMarker_When_Checking_Then_Succeeds
  Given_BreakingChangeMarkerWithoutScope_When_Checking_Then_Succeeds
  Given_EveryAllowedType_When_Checking_Then_Succeeds
  Given_HeaderOfExactly72Characters_When_Checking_Then_Succeeds
  Given_MessageFileWithBodyFootersAndComments_When_Checking_Then_ChecksOnlyTheHeader
  Given_ArbitraryLowerCaseScope_When_Checking_Then_Succeeds
  Given_EmptyScope_When_Checking_Then_Fails
  Given_UpperCaseScope_When_Checking_Then_Fails
  Given_MultipleScopes_When_Checking_Then_Fails
  Given_ScopeWithLeadingOrTrailingOrDoubleHyphen_When_Checking_Then_Fails
  Given_ScopeStartingWithDigit_When_Checking_Then_Fails
  Given_ScopeWithSurroundingWhitespace_When_Checking_Then_Fails
  Given_NonAsciiLowerCaseScope_When_Checking_Then_Fails
  Given_NestedParentheses_When_Checking_Then_Fails
  Given_InvalidScope_When_Checking_Then_ExplainsTheScopeFormat
  Given_HeaderWithoutType_When_Checking_Then_Fails
  Given_UnknownType_When_Checking_Then_FailsAndListsAllowedTypes
  Given_UppercaseType_When_Checking_Then_Fails
  Given_LegacyReviewAndQaPrefixes_When_Checking_Then_Fail
  Given_SummaryStartingUppercase_When_Checking_Then_Fails
  Given_SummaryWithTrailingPeriod_When_Checking_Then_Fails
  Given_NoSpaceAfterColon_When_Checking_Then_Fails
  Given_TwoSpacesAfterColon_When_Checking_Then_Fails
  Given_TrailingWhitespace_When_Checking_Then_Fails
  Given_EmptySummary_When_Checking_Then_Fails
  Given_HeaderOf73Characters_When_Checking_Then_Fails
  Given_EmptyTitle_When_Checking_Then_Fails
  Given_MessageFileWithOnlyComments_When_Checking_Then_Fails
  Given_GitDefaultRevertMessage_When_Checking_Then_Fails
  Given_FixupCommit_When_CheckingLocally_Then_Succeeds
  Given_FixupCommit_When_CheckingStrictly_Then_Fails
  Given_SquashAndAmendCommits_When_CheckingStrictly_Then_Fails
  Given_ValidHeader_When_CheckingStrictly_Then_Succeeds
  Given_HeaderOver72Characters_When_CheckingWithNoLengthLimit_Then_Succeeds
  Given_RenovateDigestTitle_When_CheckingWithNoLengthLimit_Then_Succeeds
  Given_OrgPresetGroupTitle_When_CheckingWithNoLengthLimit_Then_Succeeds
  Given_HeaderOver72Characters_When_CheckingWithoutNoLengthLimit_Then_Fails
  Given_InvalidLongHeader_When_CheckingWithNoLengthLimit_Then_StillFails
  Given_FixupCommit_When_CheckingStrictlyWithNoLengthLimit_Then_Fails
  Given_MessageFileWithLongHeader_When_CheckingWithNoLengthLimit_Then_Succeeds
  Given_NoLengthLimitBeforeStrict_When_Checking_Then_Succeeds
  Given_NoArguments_When_Running_Then_PrintsUsage
  Given_UnknownOption_When_Running_Then_PrintsUsage
  Given_TitleWithoutValue_When_Running_Then_PrintsUsage
  Given_MissingMessageFile_When_Running_Then_FailsWithUsageError
  Given_ListOption_When_Running_Then_PrintsOnlyTypes
  Given_AgentsMd_When_ListingTypes_Then_MatchesTheChecker
)

for t in "${tests[@]}"; do
  run_test "$t"
done

echo
echo "$passed passed, $failed failed"
[[ "$failed" -eq 0 ]]
