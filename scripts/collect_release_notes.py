#!/usr/bin/env python3

# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Collect or validate PR release notes for `CHANGES.md`.

In collection mode (default), walks git ancestry (`<from-tag>..<to-ref>`),
extracts PR numbers from squash-merge commit subjects (falling back to GitHub's
`/commits/<sha>/pulls` API), fetches each PR's `release-note` block via the
`gh` CLI, normalizes formatting, and appends new bullets under `## Next` in
`CHANGES.md` without overwriting existing entries.

In validation mode (`--check`), validates a PR description (or JSON metadata
payload with `--json-input`) from stdin and prints a JSON result to stdout.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass, field
import json
from pathlib import Path
import re
import subprocess
import sys
from typing import Protocol, Sequence

DEFAULT_REPO = "GoogleCloudDataproc/spark-bigquery-connector"

_FENCE_OPEN_RE = re.compile(r"^ {0,3}(`{3,}|~{3,})(.*)$")
_FENCE_CLOSE_RE = re.compile(r"^ {0,3}(`{3,}|~{3,})[ \t]*$")
_PR_SUBJECT_RE = re.compile(r"\(#(\d+)\)\s*$")
_RELEASE_BOOKKEEPING_RE = re.compile(
    r"^(?:Release \S+\.?|Development commit after release \S+\.?)$"
)
_BULLET_LINE_RE = re.compile(r"^(\s*)([-*+])\s+(.*)$")
_LEADING_BULLET_PREFIX_RE = re.compile(r"^[-*+](?:\s+(.*)|)$")
_NONE_WITH_HYPHEN_RE = re.compile(r"^NONE\s*-\s*(.*)$", re.IGNORECASE)
_NONE_WITHOUT_HYPHEN_CI_RE = re.compile(r"^NONE(?:\s*[:–—.]|\s*$)", re.IGNORECASE)
_NONE_ALLCAPS_SPACE_RE = re.compile(r"^NONE\s+\S")
_PLACEHOLDER_ANGLE_RE = re.compile(r"^<[^>]+>$")
_PLACEHOLDER_TODO_RE = re.compile(r"^(?:TODO|TBD)(?:\b|$)", re.IGNORECASE)
_DEPENDABOT_TITLE_RE = re.compile(
    r"^(?:[a-z]+(?:\([^)]+\))?:\s*)?bump\s+(\S+)\s+from\s+\S+\s+to\s+(\S+?)"
    r"(?:\s+in\s+\S+)?\s*$",
    re.IGNORECASE,
)
_TOP_LEVEL_BULLET_RE = re.compile(r"^[-*]\s")
_EXISTING_PAREN_PR_RE = re.compile(r"\(#(\d+)\)\.?\s*$")
_EXISTING_LEGACY_PR_RE = re.compile(r"^[-*]\s+PR\s+#(\d+)\b")
_HEADING_DOUBLE_HASH_RE = re.compile(r"^\s*##(?:\s|$)")

_DEPENDABOT_LOGINS = frozenset(
    {"dependabot[bot]", "app/dependabot", "dependabot"}
)
_EXEMPT_BOT_LOGINS = _DEPENDABOT_LOGINS | frozenset(
    {"renovate[bot]", "app/renovate"}
)
_RELEASE_AUTOMATION_LOGINS = frozenset({"dataproc-robot"})
_EXEMPT_LABELS = frozenset({"release"})
_KNOWN_BOT_LOGINS = _RELEASE_AUTOMATION_LOGINS | frozenset(
    {"renovate[bot]", "app/renovate"}
)


class PullRequestNotFoundError(Exception):
  """Raised when a GitHub number does not resolve to a pull request."""


@dataclass(frozen=True)
class Commit:
  sha: str
  subject: str


@dataclass(frozen=True)
class PullRequest:
  number: int
  title: str
  body: str
  author: str
  is_bot: bool = False
  labels: tuple[str, ...] = ()
  head_ref: str = ""
  is_cross_repository: bool = True


@dataclass
class CollectionResult:
  from_tag: str
  to_ref: str
  commits_scanned: int = 0
  added_entries: list[tuple[int, str]] = field(default_factory=list)
  skipped_existing_prs: list[int] = field(default_factory=list)
  none_prs: list[tuple[int, str, str]] = field(default_factory=list)
  unparsed_bot_prs: list[tuple[int, str, str]] = field(default_factory=list)
  missing_note_prs: list[tuple[int, str, str]] = field(default_factory=list)
  unmatched_commits: list[Commit] = field(default_factory=list)


class GitHubClient(Protocol):

  def get_commit_pulls(self, sha: str) -> list[int]:
    ...

  def get_pull_request(self, number: int) -> PullRequest:
    ...


class GhCliClient:
  """Fetches PR and commit metadata using the `gh` CLI."""

  def __init__(self, repo: str) -> None:
    self._repo = repo

  def get_commit_pulls(self, sha: str) -> list[int]:
    result = subprocess.run(
        ["gh", "api", f"repos/{self._repo}/commits/{sha}/pulls"],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
      stderr = result.stderr.strip()
      if "HTTP 404" in stderr or "HTTP 422" in stderr:
        return []
      raise RuntimeError(
          f"gh api failed for commit {sha}: {stderr or result.stdout.strip()}"
      )
    payload = json.loads(result.stdout)
    if not isinstance(payload, list):
      return []
    return [
        int(pr["number"])
        for pr in payload
        if isinstance(pr, dict) and "number" in pr and pr.get("merged_at")
    ]

  def get_pull_request(self, number: int) -> PullRequest:
    result = subprocess.run(
        [
            "gh",
            "pr",
            "view",
            str(number),
            "--repo",
            self._repo,
            "--json",
            "number,title,body,author,labels,headRefName,isCrossRepository",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
      stderr = result.stderr.strip()
      if "Could not resolve to a PullRequest" in stderr:
        raise PullRequestNotFoundError(
            f"PR #{number} not found: {stderr}"
        )
      raise RuntimeError(
          f"gh pr view failed for PR #{number}: "
          f"{stderr or result.stdout.strip()}"
      )
    data = json.loads(result.stdout)
    author_obj = data.get("author") or {}
    author_login = str(author_obj.get("login") or "")
    is_bot = bool(author_obj.get("is_bot"))
    labels = tuple(
        str(label.get("name") or "")
        for label in (data.get("labels") or [])
        if isinstance(label, dict) and label.get("name")
    )
    is_cross_repo = data.get("isCrossRepository")
    return PullRequest(
        number=int(data["number"]),
        title=str(data.get("title") or ""),
        body=str(data.get("body") or ""),
        author=author_login,
        is_bot=is_bot,
        labels=labels,
        head_ref=str(data.get("headRefName") or ""),
        is_cross_repository=True if is_cross_repo is None else bool(is_cross_repo),
    )


def extract_pr_number_from_subject(subject: str) -> int | None:
  match = _PR_SUBJECT_RE.search(subject.strip())
  if not match:
    return None
  return int(match.group(1))


def is_release_bookkeeping_commit(subject: str) -> bool:
  return bool(_RELEASE_BOOKKEEPING_RE.match(subject.strip()))


def get_release_exemption_reason(
    author: str,
    head_ref: str,
    is_cross_repository: bool,
    labels: Sequence[str],
) -> str | None:
  """Returns an exemption reason for release-automation or release-prep PRs."""
  login = author.strip().lower()
  if login in _RELEASE_AUTOMATION_LOGINS:
    return f"automated release author ({login})"
  if not is_cross_repository and head_ref.startswith("release-"):
    return f"release branch ({head_ref})"
  if any(label.strip().lower() in _EXEMPT_LABELS for label in labels):
    return "release label"
  return None


def get_check_exemption_reason(
    author: str,
    head_ref: str,
    is_cross_repository: bool,
    labels: Sequence[str],
) -> str | None:
  """Returns an exemption reason for the PR check workflow, or None."""
  login = author.strip().lower()
  if login in _EXEMPT_BOT_LOGINS:
    return f"automated dependency bot ({login})"
  return get_release_exemption_reason(
      author=author,
      head_ref=head_ref,
      is_cross_repository=is_cross_repository,
      labels=labels,
  )


def _is_closing_fence(line: str, fence_char: str, fence_len: int) -> bool:
  match = _FENCE_CLOSE_RE.match(line)
  if not match:
    return False
  fence = match.group(1)
  return fence[0] == fence_char and len(fence) >= fence_len


def extract_release_note_blocks(body: str) -> tuple[list[list[str]], bool]:
  """Extracts top-level fenced `release-note` blocks from Markdown text."""
  normalized = (body or "").replace("\r\n", "\n").replace("\r", "\n")
  blocks: list[list[str]] = []
  in_fence = False
  fence_char = ""
  fence_len = 0
  in_release_note = False
  current_block: list[str] = []

  for line in normalized.split("\n"):
    if not in_fence:
      open_match = _FENCE_OPEN_RE.match(line)
      if open_match:
        fence = open_match.group(1)
        candidate_char = fence[0]
        # CommonMark §4.5: backtick fence info strings cannot contain backticks.
        if candidate_char == "`" and "`" in open_match.group(2):
          continue
        fence_char = candidate_char
        fence_len = len(fence)
        info = open_match.group(2).strip().lower()
        in_fence = True
        in_release_note = info == "release-note"
        current_block = []
    else:
      if _is_closing_fence(line, fence_char, fence_len):
        if in_release_note:
          blocks.append(current_block)
        in_fence = False
        in_release_note = False
        current_block = []
      elif in_release_note:
        current_block.append(line)

  return blocks, (in_fence and in_release_note)


def _analyze_release_note_block(
    body: str,
) -> tuple[str, list[str] | str, list[str]]:
  """Parses and validates a PR body's `release-note` block.

  Returns `(status, payload, errors)` where `errors` holds user-facing
  validation messages for the PR check workflow.
  """
  blocks, unclosed = extract_release_note_blocks(body)
  if unclosed:
    return (
        "invalid",
        "unclosed `release-note` block",
        [
            "Unclosed `release-note` code block. Close it with a matching ```"
            " fence."
        ],
    )
  if not blocks:
    return (
        "missing",
        "missing `release-note` block",
        ["Missing a fenced `release-note` block in the PR description."],
    )
  if len(blocks) > 1:
    return (
        "invalid",
        "multiple `release-note` blocks",
        [
            "Found multiple `release-note` blocks in the PR description."
            " Include only one."
        ],
    )

  lines = blocks[0]
  if any("<!--" in line or "-->" in line for line in lines):
    return (
        "invalid",
        "contains HTML comment or unmodified template placeholder",
        [
            "Remove the template placeholder or HTML comment from the"
            " `release-note` block and write a release note or"
            " `NONE - <reason>`."
        ],
    )
  if not lines or all(line.strip() == "" for line in lines):
    return (
        "invalid",
        "empty `release-note` block",
        [
            "The `release-note` block is empty. Write a 1–3 line user-facing"
            " summary or `NONE - <reason>`."
        ],
    )

  errors: list[str] = []
  short_reasons: list[str] = []

  if any(line.strip() == "" for line in lines):
    short_reasons.append("contains blank lines inside `release-note` block")
    errors.append(
        "Do not include blank lines inside the `release-note` block. Use"
        " indented `*` sub-bullets for multi-line notes."
    )
  if any("## " in line or _HEADING_DOUBLE_HASH_RE.match(line) for line in lines):
    short_reasons.append("contains `## ` inside `release-note` block")
    errors.append(
        "Do not include `## ` (such as Markdown headings) inside the"
        " `release-note` block (they break automated release-note extraction)."
    )

  first = lines[0].strip()
  bullet_prefix = _LEADING_BULLET_PREFIX_RE.match(first)
  if bullet_prefix:
    first = (bullet_prefix.group(1) or "").strip()
  if not first:
    short_reasons.append("empty first line in `release-note` block")
    errors.append(
        "The `release-note` block must start with a user-facing summary or"
        " `NONE - <reason>`."
    )
    return ("invalid", short_reasons[0], errors)

  none_match = _NONE_WITH_HYPHEN_RE.match(first)
  if none_match:
    line1_reason = none_match.group(1).strip()
    reason_parts = [line1_reason]
    reason_parts.extend(line.strip() for line in lines[1:])
    reason = " ".join(part for part in reason_parts if part)
    if (
        not reason
        or _PLACEHOLDER_ANGLE_RE.match(line1_reason)
        or _PLACEHOLDER_ANGLE_RE.match(reason)
    ):
      short_reasons.append("`NONE -` missing a reason")
      errors.append(
          "Provide a brief reason after `NONE -` (for example, `NONE -"
          " test-only change`)."
      )
    if errors:
      return ("invalid", short_reasons[0], errors)
    return ("none", reason, [])

  if _NONE_WITHOUT_HYPHEN_CI_RE.match(first) or _NONE_ALLCAPS_SPACE_RE.match(first):
    short_reasons.append("bare `NONE` without `- <reason>`")
    errors.append(
        "Use `NONE - <reason>` with a hyphen and a brief reason (for example,"
        " `NONE - test-only change`)."
    )
  elif _PLACEHOLDER_ANGLE_RE.match(first) or _PLACEHOLDER_TODO_RE.match(first):
    short_reasons.append("unmodified template placeholder")
    errors.append(
        "Replace the template placeholder with a user-facing summary or `NONE -"
        " <reason>`."
    )

  if errors:
    return ("invalid", short_reasons[0], errors)
  return ("note", lines, [])


def parse_release_note_block(body: str) -> tuple[str, list[str] | str]:
  """Parses and validates the `release-note` block in a PR body.

  Returns a `(status, payload)` pair where `status` is one of:
    * `"note"`: `payload` is the list of non-empty lines in the block.
    * `"none"`: `payload` is the reason string from `NONE - <reason>`.
    * `"missing"`: `payload` is a short explanation.
    * `"invalid"`: `payload` is a short explanation.
  """
  status, payload, _ = _analyze_release_note_block(body)
  return (status, payload)


def check_pull_request(
    body: str,
    author: str = "",
    head_ref: str = "",
    is_cross_repository: bool = True,
    labels: Sequence[str] = (),
) -> dict[str, object]:
  """Validates a PR for the release-note check workflow."""
  exempt_reason = get_check_exemption_reason(
      author=author,
      head_ref=head_ref,
      is_cross_repository=is_cross_repository,
      labels=labels,
  )
  if exempt_reason is not None:
    return {"ok": True, "exempt_reason": exempt_reason, "errors": []}

  _, _, errors = _analyze_release_note_block(body)
  return {"ok": len(errors) == 0, "exempt_reason": None, "errors": errors}


def format_release_note_entry(lines: Sequence[str], pr_number: int) -> str:
  """Formats a parsed `release-note` block as a normalized `CHANGES.md` bullet.

  Appends `(#<pr_number>)` to line 1 (if not already present) and normalizes
  continuation lines and sub-bullets under the parent `*` bullet regardless of
  author spacing or `-`/`*`/`+` markers.
  """
  cleaned = [line.replace("\t", "  ").rstrip() for line in lines]
  if not cleaned:
    raise ValueError("Cannot format an empty release note.")

  first_line = cleaned[0].lstrip()
  first_bullet = _BULLET_LINE_RE.match(first_line)
  if first_bullet:
    first_line = first_bullet.group(3).strip()

  if not re.search(rf"\(#{pr_number}\)\.?\s*$", first_line):
    first_line = f"{first_line} (#{pr_number})"

  output = [f"* {first_line}"]

  indent_stack: list[int] = []
  current_sub_level: int | None = None

  for raw_line in cleaned[1:]:
    bullet_match = _BULLET_LINE_RE.match(raw_line)
    if bullet_match:
      indent = len(bullet_match.group(1))
      text = bullet_match.group(3).strip()
      while indent_stack and indent < indent_stack[-1]:
        indent_stack.pop()
      if not indent_stack or indent > indent_stack[-1]:
        indent_stack.append(indent)
      level = len(indent_stack) - 1
      current_sub_level = level
      output.append(f"{'  ' * (level + 1)}* {text}")
    else:
      text = raw_line.lstrip()
      if current_sub_level is None:
        output.append(f"  {text}")
      else:
        output.append(f"{'  ' * (current_sub_level + 2)}{text}")

  return "\n".join(output)


def is_dependabot_author(author: str) -> bool:
  return author.strip().lower() in _DEPENDABOT_LOGINS


def is_bot_pr(pr: PullRequest) -> bool:
  login = pr.author.strip().lower()
  return (
      pr.is_bot
      or login in _DEPENDABOT_LOGINS
      or login in _KNOWN_BOT_LOGINS
      or login.endswith("[bot]")
      or login.startswith("app/")
  )


def parse_dependabot_title(title: str) -> tuple[str, str] | None:
  match = _DEPENDABOT_TITLE_RE.match(title.strip())
  if not match:
    return None
  return (match.group(1), match.group(2))


def format_dependabot_entry(lib: str, version: str, pr_number: int) -> str:
  return f"* {lib} was upgraded to version {version} (#{pr_number})"


def _find_next_section_bounds(lines: list[str]) -> tuple[int, int]:
  """Returns `(header_idx, end_idx)` for `## Next` in `CHANGES.md` lines."""
  header_idx: int | None = None
  for idx, line in enumerate(lines):
    if line.strip() == "## Next":
      header_idx = idx
      break
  if header_idx is None:
    raise ValueError("CHANGES.md is missing a `## Next` section.")

  end_idx = len(lines)
  for idx in range(header_idx + 1, len(lines)):
    if lines[idx].startswith("## "):
      end_idx = idx
      break
  return header_idx, end_idx


def find_existing_next_pr_numbers(changes_text: str) -> set[int]:
  """Returns PR numbers already referenced under `## Next` in `CHANGES.md`."""
  lines = changes_text.replace("\r\n", "\n").replace("\r", "\n").split("\n")
  header_idx, end_idx = _find_next_section_bounds(lines)
  section_lines = lines[header_idx + 1 : end_idx]

  found: set[int] = set()
  for line in section_lines:
    if not _TOP_LEVEL_BULLET_RE.match(line):
      continue
    match = _EXISTING_PAREN_PR_RE.search(line)
    if match:
      found.add(int(match.group(1)))
    legacy_match = _EXISTING_LEGACY_PR_RE.match(line)
    if legacy_match:
      found.add(int(legacy_match.group(1)))
  return found


def append_entries_to_changes(
    changes_text: str, entries: Sequence[str]
) -> str:
  """Appends formatted bullets under `## Next` without overwriting existing ones."""
  if not entries:
    return changes_text

  normalized = changes_text.replace("\r\n", "\n").replace("\r", "\n")
  lines = normalized.split("\n")
  if lines and lines[-1] == "":
    lines.pop()

  header_idx, end_idx = _find_next_section_bounds(lines)
  existing_body = lines[header_idx + 1 : end_idx]

  # Preserve existing lines inside `## Next`, stripping only outer blanks
  # so new entries sit cleanly right below existing bullets.
  while existing_body and existing_body[-1].strip() == "":
    existing_body.pop()
  while existing_body and existing_body[0].strip() == "":
    existing_body.pop(0)

  new_entry_lines: list[str] = []
  for entry in entries:
    new_entry_lines.extend(line.rstrip() for line in entry.split("\n"))

  section_body = [""] + existing_body + new_entry_lines
  if end_idx < len(lines):
    section_body.append("")

  updated_lines = lines[: header_idx + 1] + section_body + lines[end_idx:]
  return "\n".join(updated_lines) + "\n"


def detect_previous_tag(to_ref: str, repo_dir: Path) -> str:
  result = subprocess.run(
      ["git", "-C", str(repo_dir), "describe", "--tags", "--abbrev=0", to_ref],
      capture_output=True,
      text=True,
      check=False,
  )
  if result.returncode != 0:
    raise RuntimeError(
        f"Could not detect previous tag from {to_ref}: {result.stderr.strip()}"
    )
  return result.stdout.strip()


def git_commits_in_range(
    from_tag: str, to_ref: str, repo_dir: Path
) -> list[Commit]:
  result = subprocess.run(
      [
          "git",
          "-C",
          str(repo_dir),
          "log",
          "--reverse",
          "--format=%H%x1f%s",
          f"{from_tag}..{to_ref}",
      ],
      capture_output=True,
      text=True,
      check=False,
  )
  if result.returncode != 0:
    raise RuntimeError(
        f"git log failed for range {from_tag}..{to_ref}: {result.stderr.strip()}"
    )
  commits: list[Commit] = []
  for line in result.stdout.splitlines():
    if not line:
      continue
    sha, _, subject = line.partition("\x1f")
    commits.append(Commit(sha=sha, subject=subject))
  return commits


def _classify_pull_request(pr: PullRequest, result: CollectionResult) -> None:
  status, payload = parse_release_note_block(pr.body)

  if status == "note":
    assert isinstance(payload, list)
    entry = format_release_note_entry(payload, pr.number)
    result.added_entries.append((pr.number, entry))
    return
  if status == "none":
    assert isinstance(payload, str)
    result.none_prs.append((pr.number, pr.title, payload))
    return
  if is_dependabot_author(pr.author):
    parsed = parse_dependabot_title(pr.title)
    if parsed is not None:
      lib, version = parsed
      entry = format_dependabot_entry(lib, version, pr.number)
      result.added_entries.append((pr.number, entry))
    else:
      result.unparsed_bot_prs.append((pr.number, pr.author, pr.title))
    return

  release_exempt = get_release_exemption_reason(
      author=pr.author,
      head_ref=pr.head_ref,
      is_cross_repository=pr.is_cross_repository,
      labels=pr.labels,
  )
  if release_exempt is not None:
    result.none_prs.append((pr.number, pr.title, f"exempt ({release_exempt})"))
    return

  if is_bot_pr(pr):
    result.unparsed_bot_prs.append((pr.number, pr.author, pr.title))
    return

  assert isinstance(payload, str)
  result.missing_note_prs.append((pr.number, pr.title, payload))


def collect_release_notes(
    commits: Sequence[Commit],
    github_client: GitHubClient,
    existing_pr_numbers: set[int],
    from_tag: str,
    to_ref: str,
) -> CollectionResult:
  """Resolves commits to PRs and classifies their release notes."""
  result = CollectionResult(
      from_tag=from_tag, to_ref=to_ref, commits_scanned=len(commits)
  )

  seen_prs: set[int] = set()
  not_a_pr_numbers: set[int] = set()

  for commit in commits:
    if is_release_bookkeeping_commit(commit.subject):
      continue

    subject_pr = extract_pr_number_from_subject(commit.subject)
    if subject_pr is not None and subject_pr not in not_a_pr_numbers:
      if subject_pr in seen_prs:
        continue
      if subject_pr in existing_pr_numbers:
        seen_prs.add(subject_pr)
        result.skipped_existing_prs.append(subject_pr)
        continue
      try:
        pr = github_client.get_pull_request(subject_pr)
      except PullRequestNotFoundError:
        not_a_pr_numbers.add(subject_pr)
      else:
        seen_prs.add(subject_pr)
        _classify_pull_request(pr, result)
        continue

    pr_nums = github_client.get_commit_pulls(commit.sha)
    if not pr_nums:
      result.unmatched_commits.append(commit)
      continue

    for num in pr_nums:
      if num in seen_prs:
        continue
      seen_prs.add(num)
      if num in existing_pr_numbers:
        result.skipped_existing_prs.append(num)
        continue
      pr = github_client.get_pull_request(num)
      _classify_pull_request(pr, result)

  return result


def format_summary(
    result: CollectionResult, dry_run: bool, changes_file: Path
) -> str:
  """Builds the terminal summary printed to stdout."""
  lines = [
      f"Range: {result.from_tag}..{result.to_ref} "
      f"({result.commits_scanned} commits scanned)"
  ]

  if dry_run:
    lines.append("")
    lines.append(
        f"Proposed additions to `## Next` in {changes_file} "
        f"({len(result.added_entries)}):"
    )
    if result.added_entries:
      for _, entry in result.added_entries:
        lines.append(entry)
    else:
      lines.append("  (none)")
  else:
    lines.append(
        f"Appended {len(result.added_entries)} entry(ies) to `## Next` in "
        f"{changes_file}."
    )

  if result.skipped_existing_prs:
    nums = ", ".join(f"#{n}" for n in result.skipped_existing_prs)
    lines.append("")
    lines.append(f"Skipped (already in `## Next`): {nums}")

  if result.none_prs:
    lines.append("")
    lines.append(f"PRs marked NONE ({len(result.none_prs)}):")
    for num, title, reason in result.none_prs:
      lines.append(f"  * #{num}: {title} — {reason}")

  if result.unparsed_bot_prs:
    lines.append("")
    lines.append(f"Unparsed bot PRs ({len(result.unparsed_bot_prs)}):")
    for num, author, title in result.unparsed_bot_prs:
      lines.append(f"  * #{num} ({author}): {title}")

  if result.missing_note_prs:
    lines.append("")
    lines.append(
        f"PRs missing or with invalid release notes "
        f"({len(result.missing_note_prs)}):"
    )
    for num, title, reason in result.missing_note_prs:
      lines.append(f"  * #{num}: {title} ({reason})")

  if result.unmatched_commits:
    lines.append("")
    lines.append(f"Unmatched commits ({len(result.unmatched_commits)}):")
    for commit in result.unmatched_commits:
      lines.append(f"  * {commit.sha[:8]} {commit.subject}")

  return "\n".join(lines)


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
  parser = argparse.ArgumentParser(
      description=(
          "Collect PR release-note blocks since the previous release tag and "
          "append them to `## Next` in CHANGES.md, or validate a single PR "
          "description with --check."
      )
  )
  parser.add_argument(
      "--check",
      action="store_true",
      help=(
          "Validate a PR description read from stdin and print JSON to stdout "
          "(exit 0 on pass/exempt, 1 on validation failure)."
      ),
  )
  parser.add_argument(
      "--json-input",
      action="store_true",
      help=(
          "With --check, read a JSON object from stdin containing body, "
          "author, head_ref, is_cross_repository, and labels."
      ),
  )
  parser.add_argument(
      "--from-tag",
      help=(
          "Starting git tag (exclusive). Defaults to the latest reachable tag "
          "from --to-ref."
      ),
  )
  parser.add_argument(
      "--to-ref",
      default="HEAD",
      help="Ending git ref (inclusive). Defaults to HEAD.",
  )
  parser.add_argument(
      "--repo",
      default=DEFAULT_REPO,
      help=f"GitHub repository in OWNER/REPO format (default: {DEFAULT_REPO}).",
  )
  parser.add_argument(
      "--changes-file",
      type=Path,
      default=Path("CHANGES.md"),
      help="Path to CHANGES.md (default: CHANGES.md).",
  )
  parser.add_argument(
      "--repo-dir",
      type=Path,
      default=Path("."),
      help="Path to the local git repository (default: current directory).",
  )
  parser.add_argument(
      "--dry-run",
      action="store_true",
      help=(
          "Print proposed `## Next` additions and summary without modifying "
          "CHANGES.md."
      ),
  )
  return parser.parse_args(argv)


def _run_check_mode(json_input: bool) -> int:
  raw = sys.stdin.read()
  if json_input:
    payload = json.loads(raw)
    if not isinstance(payload, dict):
      raise ValueError("--json-input expects a JSON object on stdin.")
    labels_raw = payload.get("labels") or []
    labels = [str(label) for label in labels_raw]
    is_cross_repo = payload.get("is_cross_repository")
    result = check_pull_request(
        body=str(payload.get("body") or ""),
        author=str(payload.get("author") or ""),
        head_ref=str(payload.get("head_ref") or ""),
        is_cross_repository=(
            True if is_cross_repo is None else bool(is_cross_repo)
        ),
        labels=labels,
    )
  else:
    result = check_pull_request(body=raw)

  print(json.dumps(result))
  return 0 if result["ok"] else 1


def main(argv: Sequence[str] | None = None) -> int:
  args = parse_args(argv)
  if args.check:
    return _run_check_mode(json_input=args.json_input)

  repo_dir = args.repo_dir.resolve()
  changes_file = (
      args.changes_file
      if args.changes_file.is_absolute()
      else repo_dir / args.changes_file
  )

  if not changes_file.is_file():
    print(f"Error: {changes_file} not found.", file=sys.stderr)
    return 1

  from_tag = args.from_tag or detect_previous_tag(args.to_ref, repo_dir)
  commits = git_commits_in_range(from_tag, args.to_ref, repo_dir)

  changes_text = changes_file.read_text(encoding="utf-8")
  existing_pr_numbers = find_existing_next_pr_numbers(changes_text)

  client = GhCliClient(args.repo)
  result = collect_release_notes(
      commits=commits,
      github_client=client,
      existing_pr_numbers=existing_pr_numbers,
      from_tag=from_tag,
      to_ref=args.to_ref,
  )

  if not args.dry_run and result.added_entries:
    entries = [entry for _, entry in result.added_entries]
    updated = append_entries_to_changes(changes_text, entries)
    changes_file.write_text(updated, encoding="utf-8")

  print(format_summary(result, dry_run=args.dry_run, changes_file=changes_file))
  return 0


if __name__ == "__main__":
  raise SystemExit(main())
