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

"""Unit tests for scripts/collect_release_notes.py."""

from __future__ import annotations

from contextlib import redirect_stdout
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import collect_release_notes as crn


class FakeGitHubClient:

  def __init__(
      self,
      prs: dict[int, crn.PullRequest] | None = None,
      commit_pulls: dict[str, list[int]] | None = None,
  ) -> None:
    self._prs = prs or {}
    self._commit_pulls = commit_pulls or {}
    self.fetched_prs: list[int] = []
    self.queried_commits: list[str] = []

  def get_commit_pulls(self, sha: str) -> list[int]:
    self.queried_commits.append(sha)
    return list(self._commit_pulls.get(sha, []))

  def get_pull_request(self, number: int) -> crn.PullRequest:
    self.fetched_prs.append(number)
    return self._prs[number]


class ParseReleaseNoteBlockTest(unittest.TestCase):

  def test_single_line_note(self) -> None:
    body = (
        "## Summary\n\nSome context.\n\n"
        "```release-note\n"
        "Add support for reading BigQuery JSON columns as Spark StringType.\n"
        "```\n"
    )
    status, payload = crn.parse_release_note_block(body)
    self.assertEqual(status, "note")
    self.assertEqual(
        payload,
        ["Add support for reading BigQuery JSON columns as Spark StringType."],
    )

  def test_crlf_line_endings(self) -> None:
    body = "Intro\r\n```release-note\r\nFix timestamp decoding.\r\n```\r\n"
    status, payload = crn.parse_release_note_block(body)
    self.assertEqual(status, "note")
    self.assertEqual(payload, ["Fix timestamp decoding."])

  def test_ignores_release_note_inside_outer_example_fence(self) -> None:
    body = (
        "Example in docs:\n"
        "````markdown\n"
        "```release-note\n"
        "Example only\n"
        "```\n"
        "````\n\n"
        "```release-note\n"
        "Real release note.\n"
        "```\n"
    )
    status, payload = crn.parse_release_note_block(body)
    self.assertEqual(status, "note")
    self.assertEqual(payload, ["Real release note."])

  def test_none_with_reason(self) -> None:
    body = "```release-note\nNONE - test-only change covering timestamps\n```"
    status, payload = crn.parse_release_note_block(body)
    self.assertEqual(status, "none")
    self.assertEqual(payload, "test-only change covering timestamps")

  def test_none_case_insensitive_and_wrapped(self) -> None:
    body = (
        "```release-note\n"
        "none - internal refactor of\n"
        "test helper utilities\n"
        "```"
    )
    status, payload = crn.parse_release_note_block(body)
    self.assertEqual(status, "none")
    self.assertEqual(payload, "internal refactor of test helper utilities")

  def test_normal_sentence_starting_with_none_is_a_note(self) -> None:
    body = "```release-note\nNone of the existing flags were removed.\n```"
    status, payload = crn.parse_release_note_block(body)
    self.assertEqual(status, "note")
    self.assertEqual(payload, ["None of the existing flags were removed."])

  def test_ignores_inline_triple_backtick_span_before_block(self) -> None:
    body = (
        "```release-note``` is required in PR descriptions.\n\n"
        "```release-note\n"
        "Add support for reading JSON columns.\n"
        "```\n"
    )
    status, payload = crn.parse_release_note_block(body)
    self.assertEqual(status, "note")
    self.assertEqual(payload, ["Add support for reading JSON columns."])

  def test_supports_tilde_fences(self) -> None:
    body = "~~~release-note\nFix partition pruning.\n~~~"
    status, payload = crn.parse_release_note_block(body)
    self.assertEqual(status, "note")
    self.assertEqual(payload, ["Fix partition pruning."])

  def test_bulleted_none_is_parsed_as_none(self) -> None:
    body = "```release-note\n* NONE - test-only change\n```"
    status, payload = crn.parse_release_note_block(body)
    self.assertEqual(status, "none")
    self.assertEqual(payload, "test-only change")

  def test_multiline_none_reason_on_next_line(self) -> None:
    body = "```release-note\nNONE -\ntest-only change\n```"
    status, payload = crn.parse_release_note_block(body)
    self.assertEqual(status, "none")
    self.assertEqual(payload, "test-only change")

  def test_rejects_bare_none_and_placeholders(self) -> None:
    for invalid_content in [
        "NONE",
        "none.",
        "NONE -",
        "NONE -   ",
        "NONE - <reason>",
        "NONE - <reason>\nextra context",
        "NONE: test only",
        "NONE test only",
        "- NONE",
        "* NONE -",
        "* TODO: fill this in",
        "- <your release note>",
        "* ",
        "<!-- Replace this line -->",
        "<your release note>",
        "TODO: write note",
        "TBD",
    ]:
      with self.subTest(content=invalid_content):
        body = f"```release-note\n{invalid_content}\n```"
        status, _ = crn.parse_release_note_block(body)
        self.assertEqual(status, "invalid")

  def test_rejects_empty_blank_lines_headings_multiple_and_unclosed(
      self,
  ) -> None:
    cases = [
        ("missing", "No release note here."),
        ("invalid", "```release-note\n```"),
        ("invalid", "```release-note\n   \n```"),
        ("invalid", "```release-note\nLine 1\n\nLine 2\n```"),
        ("invalid", "```release-note\n## Breaking Changes\n* Foo\n```"),
        ("invalid", "```release-note\n### Subheading\n* Foo\n```"),
        ("invalid", "```release-note\nMentions ## Next inline.\n```"),
        (
            "invalid",
            "```release-note\nOne\n```\n```release-note\nTwo\n```",
        ),
        ("invalid", "```release-note\nUnclosed note"),
    ]
    for expected_status, body in cases:
      with self.subTest(body=body):
        status, _ = crn.parse_release_note_block(body)
        self.assertEqual(status, expected_status)


class FormatReleaseNoteEntryTest(unittest.TestCase):

  def test_single_line_appends_pr_number(self) -> None:
    entry = crn.format_release_note_entry(
        ["Add support for reading BigQuery JSON columns as Spark StringType."],
        1234,
    )
    self.assertEqual(
        entry,
        "* Add support for reading BigQuery JSON columns as Spark StringType. (#1234)",
    )

  def test_strips_leading_bullet_and_avoids_duplicate_pr_number(self) -> None:
    self.assertEqual(
        crn.format_release_note_entry(["- Fix retry loop (#1234)"], 1234),
        "* Fix retry loop (#1234)",
    )
    self.assertEqual(
        crn.format_release_note_entry(["Fix retry loop (#1234)."], 1234),
        "* Fix retry loop (#1234).",
    )

  def test_multiline_sub_bullets_normalizes_markers_nesting_and_dedent(
      self,
  ) -> None:
    lines = [
        "Upgrade bundled Netty dependency to 4.2.x to address CVEs:",
        "- Transport changes:",
        "    + Restores NioSocketChannel as the default transport.",
        "- Drops unused native transport binaries from shaded JARs.",
    ]
    entry = crn.format_release_note_entry(lines, 1235)
    self.assertEqual(
        entry,
        "\n".join([
            "* Upgrade bundled Netty dependency to 4.2.x to address CVEs: (#1235)",
            "  * Transport changes:",
            "    * Restores NioSocketChannel as the default transport.",
            "  * Drops unused native transport binaries from shaded JARs.",
        ]),
    )

  def test_multiline_zero_indented_dash_sub_bullets(self) -> None:
    lines = [
        "Upgrade bundled Netty dependency to 4.2.x to address CVEs:",
        "- Restores NioSocketChannel as the default transport.",
        "- Drops unused native transport binaries from shaded JARs.",
    ]
    entry = crn.format_release_note_entry(lines, 1235)
    self.assertEqual(
        entry,
        "\n".join([
            "* Upgrade bundled Netty dependency to 4.2.x to address CVEs: (#1235)",
            "  * Restores NioSocketChannel as the default transport.",
            "  * Drops unused native transport binaries from shaded JARs.",
        ]),
    )

  def test_multiline_four_space_indented_sub_bullets(self) -> None:
    lines = [
        "Harden ReadRows decompression:",
        "    * Bound ArrowBinaryIterator allocation.",
        "    * Reject oversized LZ4 blocks.",
    ]
    entry = crn.format_release_note_entry(lines, 1603)
    self.assertEqual(
        entry,
        "\n".join([
            "* Harden ReadRows decompression: (#1603)",
            "  * Bound ArrowBinaryIterator allocation.",
            "  * Reject oversized LZ4 blocks.",
        ]),
    )

  def test_multiline_wrapped_prose_and_wrapped_sub_bullets(self) -> None:
    lines = [
        "Harden credential loading",
        "    across multi-tenant Spark clusters:",
        "  - Restrict credential options",
        "      to static SparkConf.",
        "  - Add allowlist option.",
    ]
    entry = crn.format_release_note_entry(lines, 1597)
    self.assertEqual(
        entry,
        "\n".join([
            "* Harden credential loading (#1597)",
            "  across multi-tenant Spark clusters:",
            "  * Restrict credential options",
            "    to static SparkConf.",
            "  * Add allowlist option.",
        ]),
    )


class DependabotTitleParsingTest(unittest.TestCase):

  def test_real_repo_dependabot_titles(self) -> None:
    cases = [
        (
            "Bump com.google.guava:guava from 33.6.0-jre to 33.7.1-jre in /spark-bigquery-parent",
            ("com.google.guava:guava", "33.7.1-jre"),
        ),
        (
            "Bump com.fasterxml.jackson.core:jackson-databind from 2.22.2 to 2.22.3 in /spark-bigquery-parent",
            ("com.fasterxml.jackson.core:jackson-databind", "2.22.3"),
        ),
        (
            "Bump org.apache.avro:avro from 1.11.4 to 1.11.5 in /spark-bigquery-parent",
            ("org.apache.avro:avro", "1.11.5"),
        ),
        (
            "Bump jackson-databind from 2.13.1 to 2.13.2.1 in /spark-bigquery-parent",
            ("jackson-databind", "2.13.2.1"),
        ),
        (
            "Bump actions/checkout from 4.2.1 to 4.2.2",
            ("actions/checkout", "4.2.2"),
        ),
        (
            "build(deps): bump io.netty:netty-all from 4.2.17.Final to 4.2.19.Final in /spark-bigquery-parent",
            ("io.netty:netty-all", "4.2.19.Final"),
        ),
    ]
    for title, expected in cases:
      with self.subTest(title=title):
        self.assertEqual(crn.parse_dependabot_title(title), expected)

  def test_grouped_dependabot_title_returns_none(self) -> None:
    self.assertIsNone(
        crn.parse_dependabot_title(
            "Bump the maven-dependencies group across 1 directory with 3 updates"
        )
    )


class ChangesMdUpdateTest(unittest.TestCase):

  def test_append_to_empty_next_section(self) -> None:
    original = "# Release Notes\n\n## Next\n\n## 0.46.2 - 2026-11-20\n\n* Old entry.\n"
    updated = crn.append_entries_to_changes(
        original,
        ["* Add feature A. (#1701)", "* Fix bug B. (#1702)"],
    )
    self.assertEqual(
        updated,
        "# Release Notes\n"
        "\n"
        "## Next\n"
        "\n"
        "* Add feature A. (#1701)\n"
        "* Fix bug B. (#1702)\n"
        "\n"
        "## 0.46.2 - 2026-11-20\n"
        "\n"
        "* Old entry.\n",
    )

  def test_append_preserves_existing_next_entries(self) -> None:
    original = (
        "# Release Notes\n\n"
        "## Next\n\n"
        "* Existing manual entry. (#1700)\n\n"
        "## 0.46.2 - 2026-11-20\n\n"
        "* Old entry.\n"
    )
    updated = crn.append_entries_to_changes(
        original,
        ["* New entry. (#1701)"],
    )
    self.assertEqual(
        updated,
        "# Release Notes\n"
        "\n"
        "## Next\n"
        "\n"
        "* Existing manual entry. (#1700)\n"
        "* New entry. (#1701)\n"
        "\n"
        "## 0.46.2 - 2026-11-20\n"
        "\n"
        "* Old entry.\n",
    )

  def test_find_existing_pr_numbers_matches_new_and_legacy_without_false_positives(
      self,
  ) -> None:
    changes = (
        "# Release Notes\n\n"
        "## Next\n\n"
        "* PR #1612: Existing legacy entry. Based on PR #1307.\n"
        '* Revert "Add foo (#1701)" (#1702)\n'
        "* Existing new-format entry. (#1700).\n\n"
        "## 0.46.2 - 2026-11-20\n\n"
        "* Older release entry. (#1567)\n"
    )
    self.assertEqual(
        crn.find_existing_next_pr_numbers(changes), {1612, 1700, 1702}
    )

  def test_append_next_at_eof_missing_next_and_empty_entries(self) -> None:
    eof_changes = "# Release Notes\n\n## Next\n"
    self.assertEqual(
        crn.append_entries_to_changes(eof_changes, ["* First note. (#1)"]),
        "# Release Notes\n\n## Next\n\n* First note. (#1)\n",
    )
    self.assertEqual(crn.append_entries_to_changes(eof_changes, []), eof_changes)
    with self.assertRaises(ValueError):
      crn.append_entries_to_changes("# Release Notes\n\n## 0.1.0\n", ["* X (#1)"])


class CollectReleaseNotesEndToEndTest(unittest.TestCase):

  def test_subject_extraction_cherry_pick_api_fallback_dedup_and_bots(
      self,
  ) -> None:
    commits = [
        crn.Commit("00000001", "Development commit after release 0.46.2."),
        # Cherry-picked commit gets a new SHA, still resolves via (#1701) subject
        crn.Commit("cherry01", "Add JSON column support (#1701)"),
        # Already listed in ## Next -> skipped without fetching
        crn.Commit("aaaa0002", "Existing change (#1700)"),
        # Subject has issue ref AND PR ref -> trailing (#1702) wins
        crn.Commit("aaaa0003", "Fix bug (#1500) (#1702)"),
        # Missing PR in subject -> resolved via /commits/<sha>/pulls
        crn.Commit("aaaa0004", "Rebase-merged commit without PR suffix"),
        # Second commit from same PR #1703 -> deduplicated
        crn.Commit("aaaa0005", "Second commit of PR 1703"),
        # Dependabot PR (parsable title)
        crn.Commit("aaaa0006", "Bump com.google.guava:guava (#1704)"),
        # Unparsed grouped Dependabot PR
        crn.Commit("aaaa0007", "Bump maven group (#1705)"),
        # Human PR missing release-note block
        crn.Commit("aaaa0008", "Forgot release note (#1706)"),
        # Direct commit with no PR
        crn.Commit("aaaa0009", "Hotfix committed directly"),
    ]

    prs = {
        1701: crn.PullRequest(
            number=1701,
            title="Add JSON column support",
            body="```release-note\nAdd support for JSON columns.\n```",
            author="alice",
        ),
        1702: crn.PullRequest(
            number=1702,
            title="Fix bug",
            body="```release-note\nNONE - test-only change\n```",
            author="bob",
        ),
        1703: crn.PullRequest(
            number=1703,
            title="Multi-line change",
            body=(
                "```release-note\n"
                "Upgrade Netty:\n"
                "- Item A.\n"
                "- Item B.\n"
                "```"
            ),
            author="carol",
        ),
        1704: crn.PullRequest(
            number=1704,
            title="Bump com.google.guava:guava from 33.6.0-jre to 33.7.1-jre in /spark-bigquery-parent",
            body="Bumps guava.",
            author="app/dependabot",
            is_bot=True,
        ),
        1705: crn.PullRequest(
            number=1705,
            title="Bump the maven-dependencies group with 3 updates",
            body="Grouped update.",
            author="dependabot[bot]",
            is_bot=True,
        ),
        1706: crn.PullRequest(
            number=1706,
            title="Forgot release note",
            body="Just a summary, no block.",
            author="dave",
        ),
    }
    commit_pulls = {
        "aaaa0004": [1703],
        "aaaa0005": [1703],
        "aaaa0009": [],
    }
    client = FakeGitHubClient(prs=prs, commit_pulls=commit_pulls)

    result = crn.collect_release_notes(
        commits=commits,
        github_client=client,
        existing_pr_numbers={1700},
        from_tag="0.46.2",
        to_ref="HEAD",
    )

    # Cherry-pick commit #1701 resolved from subject, so API was not queried.
    self.assertEqual(client.queried_commits, ["aaaa0004", "aaaa0005", "aaaa0009"])
    # Existing PR #1700 was skipped without calling get_pull_request.
    self.assertNotIn(1700, client.fetched_prs)
    self.assertEqual(result.skipped_existing_prs, [1700])

    self.assertEqual(
        result.added_entries,
        [
            (1701, "* Add support for JSON columns. (#1701)"),
            (
                1703,
                "* Upgrade Netty: (#1703)\n  * Item A.\n  * Item B.",
            ),
            (
                1704,
                "* com.google.guava:guava was upgraded to version 33.7.1-jre (#1704)",
            ),
        ],
    )
    self.assertEqual(result.none_prs, [(1702, "Fix bug", "test-only change")])
    self.assertEqual(
        result.unparsed_bot_prs,
        [(1705, "dependabot[bot]", "Bump the maven-dependencies group with 3 updates")],
    )
    self.assertEqual(
        result.missing_note_prs,
        [(1706, "Forgot release note", "missing `release-note` block")],
    )
    self.assertEqual(
        result.unmatched_commits,
        [crn.Commit("aaaa0009", "Hotfix committed directly")],
    )

  def test_cli_dry_run_write_and_idempotent_rerun_in_real_git_repo(
      self,
  ) -> None:
    git_env = {
        **os.environ,
        "GIT_CONFIG_GLOBAL": "/dev/null",
        "GIT_CONFIG_NOSYSTEM": "1",
    }
    with tempfile.TemporaryDirectory() as tmp:
      repo = Path(tmp)
      subprocess.run(["git", "init", "-q"], cwd=repo, env=git_env, check=True)
      subprocess.run(
          ["git", "config", "user.email", "test@example.com"],
          cwd=repo,
          env=git_env,
          check=True,
      )
      subprocess.run(
          ["git", "config", "user.name", "Test User"],
          cwd=repo,
          env=git_env,
          check=True,
      )
      changes = repo / "CHANGES.md"
      initial_changes = (
          "# Release Notes\n\n## Next\n\n## 0.1.0 - 2026-01-01\n\n* Initial.\n"
      )
      changes.write_text(initial_changes, encoding="utf-8")
      subprocess.run(
          ["git", "add", "CHANGES.md"], cwd=repo, env=git_env, check=True
      )
      subprocess.run(
          ["git", "commit", "-q", "--no-gpg-sign", "-m", "Release 0.1.0."],
          cwd=repo,
          env=git_env,
          check=True,
      )
      subprocess.run(
          ["git", "tag", "0.1.0"], cwd=repo, env=git_env, check=True
      )

      (repo / "file.txt").write_text("hello\n", encoding="utf-8")
      subprocess.run(
          ["git", "add", "file.txt"], cwd=repo, env=git_env, check=True
      )
      subprocess.run(
          ["git", "commit", "-q", "--no-gpg-sign", "-m", "Add greeting (#42)"],
          cwd=repo,
          env=git_env,
          check=True,
      )

      fake_client = FakeGitHubClient(
          prs={
              42: crn.PullRequest(
                  number=42,
                  title="Add greeting",
                  body="```release-note\nAdd greeting file.\n```",
                  author="alice",
              )
          }
      )

      with mock.patch.object(crn, "GhCliClient", return_value=fake_client):
        dry_out = io.StringIO()
        with redirect_stdout(dry_out):
          rc = crn.main(["--repo-dir", str(repo), "--dry-run"])
        self.assertEqual(rc, 0)
        self.assertIn("* Add greeting file. (#42)", dry_out.getvalue())
        self.assertEqual(changes.read_text(encoding="utf-8"), initial_changes)

        write_out = io.StringIO()
        with redirect_stdout(write_out):
          rc = crn.main(["--repo-dir", str(repo)])
        self.assertEqual(rc, 0)
        expected_changes = (
            "# Release Notes\n"
            "\n"
            "## Next\n"
            "\n"
            "* Add greeting file. (#42)\n"
            "\n"
            "## 0.1.0 - 2026-01-01\n"
            "\n"
            "* Initial.\n"
        )
        self.assertEqual(changes.read_text(encoding="utf-8"), expected_changes)

        rerun_out = io.StringIO()
        with redirect_stdout(rerun_out):
          rc = crn.main(["--repo-dir", str(repo)])
        self.assertEqual(rc, 0)
        self.assertIn("Skipped (already in `## Next`): #42", rerun_out.getvalue())
        self.assertEqual(changes.read_text(encoding="utf-8"), expected_changes)

  def test_release_label_non_dependabot_bot_and_dependabot_manual_override(
      self,
  ) -> None:
    commits = [
        crn.Commit("11111111", "Prep release 0.47.0 (#1801)"),
        crn.Commit("22222222", "Automated release PR (#1802)"),
        crn.Commit("33333333", "Update actions (#1803)"),
        crn.Commit("44444444", "Bump netty (#1804)"),
    ]
    prs = {
        1801: crn.PullRequest(
            number=1801,
            title="Prep release 0.47.0",
            body="Curated CHANGES.md.",
            author="maintainer",
            labels=("release",),
        ),
        1802: crn.PullRequest(
            number=1802,
            title="Release 0.47.0",
            body="Automated release commits.",
            author="dataproc-robot",
            labels=("release",),
        ),
        1803: crn.PullRequest(
            number=1803,
            title="Update GitHub Actions",
            body="Renovate update.",
            author="renovate[bot]",
            is_bot=True,
        ),
        1804: crn.PullRequest(
            number=1804,
            title="Bump io.netty:netty-all from 4.2.17.Final to 4.2.19.Final",
            body="```release-note\nCVE-2026-99999: Netty upgraded to 4.2.19.Final.\n```",
            author="dependabot[bot]",
            is_bot=True,
        ),
    }
    client = FakeGitHubClient(prs=prs)
    result = crn.collect_release_notes(
        commits=commits,
        github_client=client,
        existing_pr_numbers=set(),
        from_tag="0.46.2",
        to_ref="HEAD",
    )
    self.assertEqual(
        result.added_entries,
        [(1804, "* CVE-2026-99999: Netty upgraded to 4.2.19.Final. (#1804)")],
    )
    self.assertEqual(
        result.none_prs,
        [
            (1801, "Prep release 0.47.0", "exempt (release label)"),
            (1802, "Release 0.47.0", "exempt (release label)"),
        ],
    )
    self.assertEqual(
        result.unparsed_bot_prs,
        [(1803, "renovate[bot]", "Update GitHub Actions")],
    )


class GhCliClientTest(unittest.TestCase):

  def test_get_commit_pulls_prefers_merged_and_handles_404_and_errors(
      self,
  ) -> None:
    client = crn.GhCliClient("GoogleCloudDataproc/spark-bigquery-connector")

    merged_resp = subprocess.CompletedProcess(
        args=[],
        returncode=0,
        stdout=json.dumps([
            {"merged_at": "2026-12-01T00:00:00Z"},
            {"number": 10, "merged_at": None},
            {"number": 11, "merged_at": "2026-12-01T00:00:00Z"},
        ]),
        stderr="",
    )
    with mock.patch("subprocess.run", return_value=merged_resp):
      self.assertEqual(client.get_commit_pulls("abc123"), [11])

    not_found_resp = subprocess.CompletedProcess(
        args=[], returncode=1, stdout="", stderr="gh: Not Found (HTTP 404)"
    )
    with mock.patch("subprocess.run", return_value=not_found_resp):
      self.assertEqual(client.get_commit_pulls("abc123"), [])

    server_err_resp = subprocess.CompletedProcess(
        args=[], returncode=1, stdout="", stderr="HTTP 500 Internal Server Error"
    )
    with mock.patch("subprocess.run", return_value=server_err_resp):
      with self.assertRaises(RuntimeError):
        client.get_commit_pulls("abc123")

  def test_get_pull_request_parses_json_and_null_author(self) -> None:
    client = crn.GhCliClient("GoogleCloudDataproc/spark-bigquery-connector")
    resp = subprocess.CompletedProcess(
        args=[],
        returncode=0,
        stdout=json.dumps({
            "number": 99,
            "title": "Ghost PR",
            "body": None,
            "author": None,
            "labels": [{"name": "release"}],
        }),
        stderr="",
    )
    with mock.patch("subprocess.run", return_value=resp):
      pr = client.get_pull_request(99)
    self.assertEqual(pr.number, 99)
    self.assertEqual(pr.body, "")
    self.assertEqual(pr.author, "")
    self.assertEqual(pr.labels, ("release",))


@unittest.skipUnless(shutil.which("node"), "node is required for workflow parity test")
class WorkflowJsParityTest(unittest.TestCase):

  def test_workflow_js_matches_python_validator_on_corpus(self) -> None:
    repo_root = Path(__file__).resolve().parent.parent
    workflow_text = (
        repo_root / ".github" / "workflows" / "release-note-check.yml"
    ).read_text(encoding="utf-8")
    template_text = (
        repo_root / ".github" / "PULL_REQUEST_TEMPLATE.md"
    ).read_text(encoding="utf-8")

    corpus = [
        ("valid single line", "```release-note\nAdd JSON support.\n```", True),
        (
            "valid multiline",
            "```release-note\r\nUpgrade Netty:\r\n  * Item 1.\r\n  * Item 2.\r\n```",
            True,
        ),
        ("valid NONE", "```release-note\nNONE - test-only change\n```", True),
        (
            "valid NONE multiline",
            "```release-note\nNONE -\ntest-only change\n```",
            True,
        ),
        (
            "valid bulleted NONE",
            "```release-note\n* NONE - internal refactor\n```",
            True,
        ),
        (
            "valid sentence starting with None",
            "```release-note\nNone of the existing flags changed.\n```",
            True,
        ),
        (
            "valid after inline triple backticks",
            "```release-note``` is required.\n\n```release-note\nReal note.\n```",
            True,
        ),
        (
            "valid after outer example fence",
            "````markdown\n```release-note\nExample\n```\n````\n\n```release-note\nReal note.\n```",
            True,
        ),
        ("valid tilde fence", "~~~release-note\nFix bug.\n~~~", True),
        ("unmodified template", template_text, False),
        ("missing block", "No block here.", False),
        ("empty block", "```release-note\n```", False),
        ("blank line inside", "```release-note\nA\n\nB\n```", False),
        ("heading inside", "```release-note\n## Heading\n* A\n```", False),
        ("inline double hash", "```release-note\nSee ## Next\n```", False),
        ("bare NONE", "```release-note\nNONE\n```", False),
        ("NONE placeholder", "```release-note\nNONE - <reason>\n```", False),
        (
            "NONE placeholder multiline",
            "```release-note\nNONE - <reason>\nextra\n```",
            False,
        ),
        ("bulleted bare NONE", "```release-note\n- NONE\n```", False),
        ("bulleted TODO", "```release-note\n* TODO: fill in\n```", False),
        ("empty bullet", "```release-note\n* \n```", False),
        ("multiple blocks", "```release-note\nA\n```\n```release-note\nB\n```", False),
        ("unclosed block", "```release-note\nUnclosed", False),
    ]

    marker = "          script: |\n"
    start_idx = workflow_text.index(marker) + len(marker)
    script_lines: list[str] = []
    for line in workflow_text[start_idx:].splitlines():
      if line.strip() and not line.startswith("            "):
        break
      script_lines.append(line[12:] if line.startswith("            ") else line)
    script_src = "\n".join(script_lines)

    runner_js = """
const input = JSON.parse(require('fs').readFileSync(0, 'utf8'));
const AsyncFunction = Object.getPrototypeOf(async function () {}).constructor;
const runScript = new AsyncFunction('context', 'github', 'core', input.script);
(async () => {
  const results = [];
  for (const item of input.cases) {
    let failed = false;
    const context = {
      repo: { owner: 'GoogleCloudDataproc', repo: 'spark-bigquery-connector' },
      payload: {
        pull_request: {
          number: 1,
          body: item.body,
          user: { login: 'contributor' },
          head: { ref: 'feat', repo: { full_name: 'contributor/repo' } },
          labels: [],
        },
      },
    };
    const github = {
      paginate: async () => [],
      rest: {
        issues: {
          listComments: async () => [],
          createComment: async () => {},
          updateComment: async () => {},
          deleteComment: async () => {},
        },
      },
    };
    const core = {
      setFailed: () => { failed = true; },
      info: () => {},
    };
    await runScript(context, github, core);
    results.push({ name: item.name, passed: !failed });
  }
  process.stdout.write(JSON.stringify(results));
})();
"""
    proc = subprocess.run(
        ["node", "-e", runner_js],
        input=json.dumps({
            "script": script_src,
            "cases": [{"name": name, "body": body} for name, body, _ in corpus],
        }),
        capture_output=True,
        text=True,
        check=True,
    )
    js_results = {item["name"]: item["passed"] for item in json.loads(proc.stdout)}

    for name, body, expected_valid in corpus:
      with self.subTest(case=name):
        py_status, _ = crn.parse_release_note_block(body)
        py_valid = py_status in {"note", "none"}
        self.assertEqual(py_valid, expected_valid, f"Python mismatch on {name}")
        self.assertEqual(
            js_results[name], expected_valid, f"Workflow JS mismatch on {name}"
        )


if __name__ == "__main__":
  unittest.main()
