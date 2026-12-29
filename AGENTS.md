# Agent instructions

For repository layout, Maven profiles, JDK requirements, and unit, integration,
or acceptance test commands, read `CONTRIBUTING.md`.

## Pull request release notes

Leave `CHANGES.md` untouched in feature and bug-fix PRs. Record the release note
in a fenced `release-note` code block in the PR description instead.

Rules enforced by `.github/workflows/release-note-check.yml`:

* Include one fenced `release-note` block per PR description.
* Write a 1–3 line user-facing summary. Omit the `(#<number>)` suffix and any
  leading `*` bullet; `scripts/collect_release_notes.py` adds both at release
  time.
* For multi-line notes, use indented `*` sub-bullets under the opening line.
* For changes that do not affect end users (test-only changes, internal
  refactors, CI updates, or typo fixes), write `NONE - <reason>` with a brief
  reason.
* Keep the block free of blank lines, `## ` headings, and HTML comments. The
  release pipeline strips blank lines and stops extracting at `## `.

### Examples

Single-line note:

````markdown
```release-note
Add support for reading BigQuery JSON columns as Spark StringType.
```
````

Multi-line note:

````markdown
```release-note
Upgrade bundled Netty dependency to 4.2.x to address CVEs:
  * Restores NioSocketChannel as the default transport.
  * Drops unused native transport binaries from shaded JARs.
```
````

Non-user-facing change:

````markdown
```release-note
NONE - test-only change covering timestamp edge cases
```
````
