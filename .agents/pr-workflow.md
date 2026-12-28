# Pull Request Workflow

## PR Titles

- PR title format is `[SPARK-xxxx][COMPONENT] Title`. Draft, WIP, MINOR, and TRIVIAL PRs may omit the JIRA ID. The component tag comes from the `COMPONENTS` registry in `dev/merge_spark_pr.py`, the source of truth: each entry pairs a PR-title tag with its canonical JIRA component name and accepted aliases (e.g. `Documentation` → `[DOC]`, `Pandas API on Spark` → `[PS]`, `SQL` → `[SQL]`). Read that registry to pick the right tag.
- Use `[FOLLOWUP]` only for small PRs that directly modify or correct unreleased earlier PRs. For separately planned work, non-trivial changes, or work outside the earlier JIRA's scope, create a separate JIRA ticket for each PR and use the normal title format without `[FOLLOWUP]`.
- Title the change at its true scope for `git log` and bisecting: lead with the visible effect for a localized fix, or name what changed and where it lives for shared code, configs, APIs, or CI. Avoid subjectless titles (e.g. `Fix flakiness` instead of `Fix flaky timeout in FooSuite`, or `Improve ...`).

## Creating a JIRA Ticket

Infer the PR title from the changes. When creating a PR whose title needs a JIRA ID and none is given, take the earlier PR's ID for a `[FOLLOWUP]`; otherwise create a ticket using `dev/create_spark_jira.py`, with the PR title (without the JIRA ID and component tag) as the ticket title.

    python3 dev/create_spark_jira.py "<title>" -c <component> { -t <type> | -p <parent-jira-id> }

- **Component** (`-c`): the exact JIRA component name (not the PR title shorthand), e.g. "SQL", "Spark Core", "PySpark", "Connect". Run `python3 dev/create_spark_jira.py --list-components` for the full list.
- **Issue type** (`-t`): "Bug", "Improvement", "New Feature", "Test", "Documentation", or "Dependency upgrade".
- **Parent** (`-p`): if the user mentions a parent JIRA ticket (e.g., "this is a subtask of SPARK-12345"), pass it instead of `-t`. The issue type is automatically "Sub-task".

The script sets the latest unreleased version as the default affected version.

After creating a JIRA ticket, print a prominent notice so the user does not miss it:

    ============================================================
    JIRA ticket created: SPARK-XXXXX
    https://issues.apache.org/jira/browse/SPARK-XXXXX

    Title:              <title>
    Component(s):       <component>
    Issue type:         <type>
    Affected version(s): <version>
    Priority:           <priority>

    Please review and adjust these fields if needed.
    ============================================================

## PR Descriptions

Read `.github/PULL_REQUEST_TEMPLATE`, follow its section guidance, fill in every section (including the generative AI disclosure), and strip its `<!-- ... -->` comments from the final text.

Write like one contributor explaining a patch to another -- direct, plain, and concise. Even on large PRs, the diff, code comments, tests, and docs are the spec, not the description:

- Say each point once across sections, drop earlier revisions and review history when updating, and skip "added tests" bullets, file counts, exit codes, and walkthroughs of internal rules or edge cases.
- Skip boilerplate formatting: no bold-prefix bullet lists (`- **Feature**: ...`) and no padded headings (`Key takeaways:`, `Summary of changes:`).
- Cut fluff rather than hiding it. When reference material (error or benchmark output, long repros) is worth reading in full in `git log`, put it in `<details><summary>...</summary>` (with blank lines inside so GitHub renders Markdown) -- remember `<details>` collapses on GitHub, not in `git log`.

## PR Comments and Review Replies

Keep PR comments and review replies short and grounded in the question or code under discussion. Lead with the answer or point, give only the reasoning or evidence needed, and skip polite filler or recaps of already-visible changes.
