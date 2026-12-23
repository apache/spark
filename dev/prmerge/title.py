#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

"""
Parsing of PR titles for the merge script: the component registry, the bracket tags that open a
title, and the ``Revert "..."`` / ``Reapply "..."`` wrappers.

Nothing here prompts, fails the run, or reads script state, so it can be imported by the script
and by the other ``prmerge`` modules alike.
"""

import re
from collections.abc import Iterator


def bracketed(tags):
    """Format tags as in a title, e.g. ``[MINOR], [FOLLOWUP]``, for messages."""
    return ", ".join("[%s]" % tag for tag in tags)


class Component:
    """A Spark PR-title tag, paired with its canonical JIRA component name.

    ``jira_name`` is the canonical name of the SPARK JIRA component (e.g.
    "Documentation"); empty for status markers like [MINOR] that are not
    JIRA components but are still recognized in PR titles.

    ``tag`` is the preferred PR-title abbreviation (uppercase, no brackets,
    e.g. "DOC"). ``aliases`` lists other accepted spellings that resolve to
    the same component (e.g. "DOCS", "DOCUMENTATION" -> "DOC").

    ``primary`` marks components whose presence alone satisfies the merge-time
    requirement. Non-primary JIRA components (e.g. [TEST], [SHUFFLE], [DEPLOY])
    remain recognized -- they normalize and pass through validation -- but
    they must be paired with a primary tag (e.g. [SQL][TEST]). Status
    markers are never primary. [WIP] is intentionally absent from the
    registry: a WIP PR should be aborted at the earlier WIP warning, not
    merged.
    """

    def __init__(self, tag, aliases=(), primary=False, jira_name=""):
        self.tag = tag
        self.aliases = frozenset(aliases)
        self.primary = primary
        self.jira_name = jira_name

    def matches(self, token):
        return token == self.tag or token in self.aliases

    @classmethod
    def find(cls, token):
        """Return the Component matching ``token`` (case-insensitive), or None."""
        if token is None:
            return None
        token = token.strip().upper()
        for c in COMPONENTS:
            if c.matches(token):
                return c
        return None

    @classmethod
    def normalize(cls, token):
        """Return the registered tag for ``token``, or the stripped, upper-cased token if none.

        >>> Component.normalize(" follow-up "), Component.normalize(" bogus ")
        ('FOLLOWUP', 'BOGUS')
        """
        c = cls.find(token)
        return c.tag if c is not None else token.strip().upper()


# Full SPARK JIRA component list (sorted alphabetically by tag), followed
# by status markers. Keep in sync with the components in JIRA -- fetch the
# current list with:
#   curl -s https://issues.apache.org/jira/rest/api/2/project/SPARK/components
# A `primary=True` marker indicates the tag alone satisfies the merge-time
# component requirement; non-primary JIRA components must be paired with a
# primary one (e.g. [SQL][TEST], [CORE][SHUFFLE]). Status
# markers leave `jira_name` empty.
COMPONENTS = (
    Component("BLOCK_MANAGER", jira_name="Block Manager"),
    Component("BUILD", primary=True, jira_name="Build"),
    Component("CONNECT", primary=True, jira_name="Connect"),
    Component("CORE", ("SPARK_CORE",), primary=True, jira_name="Spark Core"),
    Component("DEPLOY", jira_name="Deploy"),
    Component("DOC", ("DOCS", "DOCUMENTATION"), primary=True, jira_name="Documentation"),
    Component("DOCKER", primary=True, jira_name="Spark Docker"),
    Component("EC2", jira_name="EC2"),
    Component("EXAMPLES", ("EXAMPLE",), primary=True, jira_name="Examples"),
    Component("GRAPH", ("GRAPHFRAME", "GRAPHFRAMES"), primary=True, jira_name="Graph"),
    Component("GRAPHX", primary=True, jira_name="GraphX"),
    Component("INFRA", ("PROJECT_INFRA",), primary=True, jira_name="Project Infra"),
    Component("IO", jira_name="Input/Output"),
    Component("JAVA", ("JAVA_API", "JAVAAPI"), jira_name="Java API"),
    Component("K8S", ("KUBERNETES",), primary=True, jira_name="Kubernetes"),
    Component("MESOS", jira_name="Mesos"),
    Component("ML", primary=True, jira_name="ML"),
    Component("MLLIB", primary=True, jira_name="MLlib"),
    Component("OPTIMIZER", jira_name="Optimizer"),
    Component("PROTOBUF", jira_name="Protobuf"),
    Component("PS", primary=True, jira_name="Pandas API on Spark"),
    Component("PYTHON", ("PYSPARK",), primary=True, jira_name="PySpark"),
    Component("R", ("SPARKR",), primary=True, jira_name="R"),
    Component("REPL", ("SHELL", "SPARK_SHELL"), jira_name="Spark Shell"),
    Component("SCHEDULER", jira_name="Scheduler"),
    Component("SDP", ("PIPELINES",), primary=True, jira_name="Declarative Pipelines"),
    Component("SECURITY", primary=True, jira_name="Security"),
    Component("SHUFFLE", jira_name="Shuffle"),
    Component("SQL", primary=True, jira_name="SQL"),
    Component("SS", primary=True, jira_name="Structured Streaming"),
    Component("STREAMING", ("DSTREAM", "DSTREAMS"), primary=True, jira_name="DStreams"),
    Component("SUBMIT", jira_name="Spark Submit"),
    Component("TEST", ("TESTS", "TEST-ONLY", "TESTS-ONLY"), jira_name="Tests"),
    Component("UDF", primary=True, jira_name="UDF"),
    Component("UI", ("WEBUI", "WEB_UI"), primary=True, jira_name="Web UI"),
    Component("WINDOWS", primary=True, jira_name="Windows"),
    Component("YARN", primary=True, jira_name="YARN"),
    # Status markers -- recognized in PR titles, but not JIRA components.
    Component("FOLLOWUP", ("FOLLOW-UP",)),
    Component("MINOR"),
    Component("TRIVIAL"),
)


BRACKET_TAG_RE = re.compile(r"\[\s*([A-Za-z0-9._-]+)\s*\]")
SPARK_ID_RE = re.compile(r"^SPARK-\d+$", re.IGNORECASE)
VERSION_TAG_RE = re.compile(r"^\d+\.(\d+|X)$")
LEADING_TAGS = frozenset({"MINOR", "TRIVIAL"})
# A SPARK id that opens a title without brackets, e.g. the old subject "SPARK-49004".
_BARE_SPARK_ID_RE = re.compile(r"SPARK-[0-9]+\b", re.IGNORECASE | re.ASCII)
# A Revert "..." / Reapply "..." wrapper, which prepare_merge_title() keeps in the PR title.
_WRAPPER_RE = re.compile(r'(Revert|Reapply) "(.*)"', re.DOTALL)


def _iter_bracket_tags(raw: str) -> Iterator[tuple[str, int]]:
    """Yield ``(TAG, end)`` for each tag in the leading run of bracket tags of ``raw``.

    ``TAG`` is upper-cased, and ``end`` is the position just past the tag and
    the spaces that follow it.  Scanning stops at the first position where no
    complete bracket tag starts.

    >>> list(_iter_bracket_tags("[SPARK-1] [sql]Fix [X]"))
    [('SPARK-1', 10), ('SQL', 15)]
    """
    pos = 0
    while m := BRACKET_TAG_RE.match(raw, pos):
        pos = m.end()
        while pos < len(raw) and raw[pos] == " ":
            pos += 1
        yield m.group(1).upper(), pos


class Title:
    """Structured PR title: SPARK refs, component tags, and body.

    ``leading``    -- SPARK-NNNNN IDs and [MINOR]/[TRIVIAL] markers, in order.
    ``components`` -- all other bracket tags, in order.
    ``text``       -- body text following the bracket sequence.

    >>> t = Title.parse("[SPARK-1234][SQL] Fix something")
    >>> t.leading, t.components, t.text
    (['SPARK-1234'], ['SQL'], 'Fix something')
    >>> str(t)
    '[SPARK-1234][SQL] Fix something'
    >>> t = Title.parse("[SPARK-1234][SQL][FOLLOWUP] Fix something")
    >>> t.leading, t.components, t.text
    (['SPARK-1234'], ['SQL', 'FOLLOWUP'], 'Fix something')
    >>> str(t)
    '[SPARK-1234][SQL][FOLLOWUP] Fix something'
    >>> t = Title.parse("[SPARK-1234]")
    >>> t.leading, t.components, t.text
    (['SPARK-1234'], [], '')
    >>> str(t)
    '[SPARK-1234]'
    """

    def __init__(
        self,
        leading: list[str],
        components: list[str],
        text: str,
    ) -> None:
        self.leading = leading
        self.components = components
        self.text = text

    @classmethod
    def parse(cls, raw: str) -> "Title":
        """Parse a PR title string into a :class:`Title`.

        A title must open with a leading tag ([SPARK-NNNNN], [MINOR], or
        [TRIVIAL]); otherwise :exc:`ValueError` is raised.  Subsequent bracket
        tokens (spaces trimmed, separated by optional whitespace) go to
        ``components``.  The remainder is ``text``.

        >>> t = Title.parse("[SPARK-1234][SQL][TESTS] Fix something")
        >>> t.leading, t.components, t.text
        (['SPARK-1234'], ['SQL', 'TESTS'], 'Fix something')
        >>> t = Title.parse("  [ SPARK-1234 ]  [ SQL ] [  TESTS  ]   Fix something")
        >>> t.leading, t.components, t.text
        (['SPARK-1234'], ['SQL', 'TESTS'], 'Fix something')
        >>> t = Title.parse("[SPARK-1234 ][ sql ][ followup ] Fix")
        >>> t.leading, t.components, t.text
        (['SPARK-1234'], ['SQL', 'FOLLOWUP'], 'Fix')
        >>> str(t)
        '[SPARK-1234][SQL][FOLLOWUP] Fix'
        >>> Title.parse("[MINOR] Fix typo").leading
        ['MINOR']
        >>> t = Title.parse("[spark-1234][sql][followup] Fix")
        >>> t.leading, t.components
        (['SPARK-1234'], ['SQL', 'FOLLOWUP'])
        >>> Title.parse("[SPARK-1234][SPARK-5678][SQL] Fix").leading
        ['SPARK-1234', 'SPARK-5678']
        >>> Title.parse("[SPARK-1234][4.X][SQL] Fix").components
        ['4.X', 'SQL']
        >>> Title.parse("[SPARK-1234][SQL][4.2] Fix").components
        ['SQL', '4.2']
        >>> Title.parse("[SQL] Fix")
        Traceback (most recent call last):
            ...
        ValueError: title must start with [SPARK-NNNNN], [MINOR], or [TRIVIAL]: '[SQL] Fix'
        >>> Title.parse("No brackets")
        Traceback (most recent call last):
            ...
        ValueError: title must start with [SPARK-NNNNN], [MINOR], or [TRIVIAL]: 'No brackets'
        >>> Title.parse("[SPARK-1234][SQL][SPARK-123] Fix")
        Traceback (most recent call last):
            ...
        ValueError: [SPARK-NNNNN] tags must all appear before other tags: '[SPARK-1234][SQL][SPARK-123] Fix'
        >>> Title.parse("[SPARK-1234][MINOR][SQL] Fix")
        Traceback (most recent call last):
            ...
        ValueError: [SPARK-NNNNN], [MINOR], and [TRIVIAL] cannot coexist
        >>> Title.parse("[MINOR][TRIVIAL][SQL] Fix")
        Traceback (most recent call last):
            ...
        ValueError: [SPARK-NNNNN], [MINOR], and [TRIVIAL] cannot coexist
        """
        leading: list[str] = []
        components: list[str] = []

        raw = raw.strip()
        m0 = BRACKET_TAG_RE.match(raw)
        first = m0.group(1).upper() if m0 else ""
        if not (SPARK_ID_RE.match(first) or first in LEADING_TAGS):
            raise ValueError("title must start with [SPARK-NNNNN], [MINOR], or [TRIVIAL]: %r" % raw)

        past_leading = False
        end = 0
        for tag, end in _iter_bracket_tags(raw):
            if SPARK_ID_RE.match(tag):
                if past_leading:
                    raise ValueError(
                        "[SPARK-NNNNN] tags must all appear before other tags: %r" % raw
                    )
                leading.append(tag)
            elif tag in LEADING_TAGS:
                leading.append(tag)
            else:
                components.append(tag)
                past_leading = True

        text = raw[end:].lstrip()
        markers = [t for t in leading if t in LEADING_TAGS]
        if len(markers) > 1 or (markers and len(leading) > len(markers)):
            raise ValueError("[SPARK-NNNNN], [MINOR], and [TRIVIAL] cannot coexist")
        return cls(leading, components, text)

    def __str__(self) -> str:
        parts = "".join("[%s]" % t for t in self.leading)
        parts += "".join("[%s]" % c for c in self.components)
        if not self.text:
            return parts
        return parts + (" " if parts else "") + self.text


def unwrap_wrappers(title: str) -> tuple[str, list[str]]:
    """Return the innermost title and the wrapper words (``Revert``/``Reapply``), outermost first.

    ``prepare_merge_title()`` keeps Revert and Reapply PR titles as they are, apart
    from surrounding whitespace, so the JIRA id, leading markers, and components all
    live inside the quotes.  Unwrapping lets the id-extraction and skip-tag logic see
    them, and the wrapper words decide the direction (see :func:`is_net_revert`).
    Wrappers are stripped repeatedly, so a revert-of-revert (``Revert "Revert "...""``),
    including mixed ``Revert``/``Reapply`` nesting, is reduced to its innermost title.
    Surrounding whitespace is stripped from the title and from each unwrapped layer.  A
    title without such a wrapper is otherwise returned unchanged, with no words.

    >>> unwrap_wrappers('Revert "[SPARK-1234][SQL] Fix"')
    ('[SPARK-1234][SQL] Fix', ['Revert'])
    >>> unwrap_wrappers('Reapply "[SPARK-1234][SQL] Fix"')
    ('[SPARK-1234][SQL] Fix', ['Reapply'])
    >>> unwrap_wrappers('Revert "Revert "[SPARK-1234][SQL] Fix""')
    ('[SPARK-1234][SQL] Fix', ['Revert', 'Revert'])
    >>> unwrap_wrappers('Revert "Reapply "[SPARK-1234][SQL] Fix""')
    ('[SPARK-1234][SQL] Fix', ['Revert', 'Reapply'])
    >>> unwrap_wrappers(' Revert " Reapply " [SPARK-1234][SQL] Fix"" ')
    ('[SPARK-1234][SQL] Fix', ['Revert', 'Reapply'])
    >>> unwrap_wrappers('[SPARK-1234][SQL] Fix')
    ('[SPARK-1234][SQL] Fix', [])
    >>> unwrap_wrappers('Revert "')
    ('Revert "', [])
    """
    title = title.strip()
    words = []
    while m := _WRAPPER_RE.fullmatch(title):
        words.append(m.group(1))
        title = m.group(2).strip()
    return title, words


def is_net_revert(words: list[str]) -> bool:
    """Whether the wrapper words from :func:`unwrap_wrappers` net to a revert.

    A net revert takes the revert path of :func:`update_jira_for_pr`, which offers to remove
    unreleased fix versions instead of resolving. The direction is decided by all the
    wrappers (see :func:`unwrap_wrappers`), not only the outermost one: each ``Revert``
    flips it, while a ``Reapply``, which git uses for a revert of a revert, flips it twice
    and so leaves it unchanged. So the title is a revert when it has an odd number of
    ``Revert`` wrappers.

    >>> for t in ('[SPARK-1234][SQL] Fix',
    ...           'Revert "[SPARK-1234][SQL] Fix"',
    ...           'Reapply "[SPARK-1234][SQL] Fix"',
    ...           'Revert "Revert "[SPARK-1234][SQL] Fix""',
    ...           'Revert "Reapply "[SPARK-1234][SQL] Fix""',
    ...           'Reapply "Revert "[SPARK-1234][SQL] Fix""',
    ...           'Reapply "Reapply "[SPARK-1234][SQL] Fix""',
    ...           'Revert "Revert "Revert "[SPARK-1234][SQL] Fix\"\"\"',
    ...           'Revert "Reapply "Revert "[SPARK-1234][SQL] Fix\"\"\"',
    ...           ' Revert "[SPARK-1234][SQL] Fix" ',
    ...           'Revert "',
    ...           'Reapply "'):
    ...     print(is_net_revert(unwrap_wrappers(t)[1]), repr(t))
    False '[SPARK-1234][SQL] Fix'
    True 'Revert "[SPARK-1234][SQL] Fix"'
    False 'Reapply "[SPARK-1234][SQL] Fix"'
    False 'Revert "Revert "[SPARK-1234][SQL] Fix""'
    True 'Revert "Reapply "[SPARK-1234][SQL] Fix""'
    True 'Reapply "Revert "[SPARK-1234][SQL] Fix""'
    False 'Reapply "Reapply "[SPARK-1234][SQL] Fix""'
    True 'Revert "Revert "Revert "[SPARK-1234][SQL] Fix\"\"\"'
    False 'Revert "Reapply "Revert "[SPARK-1234][SQL] Fix\"\"\"'
    True ' Revert "[SPARK-1234][SQL] Fix" '
    False 'Revert "'
    False 'Reapply "'
    """
    return words.count("Revert") % 2 == 1


def leading_jira_ids(title: str) -> list[str]:
    """Return the JIRA ids that open ``title``, in order, upper-cased, without duplicates.

    ``Revert "..."`` / ``Reapply "..."`` wrappers, including nested ones, are
    stripped first (see :func:`unwrap_wrappers`), so those PRs still yield the
    wrapped id.  The ids are the run of ``[SPARK-N]`` bracket tags at the start
    of the title.  Scanning stops at the first other tag, so a SPARK id later in
    the title, such as a reference to a related ticket in the body, is not
    collected.  The tags after the ids are not validated, so a title that
    :meth:`Title.parse` rejects, such as ``[SPARK-1234][SQL][MINOR] Fix``, still
    yields its id.  A title that opens with a bare id instead of a bracket, such
    as the old subject ``SPARK-49004``, yields only that first id.  Any other
    title, including one whose id follows another tag, yields an empty list.

    >>> leading_jira_ids("[SPARK-1234][SPARK-5678][SQL] Follow up to SPARK-9999")
    ['SPARK-1234', 'SPARK-5678']
    >>> leading_jira_ids('Reapply "[SPARK-1234][SQL] Fix"')
    ['SPARK-1234']
    >>> leading_jira_ids('Revert "Revert "[SPARK-1234][SQL] Fix""')
    ['SPARK-1234']
    >>> leading_jira_ids("[SPARK-1234][spark-1234] Fix")
    ['SPARK-1234']
    >>> leading_jira_ids("[SPARK-123456][SQL] Fix")
    ['SPARK-123456']
    >>> leading_jira_ids("[SPARK-1234][SQL][MINOR] Fix")
    ['SPARK-1234']
    >>> leading_jira_ids('Revert " [SPARK-1234][SQL][MINOR] Fix"')
    ['SPARK-1234']
    >>> leading_jira_ids('Revert "SPARK-49004"')
    ['SPARK-49004']
    >>> leading_jira_ids('Revert "SPARK-9545, SPARK-9547: Fix"')
    ['SPARK-9545']
    >>> leading_jira_ids("[MINOR][SQL] Fix typo")
    []
    >>> leading_jira_ids("[WIP][SPARK-1234] Fix")
    []
    >>> leading_jira_ids("No leading tag, mentions SPARK-5678")
    []
    """
    title = unwrap_wrappers(title)[0]
    m = _BARE_SPARK_ID_RE.match(title)
    if m:
        return [m.group(0).upper()]
    ids = []
    for tag, _ in _iter_bracket_tags(title):
        if not SPARK_ID_RE.match(tag):
            break
        ids.append(tag)
    return list(dict.fromkeys(ids))


def leading_title_tags(title: str) -> set[str]:
    """Return the tags in the leading run of bracket tags of ``title``, normalized.

    ``Revert "..."`` / ``Reapply "..."`` wrappers are stripped first (see
    :func:`unwrap_wrappers`), and aliases are normalized (see
    :meth:`Component.normalize`).  Like :func:`leading_jira_ids`, the run is not
    validated, so a title that :meth:`Title.parse` rejects still yields its tags.

    >>> sorted(leading_title_tags('Revert "[SPARK-1234][FOLLOW-UP][SQL][MINOR] Fix [X]"'))
    ['FOLLOWUP', 'MINOR', 'SPARK-1234', 'SQL']
    >>> leading_title_tags("SPARK-49004")
    set()
    """
    return {Component.normalize(tag) for tag, _ in _iter_bracket_tags(unwrap_wrappers(title)[0])}
