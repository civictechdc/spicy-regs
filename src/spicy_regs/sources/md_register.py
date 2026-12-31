"""Maryland Register reader (dsd.maryland.gov): one record per rulemaking notice.

Maryland publishes every proposed, final, emergency and withdrawn regulation in
the Maryland Register, every two weeks. The Division of State Documents puts the
latest 15 issues online for free, each as one long web page exported from Word.
There is no API, feed or bulk file that holds proposals: the State's XML on
GitHub (``maryland-dsd/law-xml-codified``) has final and emergency rules only.

Each run reads the index page (:data:`INDEX_URL`), then every listed issue that
is not stored yet, plus the latest :data:`REFRESH_ISSUES` again to pick up
corrections. A normal day is four requests, spaced out by
:class:`~spicy_regs.sources.state_register.RegisterClient`.
``dsd.maryland.gov/robots.txt`` has no crawl delay and does not disallow these
pages.

What is kept, and why
---------------------
State Government Article 7-206.2 makes these pages free to read but bars
"resale or other compensated transfer" of what they hold. So a record has the
facts of a notice (docket, chapters, dates), the sentence saying what the agency
proposes, a short excerpt of its statement of purpose, and a link. It leaves out
the rule text, the impact statements and the names of agency staff.

Page format
-----------
The paragraph classes are regular across issues: ``TI`` title (the agency),
``ST`` section or subtitle, ``CH`` chapter, ``Notice`` a heading, ``DN`` the
docket number, and ``Sig`` a signature. A notice runs from its docket number to
the next one, and its own text ends where the rule text starts. Word's hidden
table-of-contents fields are still in the markup, and the level 4 ones name each
rule and carry its anchor.

A docket number such as ``26-241`` stays with a rule through its life; the
suffix says which notice this is (``P`` proposed, ``R`` proposed again with
changes, ``F`` final, ``E`` emergency, ``W`` withdrawal, with extras such as
``-I`` for incorporation by reference).
"""

from __future__ import annotations

import html
import re
from collections.abc import Collection, Iterator
from datetime import date
from typing import NamedTuple

from loguru import logger

from spicy_regs.sources.base import Reader
from spicy_regs.sources.state_register import (
    BEFORE_PUBLICATION,
    RegisterBlocked,
    RegisterClient,
    RegisterParseError,
    RegisterUnavailable,
    deadline_flag,
    iso_date,
)

INDEX_URL = "https://dsd.maryland.gov/Pages/MDRegister.aspx"
ISSUE_URL = "https://dsd.maryland.gov/MDRIssues/{volume}{issue:02d}/Assembled.aspx"

#: Stored issues read again each run, newest first, for late corrections.
REFRESH_ISSUES = 3

#: Statements of purpose run to several pages; keep whole paragraphs up to this.
PURPOSE_MAX_CHARS = 1_000

#: Flags a comment deadline whose printed year was last year's and was put right.
YEAR_CORRECTED = "year_corrected"

_FLAGS = re.IGNORECASE | re.DOTALL


class Issue(NamedTuple):
    """One issue on the index page. Sorts by volume, then issue number."""

    volume: int
    number: int
    published: str

    @property
    def url(self) -> str:
        return ISSUE_URL.format(volume=self.volume, issue=self.number)


# --------------------------------------------------------------------------- #
# Text helpers
# --------------------------------------------------------------------------- #

_TAG = re.compile(r"<[^>]+>")
_WS = re.compile(r"\s+")
_FIELD_COMMENT = re.compile(r"<!--\[if supportFields\]>.*?<!\[endif\]-->", _FLAGS)
_COMMENT = re.compile(r"<!--.*?-->", re.DOTALL)
_SCRIPT_STYLE = re.compile(r"<(script|style)\b.*?</\1>", _FLAGS)
_PARAGRAPH = re.compile(r"<p\b([^>]*)>(.*?)</p>", _FLAGS)
_CLASS = re.compile(r"""class=["']?(\w+)""", re.IGNORECASE)
#: A table-of-contents field: TC "Rule name" \f P \l "4". Pages show it as text
#: when Word exports it outside its hidden comment.
_TC = re.compile(r'\bTC "(?P<name>[^"]*)"(?P<switches>(?:\s*\\[a-z](?:\s*"[^"]*"|\s+[A-Z]\b)?)*)', re.IGNORECASE)
_TC_LEVEL_4 = re.compile(r'\\l\s*"4"')
_ANCHOR = re.compile(r"""<a\s[^>]*name=["']?(_Toc\d+)""", re.IGNORECASE)
_ZERO_WIDTH = dict.fromkeys(map(ord, "\u200b\u200c\u200d\ufeff"))

_MONTHS = "January|February|March|April|May|June|July|August|September|October|November|December"
_DATE = rf"(?:{_MONTHS})\s+\d{{1,2}},\s+\d{{4}}"


def _strip(fragment: str) -> str:
    text = html.unescape(_TAG.sub("", re.sub(r"<br\s*/?>", " ", fragment, flags=re.IGNORECASE)))
    return _WS.sub(" ", text.translate(_ZERO_WIDTH)).strip()


def _visible_text(fragment: str) -> str:
    text = _strip(_COMMENT.sub("", _FIELD_COMMENT.sub("", fragment)))
    text = _WS.sub(" ", _TC.sub(" ", text))
    # Removing a field can leave a space before punctuation, but ".01" is a
    # regulation number and keeps the space in front of it.
    return re.sub(r"\s+([,;:]|\.(?!\d))", r"\1", text).strip()


def _decode(body: bytes) -> str:
    """Pages say UTF-8; fall back to Windows-1252 for one Word saved in it."""
    try:
        return body.decode("utf-8")
    except UnicodeDecodeError:
        return body.decode("cp1252", errors="replace")


# --------------------------------------------------------------------------- #
# Index page
# --------------------------------------------------------------------------- #

_ISSUE_LINK = re.compile(r"<a\b[^>]*/MDRIssues/\d+/Assembled\.aspx[^>]*>(.*?)</a>", _FLAGS)
_ISSUE_LABEL = re.compile(rf"Volume\s*(\d+)\s*Issue\s*(\d+)\D*?({_DATE})", re.IGNORECASE)


def parse_index(page: str) -> list[Issue]:
    """Every issue the index page links, oldest first."""
    issues = set()
    for label in _ISSUE_LINK.findall(page):
        m = _ISSUE_LABEL.search(_strip(label))
        if m and (published := iso_date(m.group(3))):
            issues.add(Issue(int(m.group(1)), int(m.group(2)), published))
        else:
            logger.warning("Maryland Register: can't read the issue link {!r}", _strip(label))
    if not issues:
        raise RegisterParseError("the index page lists no issues")
    return sorted(issues)


# --------------------------------------------------------------------------- #
# Issue page
# --------------------------------------------------------------------------- #

_SECTION = re.compile(
    r"(Proposed|Final|Emergency) Action on Regulations|Withdrawal of Regulations|Errata", re.IGNORECASE
)
_AFTER_NOTICES = re.compile(r"Special Documents|General Notices|Errata", re.IGNORECASE)
_TITLE = re.compile(r"^\W*Title\s+(\d+[A-Z]?)\s+(.+)$", re.IGNORECASE)
_SUBTITLE = re.compile(r"^Subtitles?\s+(.+)$", re.IGNORECASE)
_CAPITAL_HEADING = re.compile(r"^(?:Title|Subtitle) \d+[A-Z]? [^a-z]{4,}$")
_DOCKET = re.compile(r"\[\s*(\d{2}-\d{3})-([A-Z]+(?:-[A-Z0-9]+)*)\s*\]")
_CHAPTER = r"\d{2}[A-Z]?\.\d{2}\.\d{2}"
_COMAR = re.compile(rf"COMAR\s+({_CHAPTER})(?!\d)")
#: "COMAR 09.12.30 Workplace Violence Standards.": the rule's name follows its number.
_COMAR_NAME = re.compile(
    rf"COMAR\s+{_CHAPTER}\s+([^;]+?)(?=;|\.(?:\s|$)|,? (?:under|as published|to be) |$)", re.MULTILINE
)
_CHAPTER_START = re.compile(rf"^({_CHAPTER})\b")
_REGISTER_CITE = re.compile(r"\b(\d{2}):(\d{1,2})\s+Md\.\s*R\.")

_COMMENTS_END = re.compile(
    rf"comments?\b[^.]*?\b(?:accepted|received|submitted|sent)\b[^.]*?\b(?:through|until|by|no later than)\s+[^.]*?({_DATE})",
    _FLAGS,
)
_EFFECTIVE = re.compile(rf"Effective\s+Date:\s*({_DATE})", re.IGNORECASE)
_EMERGENCY_START = re.compile(rf"Emergency status (?:began|begins):?\s*({_DATE})", re.IGNORECASE)
_EMERGENCY_END = re.compile(
    rf"Emergency status (?:expires|has been extended to|will expire)(?: on)?:?\s*({_DATE})", re.IGNORECASE
)
_HEARING = re.compile(r"(?:^|(?<=[.?!] ))[^.?!]*\bpublic hearings?\b.*", _FLAGS)
_NO_HEARING = re.compile(r"no public hearing|hearing (?:has|have) not been scheduled", re.IGNORECASE)

#: A notice's headings, for the few that are given an ordinary paragraph class.
_HEADING_TEXT = re.compile(
    r"statement of purpose|estimate of economic impact|economic impact on small businesses|"
    r"impact on individuals with disabilities|opportunity for public comment|attorney general.s certification|"
    r"comparison to federal standards|open meeting|notice of [^.]{3,80}",
    re.IGNORECASE,
)

#: A rule proposed again takes comments like any proposal; its suffix stays ``R``.
_KINDS = {"P": "proposed", "F": "final", "E": "emergency", "W": "withdrawal", "R": "proposed"}


def _notice_type(heading: str, suffix: str) -> str:
    heading = heading.lower()
    if "notice of change" in heading:
        return "change"
    if "extension of emergency" in heading:
        return "emergency_extension"
    if "notice of withdrawal" in heading:
        return "withdrawal"
    # 26-115-E-F makes an emergency rule permanent, so the last letter decides.
    letters = [part for part in suffix.split("-") if part in _KINDS]
    return _KINDS[letters[-1]] if letters else "other"


class _Notice:
    """A notice being read: its header facts and the text of each of its parts."""

    def __init__(self, docket: str, suffix: str, heading: str, title: str | None, subtitle: str | None) -> None:
        self.docket = docket
        self.suffix = suffix
        self.heading = heading
        self.title = title
        self.subtitle = subtitle
        self.parts: dict[str, list[str]] = {"action": []}
        self.part: str | None = "action"
        self.names: list[str] = []
        self.anchor: str | None = None
        self.chapters: list[str] = []


def _names_and_anchor(fragment: str) -> tuple[list[str], str | None]:
    """Rule names from the level 4 contents fields in ``fragment``, and its first anchor."""
    marked = _strip(fragment.replace("<!--", " ").replace("-->", " "))
    names = [m["name"].strip() for m in _TC.finditer(marked) if _TC_LEVEL_4.search(m["switches"])]
    anchor = _ANCHOR.search(fragment) if names else None
    return names, anchor.group(1) if anchor else None


def _deadline(printed: str | None, published: str) -> tuple[str | None, str | None]:
    """The comment deadline and a flag, with a wrong year put right when the fix is plain.

    Notices published in December sometimes print the old year for a January
    deadline. A deadline before publication is impossible, so if the same day
    a year later falls 14 to 180 days after publication, that is the one meant.
    Any other odd date is returned as printed, with the shared flag for it.
    """
    flag = deadline_flag(printed, published)
    if printed and flag == BEFORE_PUBLICATION:
        try:
            fixed = date.fromisoformat(printed).replace(year=int(printed[:4]) + 1)
        except ValueError:  # February 29
            return printed, flag
        if 14 <= (fixed - date.fromisoformat(published)).days <= 180:
            return fixed.isoformat(), YEAR_CORRECTED
    return printed, flag


def _excerpt(paragraphs: list[str], limit: int = PURPOSE_MAX_CHARS) -> str | None:
    """Whole paragraphs up to ``limit`` characters, or the first one cut at a word."""
    kept: list[str] = []
    size = 0
    for text in paragraphs:
        if kept and size + len(text) > limit:
            break
        kept.append(text)
        size += len(text) + 1
    out = "\n".join(kept)
    if len(out) > limit:
        out = out[:limit].rsplit(" ", 1)[0].rstrip(" ,;:") + " ..."
    return out or None


def _record(notice: _Notice, issue: Issue) -> dict:
    action = " ".join(notice.parts["action"])
    comments = " ".join(notice.parts.get("comments", []))
    printed_match = _COMMENTS_END.search(comments)
    printed = iso_date(printed_match.group(1)) if printed_match else None
    end_date, flag = _deadline(printed, issue.published)

    chapters = list(dict.fromkeys(notice.chapters + _COMAR.findall(action)))
    names = notice.names or [m.strip() for m in _COMAR_NAME.findall("\n".join(notice.parts["action"]))]

    hearing = None if _NO_HEARING.search(comments) else _HEARING.search(comments)
    here = f"{issue.volume}:{issue.number}"
    prior = list(dict.fromkeys(f"{v}:{int(n)}" for v, n in _REGISTER_CITE.findall(" ".join(notice.parts["cites"]))))

    def first(pattern: re.Pattern[str]) -> str | None:
        m = pattern.search(action)
        return iso_date(m.group(1)) if m else None

    return {
        "notice_id": f"{issue.volume}-{issue.number:02d}-{notice.docket}-{notice.suffix}",
        "docket_number": notice.docket,
        "docket_suffix": notice.suffix,
        "notice_type": _notice_type(notice.heading, notice.suffix),
        "title": "; ".join(dict.fromkeys(names)) or None,
        "agency": notice.title,
        "subtitle": notice.subtitle,
        "comar_chapters": chapters,
        "action": _excerpt(notice.parts["action"]),
        "purpose": _excerpt(notice.parts.get("purpose", [])),
        "comment_end_date": end_date,
        "comment_end_date_flag": flag,
        "comment_end_date_printed": printed,
        "hearing": _excerpt([hearing.group(0)], 500) if hearing else None,
        "effective_date": first(_EFFECTIVE),
        "emergency_start_date": first(_EMERGENCY_START),
        "emergency_expires_date": first(_EMERGENCY_END),
        "prior_issues": [p for p in prior if p != here],
        "register_volume": issue.volume,
        "register_issue": issue.number,
        "register_date": issue.published,
        "url": issue.url + (f"#{notice.anchor}" if notice.anchor else ""),
    }


def _part_for(heading: str) -> str:
    lowered = heading.lower()
    if "statement of purpose" in lowered:
        return "purpose"
    if "opportunity for public comment" in lowered:
        return "comments"
    return "other"


def parse_issue(page: str, issue: Issue) -> list[dict]:
    """Every rulemaking notice in one issue, in page order."""
    in_rules = False
    title: str | None = None
    subtitle: str | None = None
    heading = ""
    # The chapter paragraph above a notice's heading, if that is what came last.
    lead: tuple[list[str], list[str], str | None] | None = None
    current: _Notice | None = None
    notices: list[_Notice] = []

    for attrs, body in _PARAGRAPH.findall(_SCRIPT_STYLE.sub("", page)):
        text = _visible_text(body)
        if not text:
            continue
        class_match = _CLASS.search(attrs)
        css = class_match.group(1) if class_match else ""

        # A heading now and then gets an ordinary class; it is still in capitals.
        if css in {"ST", "TI"} or (in_rules and _CAPITAL_HEADING.match(text)):
            if _SECTION.match(text) or _AFTER_NOTICES.match(text):
                in_rules = not _AFTER_NOTICES.match(text)
                title = subtitle = None
            elif m := _TITLE.match(text):
                title, subtitle = m.group(2), None
            elif m := _SUBTITLE.match(text):
                subtitle = m.group(1)
            if current:
                current.part = None
            lead = None
            continue
        if not in_rules:
            continue

        docket = _DOCKET.match(text)
        if not docket and (css == "Notice" or _HEADING_TEXT.fullmatch(text)):
            heading = text
            if current and current.part is not None and not text.lower().startswith("notice of"):
                current.part = _part_for(text)
            elif current:
                current.part = None
            continue
        if css == "CH":
            chapter = _CHAPTER_START.match(text)
            names, anchor = _names_and_anchor(body)
            lead = ([chapter.group(1)] if chapter else [], names, anchor)
            if current:
                current.part = None  # the rule text starts here
            continue
        if css == "AU":
            continue

        if docket:
            current = _Notice(docket.group(1), docket.group(2), heading, title, subtitle)
            current.parts["cites"] = []
            if lead:
                current.chapters, current.names, current.anchor = list(lead[0]), list(lead[1]), lead[2]
            notices.append(current)
            text = text[docket.end() :].strip()
        lead = None
        if current is None:
            continue
        if css.startswith("Sig") or css == "RT":
            current.part = None
            continue

        # Editor's notes come after the signature, and say where an emergency
        # rule's proposal ran, so citations are read from the whole notice.
        # Notes on documents incorporated by reference cite unrelated issues.
        if "incorporat" not in text.lower():
            current.parts["cites"].append(text)
        if current.part is None:
            continue
        if current.part == "action":
            names, anchor = _names_and_anchor(body)
            current.names += names
            current.anchor = current.anchor or anchor
        if text:
            current.parts.setdefault(current.part, []).append(text)

    if not notices:
        raise RegisterParseError(f"issue {issue.volume}:{issue.number} has no rulemaking notices")

    records: dict[str, dict] = {}
    for notice in notices:
        record = _record(notice, issue)
        base, n = record["notice_id"], 2
        while record["notice_id"] in records:
            record["notice_id"] = f"{base}-{n}"
            n += 1
        records[record["notice_id"]] = record
    return list(records.values())


# --------------------------------------------------------------------------- #
# Reader
# --------------------------------------------------------------------------- #


class MdRegisterReader(Reader):
    """Yields the notices of every issue that is new or due a second look.

    ``known`` is the ``(volume, issue)`` pairs already stored. An issue that
    can't be fetched or parsed is put in :attr:`errors` and skipped, so the
    others are still loaded and the caller can fail after publishing them. If
    the site refuses this client, the read stops there.
    :attr:`issues_read` lists the issues whose notices were all yielded.
    """

    def __init__(
        self,
        *,
        known: Collection[tuple[int, int]] = (),
        client: RegisterClient | None = None,
        refresh: int = REFRESH_ISSUES,
    ) -> None:
        self._known = set(known)
        self._client = client or RegisterClient()
        self._refresh = refresh
        self.issues_read: list[Issue] = []
        self.errors: list[str] = []

    def iter_records(self) -> Iterator[dict]:
        listed = parse_index(_decode(self._client.get(INDEX_URL).content))
        recent = set(listed[-self._refresh :]) if self._refresh else set()
        wanted = [i for i in listed if (i.volume, i.number) not in self._known or i in recent]
        logger.info("Maryland Register: {} issues listed, reading {}", len(listed), len(wanted))
        for issue in wanted:
            try:
                records = parse_issue(_decode(self._client.get(issue.url).content), issue)
            except RegisterBlocked as exc:
                logger.error("Maryland Register: stopping at {}:{}: {}", issue.volume, issue.number, exc)
                self.errors.append(str(exc))
                return
            except (RegisterUnavailable, RegisterParseError) as exc:
                logger.error("Maryland Register: skipping {}:{}: {}", issue.volume, issue.number, exc)
                self.errors.append(str(exc))
                continue
            logger.info("Maryland Register: {}:{} has {} notices", issue.volume, issue.number, len(records))
            self.issues_read.append(issue)
            yield from records
