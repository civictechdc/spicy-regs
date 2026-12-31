"""Reader for rulemaking notices in the District of Columbia Register (dcregs.dc.gov).

DC has no regulations.gov. Under its Administrative Procedure Act an agency
publishes a proposed rule in the weekly DC Register, takes comments itself
(usually for 30 days), and publishes the final rule there too. The Register's
site has no API or bulk file, so this reads its pages:

===================  ===========================================================
Issue                ``DCR/Issues/IssueDetailPage.aspx?issueID=N`` (its categories)
Category             ``DCR/Issues/IssueCategoryList.aspx?CategoryID=C&IssueID=N``
Notice               ``NoticeDetail.aspx?NoticeId=N147498`` (agency, chapters)
Document             ``DCR/Issues/IssueCategoryList.aspx?DownloadFile={GUID}``
===================  ===========================================================

Only categories with "Rulemaking" in their name are read. Council acts, hearing
notices, Mayor's orders and other notices are left alone.

What the site does, as observed in 2026-12:

- Issue IDs go up by one per issue, with some gaps: 1223 is December 25, 2026,
  while 1224 is a placeholder ("Vol.99 - No.99", January 01, 1900). Issues are
  set up weeks ahead, with a date but no categories.
- Lists hold a "Subject" that starts with the agency's name. The notice page
  gives the agency and the DCMR titles and chapters as separate fields.
- The comment deadline appears only in the notice's document, which is a Word
  file, and usually as a number of days after publication. Most are ``.docx``;
  the Housing Authority still sends the older ``.doc``.

Access
------
``robots.txt`` blocks nothing and sets no crawl delay. DC's site terms license
content under CC BY 3.0 and don't mention automated reading. Requests are spaced
:data:`REQUEST_DELAY_S` apart, and a routine run makes about a dozen, because
notices already stored are not fetched again. The site sits behind Cloudflare:
if that turns this client away the run fails and says so, and nothing here
tries to get around it.
"""

from __future__ import annotations

import html
import re
from collections.abc import Collection, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import date
from typing import NamedTuple
from urllib.parse import quote, urljoin

from loguru import logger

from spicy_regs.sources.base import Reader
from spicy_regs.sources.state_register import (
    RegisterBlocked,
    RegisterClient,
    RegisterParseError,
    RegisterUnavailable,
    UnreadableDocument,
    document_text,
    iso_date,
    strip_tags,
)

BASE_URL = "https://dcregs.dc.gov/Common/"

REQUEST_DELAY_S = 5.0

#: Where the first run starts: Vol. 73 No. 40, October 2, 2026.
FIRST_ISSUE_ID = 1211

#: Issues read again on every run, to pick up corrections to recent notices.
REREAD_ISSUES = 3

#: Stop after this many issue IDs in a row with nothing published.
MAX_EMPTY_ISSUES = 10

#: One bad notice is skipped and reported; this many in a row means the site is
#: down or its pages have changed, so the read stops.
MAX_FAILURES_IN_A_ROW = 3


class IssuePage(NamedTuple):
    volume: int
    issue: int
    #: ISO date, or None for a placeholder.
    register_date: str | None
    #: ``(category_id, name)`` for each category with notices.
    categories: list[tuple[int, str]]


class NoticeRow(NamedTuple):
    notice_id: str
    section_number: str | None
    title: str
    document_url: str | None


class NoticePage(NamedTuple):
    agency: str | None
    titles: list[str]
    chapters: list[str]


class StoredNotice(NamedTuple):
    """What the prior table holds for a notice; one that still matches is not fetched again."""

    title: str | None
    document_url: str | None
    document_read: bool


# --------------------------------------------------------------------------- #
# Page parsers (pure functions over page HTML)
# --------------------------------------------------------------------------- #

_FLAGS = re.IGNORECASE | re.DOTALL


def _absolute(href: str) -> str:
    """Absolute URL with the braces around a document's GUID percent-encoded."""
    return quote(urljoin(f"{BASE_URL}DCR/Issues/", html.unescape(href.strip())), safe=":/?=&%#")


def _by_id(page: str, element_id: str) -> str | None:
    """Text of the ``<span>`` or ``<a>`` with ``element_id``, or None when there is none."""
    m = re.search(rf'<(span|a)\b[^>]*\bid="{re.escape(element_id)}"[^>]*>(.*?)</\1>', page, _FLAGS)
    return strip_tags(m.group(2)) if m else None


def _list_items(page: str, element_id: str) -> list[str]:
    m = re.search(rf'<ul\b[^>]*\bid="{re.escape(element_id)}"[^>]*>(.*?)</ul>', page, _FLAGS)
    items = [strip_tags(li) for li in re.findall(r"<li[^>]*>(.*?)</li>", m.group(1), _FLAGS)] if m else []
    return [item for item in items if item]


def parse_issue(page: str, issue_id: int) -> IssuePage:
    """Parse an issue's page. A placeholder comes back with no date and no categories."""
    number = re.search(r"Vol\.\s*(\d+)\s*-\s*No\.\s*(\d+)", _by_id(page, "MainContent_lblVol") or "")
    if not number:
        raise RegisterParseError(f"issue {issue_id}: no volume and issue number")
    register_date = iso_date(_by_id(page, "MainContent_lblIssueDate"))
    if register_date and register_date < "1950":
        register_date = None
    links = re.findall(
        r'<a\b[^>]*\bid="MainContent_dl\w+_lnkBtnCat_\d+"[^>]*\bhref="[^"]*CategoryID=(\d+)[^"]*"[^>]*>(.*?)</a>',
        page,
        _FLAGS,
    )
    categories = [(int(category_id), strip_tags(name)) for category_id, name in links]
    if categories and not register_date:
        raise RegisterParseError(f"issue {issue_id}: has notices but no date")
    if not categories and "lnkBtnCat_" in page:
        raise RegisterParseError(f"issue {issue_id}: its category links could not be read")
    return IssuePage(int(number.group(1)), int(number.group(2)), register_date, categories)


def parse_category(page: str, label: str) -> list[NoticeRow]:
    """Parse the list of notices in one category of one issue."""
    prefix = "MainContent_rpt_RuleMakingList_"
    rows = []
    for index in re.findall(rf'\bid="{prefix}lnkNotice_(\d+)"', page):
        notice_id = _by_id(page, f"{prefix}lnkNotice_{index}")
        title = _by_id(page, f"{prefix}lblSubject_{index}")
        if not notice_id or not title:
            raise RegisterParseError(f"{label}: row {index} has no notice ID or subject")
        tag = re.search(rf'<a\b[^>]*\bid="{prefix}lnkFile_{index}"[^>]*>', page, _FLAGS)
        href = re.search(r'\bhref="([^"]*DownloadFile=[^"]+)"', tag.group(0), re.IGNORECASE) if tag else None
        rows.append(
            NoticeRow(
                notice_id=notice_id,
                section_number=_by_id(page, f"{prefix}lnkRule_{index}") or None,
                title=title,
                document_url=_absolute(href.group(1)) if href else None,
            )
        )
    if not rows:
        raise RegisterParseError(f"{label}: listed on the issue's page but holds no notices")
    return rows


def parse_notice(page: str, notice_id: str) -> NoticePage:
    """Parse a notice's own page for its agency and the DCMR titles and chapters it touches."""
    if notice_id not in (_by_id(page, "MainContent_lblHeader") or "").split():
        raise RegisterParseError(f"notice {notice_id}: not a page about this notice")
    return NoticePage(
        agency=_by_id(page, "MainContent_lnkAgencyName") or None,
        titles=_list_items(page, "MainContent_lstTitles"),
        chapters=_list_items(page, "MainContent_lstChapters"),
    )


# --------------------------------------------------------------------------- #
# Reader
# --------------------------------------------------------------------------- #


@dataclass
class DcRegisterReader(Reader):
    """Yields one dict per new or changed rulemaking notice, oldest issue first, then retries.

    If the site goes down or refuses us, the read stops, :attr:`error` says why,
    and what was already yielded stands. The next run picks up from the newest
    issue stored, so nothing is skipped.
    """

    client: RegisterClient = field(default_factory=lambda: RegisterClient(delay=REQUEST_DELAY_S))
    known: Mapping[str, StoredNotice] = field(default_factory=dict)
    #: The newest issue already stored, or None on the first run.
    newest_issue_id: int | None = None
    #: Older issues holding a notice whose document could not be read, to try again.
    retry_issue_ids: Collection[int] = ()
    today: date = field(default_factory=date.today)
    error: str | None = None
    issues_read: int = 0
    #: Notices (or categories) that could not be read and were skipped.
    failures: list[str] = field(default_factory=list)

    def iter_records(self) -> Iterator[dict]:
        try:
            yield from self._read()
        except (RegisterUnavailable, RegisterParseError) as exc:
            logger.error("DC Register: stopping early: {}", exc)
            self.error = str(exc)

    def _read(self) -> Iterator[dict]:
        issue_id = FIRST_ISSUE_ID
        if self.newest_issue_id is not None:
            issue_id = max(FIRST_ISSUE_ID, self.newest_issue_id - REREAD_ISSUES + 1)
        older = sorted(i for i in self.retry_issue_ids if i < issue_id)
        empty = 0
        while empty < MAX_EMPTY_ISSUES:
            issue = self._issue_page(issue_id)
            if issue.categories:
                empty = 0
                self.issues_read += 1
                yield from self._issue(issue_id, issue)
            elif issue.register_date and issue.register_date > self.today.isoformat():
                break  # set up ahead of time, not published yet
            else:
                empty += 1
            issue_id += 1
        for retry_id in older:  # last, so trouble here can't hold up new notices
            yield from self._issue(retry_id, self._issue_page(retry_id))
        logger.info("DC Register: read {} issues in {} requests", self.issues_read, self.client.requests)

    def _issue_page(self, issue_id: int) -> IssuePage:
        page = self.client.get(f"{BASE_URL}DCR/Issues/IssueDetailPage.aspx?issueID={issue_id}").text
        return parse_issue(page, issue_id)

    def _issue(self, issue_id: int, issue: IssuePage) -> Iterator[dict]:
        for category_id, category in issue.categories:
            if "rulemaking" not in category.lower():
                continue
            label = f"issue {issue_id}, {category}"
            url = f"{BASE_URL}DCR/Issues/IssueCategoryList.aspx?CategoryID={category_id}&IssueID={issue_id}"
            try:
                rows = parse_category(self.client.get(url).text, label)
            except RegisterParseError as exc:
                logger.warning("DC Register: {}", exc)
                self.failures.append(label)
                continue
            in_a_row = 0
            for row in rows:
                if self.known.get(row.notice_id) == StoredNotice(row.title, row.document_url, True):
                    continue
                try:
                    doc = self._notice(issue_id, issue, category, row)
                except RegisterBlocked:
                    raise
                except (RegisterParseError, RegisterUnavailable) as exc:
                    logger.warning("DC Register: skipping notice {}: {}", row.notice_id, exc)
                    self.failures.append(row.notice_id)
                    in_a_row += 1
                    if in_a_row == MAX_FAILURES_IN_A_ROW:
                        raise RegisterUnavailable(f"{in_a_row} notices in a row failed, the last with: {exc}") from exc
                else:
                    in_a_row = 0
                    yield doc

    def _notice(self, issue_id: int, issue: IssuePage, category: str, row: NoticeRow) -> dict:
        url = f"{BASE_URL}NoticeDetail.aspx?NoticeId={row.notice_id}"
        notice = parse_notice(self.client.get(url).text, row.notice_id)
        text = None
        if row.document_url:
            try:
                text = document_text(self.client.get(row.document_url).content)
            except UnreadableDocument as exc:
                logger.warning("DC Register: notice {}: {}", row.notice_id, exc)
        return {
            "notice_id": row.notice_id,
            "category": category,
            "title": row.title,
            "agency": notice.agency,
            "section_number": row.section_number,
            "dcmr_titles": notice.titles,
            "dcmr_chapters": notice.chapters,
            "register_issue_id": issue_id,
            "register_volume": issue.volume,
            "register_issue": issue.issue,
            "register_date": issue.register_date,
            "document_url": row.document_url,
            "text": text,
            "url": url,
        }
