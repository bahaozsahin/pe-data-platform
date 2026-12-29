"""Discover upstream files. Each source yields files with a revision marker."""
import os
import re
import time
from dataclasses import dataclass
from datetime import datetime
from email.utils import parsedate_to_datetime
from urllib.parse import urljoin

import httpx
from tenacity import retry, retry_if_exception, stop_after_attempt, wait_exponential

ADV_BASE = "https://reports.adviserinfo.sec.gov/reports/foia"
FORM_D_PAGE = "https://www.sec.gov/dera/data/form-d"
SEC_DELAY_SECONDS = 0.2  # SEC allows at most 10 requests per second


def _transient(err: BaseException) -> bool:
    if isinstance(err, httpx.HTTPStatusError):
        return err.response.status_code == 429 or err.response.status_code >= 500
    return isinstance(err, httpx.TransportError)


retry_request = retry(
    retry=retry_if_exception(_transient),
    stop=stop_after_attempt(4),
    wait=wait_exponential(min=2, max=60),
    reraise=True,
)


@dataclass(frozen=True)
class RemoteFile:
    source: str
    name: str
    period: str
    version: str
    url: str
    marker_type: str
    marker: str
    modified_at: datetime | None
    size: int | None = None


def _modified_at(value: str | None, *, http_date: bool = False) -> datetime | None:
    if not value:
        return None
    try:
        stamp = parsedate_to_datetime(value) if http_date else datetime.fromisoformat(value)
    except (ValueError, OverflowError):
        return None
    # A timezone-free catalogue time cannot establish an absolute instant.
    return stamp if stamp.utcoffset() is not None else None


def sec_headers() -> dict[str, str]:
    agent = os.environ.get("SEC_USER_AGENT", "").strip()
    if "@" not in agent:
        raise RuntimeError(
            "Set SEC_USER_AGENT in .env to '<app name> <contact email>'; sec.gov asks for a contact."
        )
    return {"User-Agent": agent}


def adv_headers() -> dict[str, str]:
    return {"User-Agent": "pe-data-platform/1.0"}


def _one_file_per_period(periods: list[tuple[str, str]]) -> None:
    """Each period holds one file, so a second one would silently replace the first."""
    names = {}
    for period, name in periods:
        if names.setdefault(period, name) != name:
            raise ValueError(f"Two files for {period}: {names[period]} and {name}")


def parse_adv_catalogue(catalogue: dict, start_year: int) -> list[RemoteFile]:
    found = []
    for year, entry in catalogue["advFilingData"].items():
        if not year.isdigit() or int(year) < start_year:
            continue
        for item in entry.get("files", []):
            match = re.fullmatch(r"ADV_Filing_Data_(\d{4})(\d{2})\d{2}_\d{8}\.zip", item["fileName"])
            if not match:
                raise ValueError(f"Unexpected ADV file name: {item['fileName']}")
            # Upstream republishes old months, so the name alone is not an identity.
            stamp = re.sub(r"\D", "", item["uploadedOn"])
            found.append(
                RemoteFile(
                    source="form_adv",
                    name=item["fileName"],
                    period=f"{match[1]}-{match[2]}",
                    version=f"{stamp}-{item['size']}",
                    url=f"{ADV_BASE}/advFilingData/{year}/{item['fileName']}",
                    marker_type="uploaded_on",
                    marker=item["uploadedOn"],
                    modified_at=_modified_at(item["uploadedOn"]),
                    size=item["size"],
                )
            )
    if not found:
        raise ValueError("ADV catalogue contained no files; its format may have changed")
    _one_file_per_period([(f.period, f.name) for f in found])
    return sorted(found, key=lambda f: f.period)


@retry_request
def discover_adv(start_year: int) -> list[RemoteFile]:
    resp = httpx.get(f"{ADV_BASE}/reports_metadata.json", headers=adv_headers(), timeout=60)
    resp.raise_for_status()
    return parse_adv_catalogue(resp.json(), start_year)


def parse_form_d_links(html: str, start_year: int) -> list[tuple[str, str, str]]:
    links = {}
    for href in re.findall(r'href="([^"]+?_d(?:_\d+)?\.zip)"', html, flags=re.IGNORECASE):
        name = href.rsplit("/", 1)[-1].lower()
        match = re.match(r"(\d{4})q([1-4])_d", name)
        if match and int(match[1]) >= start_year:
            links[name] = (name, f"{match[1]}-Q{match[2]}", urljoin(FORM_D_PAGE, href))
    if not links:
        raise ValueError("No Form D archives found; the page layout may have changed")
    _one_file_per_period([(period, name) for name, period, _ in links.values()])
    return sorted(links.values(), key=lambda link: link[1])


def form_d_file(name: str, period: str, url: str, headers: httpx.Headers) -> RemoteFile:
    etag = headers.get("etag")
    modified = headers.get("last-modified")
    marker = etag or modified
    if not marker:
        raise ValueError(f"No revision marker (ETag/Last-Modified) for {url}")
    version = re.sub(r"[^0-9A-Za-z]+", "-", marker).strip("-")
    if not version:
        raise ValueError(f"Empty normalized revision for {url}")
    return RemoteFile(
        source="form_d", name=name, period=period, version=version, url=url,
        marker_type="etag" if etag else "last_modified", marker=marker,
        modified_at=_modified_at(modified, http_date=True),
    )


@dataclass(frozen=True)
class DiscoveryFailure:
    file_name: str
    period: str
    reason: str


@dataclass(frozen=True)
class DiscoveryResult:
    files: tuple[RemoteFile, ...]
    failures: tuple[DiscoveryFailure, ...]


@retry_request
def _form_d_page(client: httpx.Client) -> str:
    page = client.get(FORM_D_PAGE)
    page.raise_for_status()
    return page.text


@retry_request
def _form_d_head(client: httpx.Client, url: str) -> httpx.Headers:
    time.sleep(SEC_DELAY_SECONDS)
    head = client.head(url)
    head.raise_for_status()
    return head.headers


def discover_form_d(start_year: int) -> DiscoveryResult:
    found, failures = [], []
    with httpx.Client(headers=sec_headers(), timeout=60, follow_redirects=True) as client:
        for name, period, url in parse_form_d_links(_form_d_page(client), start_year):
            try:
                headers = _form_d_head(client, url)
                found.append(form_d_file(name, period, url, headers))
            except httpx.HTTPStatusError as exc:
                failures.append(DiscoveryFailure(name, period, f"HTTP {exc.response.status_code}"))
            except (httpx.RequestError, ValueError) as exc:
                reason = "Invalid revision marker" if isinstance(exc, ValueError) else type(exc).__name__
                failures.append(DiscoveryFailure(name, period, reason))
    return DiscoveryResult(tuple(found), tuple(failures))
