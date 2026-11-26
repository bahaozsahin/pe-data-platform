"""Discover upstream files. Each source yields files with a revision marker."""
import os
import re
import time
from dataclasses import dataclass
from urllib.parse import urljoin

import httpx

ADV_BASE = "https://reports.adviserinfo.sec.gov/reports/foia"
FORM_D_PAGE = "https://www.sec.gov/dera/data/form-d"
SEC_DELAY_SECONDS = 0.2  # SEC allows at most 10 requests per second


@dataclass(frozen=True)
class RemoteFile:
    source: str
    name: str
    period: str
    version: str
    url: str
    size: int | None = None


def sec_headers() -> dict[str, str]:
    agent = os.environ.get("SEC_USER_AGENT", "").strip()
    if "@" not in agent:
        raise RuntimeError(
            "Set SEC_USER_AGENT in .env to '<app name> <contact email>'; sec.gov asks for a contact."
        )
    return {"User-Agent": agent}


def adv_headers() -> dict[str, str]:
    return {"User-Agent": "pe-data-platform/0.1"}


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
                    size=item["size"],
                )
            )
    if not found:
        raise ValueError("ADV catalogue contained no files; its format may have changed")
    return sorted(found, key=lambda f: f.period)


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
    return sorted(links.values(), key=lambda link: link[1])


def discover_form_d(start_year: int) -> list[RemoteFile]:
    found = []
    with httpx.Client(headers=sec_headers(), timeout=60, follow_redirects=True) as client:
        page = client.get(FORM_D_PAGE)
        page.raise_for_status()
        for name, period, url in parse_form_d_links(page.text, start_year):
            time.sleep(SEC_DELAY_SECONDS)
            head = client.head(url)
            head.raise_for_status()
            marker = head.headers.get("etag") or head.headers.get("last-modified")
            if not marker:
                raise ValueError(f"No revision marker (ETag/Last-Modified) for {url}")
            version = re.sub(r"[^0-9A-Za-z]+", "-", marker).strip("-")
            found.append(RemoteFile("form_d", name, period, version, url))
    return found
