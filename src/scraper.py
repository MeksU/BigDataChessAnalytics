import json
import re
from typing import Any

import requests
from bs4 import BeautifulSoup

from src.config import PROJECT_ROOT

WIKI_ECO_URL = "https://en.wikipedia.org/wiki/List_of_chess_openings"
BACKUP_PATH = PROJECT_ROOT / "output" / "scraped_eco_catalog.json"

ECO_VOLUMES = {
    "A": "Flank Openings",
    "B": "Semi-Open Games (other than French Defense)",
    "C": "Open Games and the French Defense",
    "D": "Closed Games and Semi-Closed Games",
    "E": "Indian Defenses",
}

ECO_CODE_RE = re.compile(r"^[A-E]\d{2}$")
FOOTNOTE_RE = re.compile(r"\[\s*\d+\s*\]|\[citation needed\]", re.IGNORECASE)


def _clean_text(text: str) -> str:
    text = FOOTNOTE_RE.sub("", text)
    text = text.replace("\xa0", " ").replace("\u2013", "-").replace("\u2014", "-")
    return re.sub(r"\s+", " ", text).strip()


def _extract_cell_text(cell, preserve_variants: bool = False) -> str:
    cell_copy = BeautifulSoup(str(cell), "html.parser")
    for tag in cell_copy.find_all(["sup", "style", "script"]):
        tag.decompose()
    for hidden in cell_copy.find_all(style=re.compile(r"display\s*:\s*none", re.IGNORECASE)):
        hidden.decompose()
    for sortkey in cell_copy.find_all(class_=re.compile(r"sortkey", re.IGNORECASE)):
        sortkey.decompose()

    if preserve_variants:
        for br in cell_copy.find_all("br"):
            br.replace_with("\n")
        for p in cell_copy.find_all("p"):
            p.insert_after("\n")
        raw_lines = [_clean_text(part) for part in cell_copy.get_text().splitlines()]
        seen: list[str] = []
        for ln in raw_lines:
            if ln and ln not in seen:
                seen.append(ln)
        return " | ".join(seen)

    return _clean_text(cell_copy.get_text(" ", strip=True))


def _extract_wiki_url(cell) -> str:
    for a_tag in cell.find_all("a", href=True):
        href = a_tag["href"].strip()
        if href.startswith("https://en.wikipedia.org/wiki/"):
            return href
        if href.startswith("//en.wikipedia.org/wiki/"):
            return "https:" + href
        if href.startswith("/wiki/") and not href.startswith("/wiki/File:"):
            return "https://en.wikipedia.org" + href
    return ""


def scrape_eco_encyclopedia(timeout: int = 20) -> list[dict[str, Any]]:
    """Scrape the complete ECO table (A00-E99) from Wikipedia's List of chess openings."""
    headers = {
        "User-Agent": (
            "BigDataChessAnalytics/1.0 "
            "(Academic Big Data project; Python requests + BeautifulSoup4)"
        )
    }
    resp = requests.get(WIKI_ECO_URL, headers=headers, timeout=timeout)
    resp.raise_for_status()

    soup = BeautifulSoup(resp.text, "html.parser")
    content = soup.find("div", id="mw-content-text") or soup

    records_by_eco: dict[str, dict[str, Any]] = {}

    for table in content.find_all("table"):
        carried_name = ""
        carried_url = ""
        current_volume = ""

        for tr in table.find_all("tr"):
            cells = tr.find_all(["td", "th"])
            if len(cells) < 2:
                continue

            code_text = _extract_cell_text(cells[0]).upper()
            if not ECO_CODE_RE.match(code_text):
                # Reset carried opening on volume/section headers
                carried_name = ""
                carried_url = ""
                continue

            volume_letter = code_text[0]
            if volume_letter != current_volume:
                current_volume = volume_letter
                carried_name = ""
                carried_url = ""

            moves_text = _extract_cell_text(cells[1], preserve_variants=True)

            opening_name = ""
            wiki_url = ""
            if len(cells) >= 3:
                article_cell = cells[2]
                opening_name = _extract_cell_text(article_cell)
                wiki_url = _extract_wiki_url(article_cell)

            if opening_name:
                carried_name = opening_name
                carried_url = wiki_url or _extract_wiki_url(cells[1])
            else:
                # Wikipedia leaves cells[2] empty for subsequent sub-codes of the same opening family
                opening_name = carried_name
                wiki_url = carried_url or _extract_wiki_url(cells[1])

            records_by_eco[code_text] = {
                "_id": code_text,
                "eco": code_text,
                "volume": volume_letter,
                "volume_name": ECO_VOLUMES.get(volume_letter, "Unknown"),
                "name": opening_name or f"ECO {code_text}",
                "moves": moves_text,
                "wiki_url": wiki_url,
                "source_url": WIKI_ECO_URL,
            }

    records = [records_by_eco[k] for k in sorted(records_by_eco.keys())]

    if len(records) < 400:
        raise RuntimeError(
            f"Scraper zwrocil tylko {len(records)} kodow ECO (oczekiwano >= 400). "
            "Nie nadpisuje lokalnej kopii zapasowej."
        )

    BACKUP_PATH.parent.mkdir(parents=True, exist_ok=True)
    BACKUP_PATH.write_text(
        json.dumps(records, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return records


def load_backup_eco_catalog() -> list[dict[str, Any]]:
    if not BACKUP_PATH.exists():
        raise FileNotFoundError(f"Brak pliku kopii zapasowej: {BACKUP_PATH}")
    return json.loads(BACKUP_PATH.read_text(encoding="utf-8"))


if __name__ == "__main__":
    data = scrape_eco_encyclopedia()
    with_urls = sum(1 for r in data if r["wiki_url"])
    fallback_names = sum(1 for r in data if r["name"].startswith("ECO "))
    print(f"Zeskrapowano {len(data)} kodow ECO (linki wiki: {with_urls}, fallback nazw: {fallback_names}).")
    for sample in data[:6]:
        print(" ", sample)
