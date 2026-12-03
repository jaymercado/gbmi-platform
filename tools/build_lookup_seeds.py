"""Build the lookup seeds of the news marts (week 4 plan 3.3; WP-07 step 1).

Three seeds are built from files of their source; the fourth is written once:

* ``cameo_event_code.csv`` from the lookup file ``CAMEO.eventcodes.txt`` of GDELT: one header
  line, then one line for each event code, with a tab between the code and the description.
* ``fips_country.csv`` from the lookup file ``FIPS.country.txt`` of GDELT: no header line, one
  line for each FIPS 10-4 country code, with a tab between the code and the name.
* ``sic_code.csv`` from the recorded SIC code list page of the SEC: one table with the code,
  the office of the SEC and the industry title. The command ``sic-from-snapshot`` is the
  fallback of the week 4 plan 3.3 for a stack without the recorded page: the codes of the
  newest company snapshot, with an empty office column.
* ``sic_division.csv`` holds the ten divisions of the SIC manual and is no output of the tool;
  the command ``check`` reads the file.

``dbt/seeds/ATTRIBUTION.md`` names the source and the day of each file.

Usage:
    uv run python tools/build_lookup_seeds.py gdelt --cameo FILE --fips FILE
    uv run python tools/build_lookup_seeds.py sic-from-page FILE
    make toolbox CMD="python tools/build_lookup_seeds.py sic-from-snapshot"
    uv run python tools/build_lookup_seeds.py check
"""

from __future__ import annotations

import argparse
import csv
import io
import re
import sys
from collections import Counter, defaultdict
from collections.abc import Iterable, Sequence
from html.parser import HTMLParser
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
SEEDS = REPO / "dbt" / "seeds"

CAMEO_FILE, CAMEO_HEADER = "cameo_event_code.csv", ("event_code", "description")
FIPS_FILE, FIPS_HEADER = "fips_country.csv", ("country_code", "country_name")
SIC_FILE, SIC_HEADER = "sic_code.csv", ("sic", "office", "industry_title")
DIVISION_FILE = "sic_division.csv"
DIVISION_HEADER = ("division", "division_title", "first_major_group", "last_major_group")

#: The header line of the lookup file of GDELT.
CAMEO_SOURCE_HEADER = ("CAMEOEVENTCODE", "EVENTDESCRIPTION")
_EVENT_CODE = re.compile(r"[0-9]{2,4}")
_COUNTRY_CODE = re.compile(r"[A-Z]{2}")
_SIC = re.compile(r"[0-9]{4}")
#: The header of the table of the SIC code list page of the SEC, and a code as the page writes
#: the code: without a zero in front.
PAGE_HEADER = ("SIC Code", "Office", "Industry Title")
_PAGE_CODE = re.compile(r"[0-9]{3,4}")
#: A cell which the seed reader of dbt takes for a missing value.
_READ_AS_MISSING = frozenset({"", "na", "n/a", "none", "null", "."})


class SeedError(ValueError):
    """A lookup file or a seed breaks a rule; the message names the file and the line."""


def _pairs(text: str, name: str) -> list[tuple[str, str]]:
    """The two cells of each line of a tab-separated lookup file, without the line ends."""
    pairs = []
    for number, line in enumerate(text.splitlines(), start=1):
        if not line.strip():
            continue
        cells = line.split("\t")
        if len(cells) != 2:
            raise SeedError(f"{name}, line {number}: not two cells with one tab between them")
        code, label = cells[0].strip(), " ".join(cells[1].split())
        if label.lower() in _READ_AS_MISSING or code.lower() in _READ_AS_MISSING:
            raise SeedError(f"{name}, line {number}: a cell is empty or reads as a missing value")
        pairs.append((code, label))
    return pairs


def _unique(pairs: Sequence[tuple[str, str]], name: str) -> None:
    repeated = [code for code, count in Counter(code for code, _ in pairs).items() if count > 1]
    if repeated:
        raise SeedError(f"{name}: the codes {sorted(repeated)} stand in two lines")


def cameo_rows(text: str) -> list[tuple[str, str]]:
    """The event codes of the lookup file of GDELT, in the order of the file."""
    pairs = _pairs(text, "the CAMEO file")
    if not pairs or pairs[0] != CAMEO_SOURCE_HEADER:
        raise SeedError("the CAMEO file does not start with the header line of GDELT")
    rows = pairs[1:]
    for code, _ in rows:
        if not _EVENT_CODE.fullmatch(code):
            raise SeedError(f"the CAMEO file: {code!r} is no code of two to four digits")
    _unique(rows, "the CAMEO file")
    roots = {code for code, _ in rows if len(code) == 2}
    orphans = sorted(code for code, _ in rows if code[:2] not in roots)
    if orphans:
        raise SeedError(f"the CAMEO file: the codes {orphans} have no root code in the file")
    return rows


def fips_rows(text: str) -> list[tuple[str, str]]:
    """The country codes of the lookup file of GDELT, in the order of the file."""
    rows = _pairs(text, "the FIPS file")
    for code, _ in rows:
        if not _COUNTRY_CODE.fullmatch(code):
            raise SeedError(f"the FIPS file: {code!r} is no code of two capital letters")
    _unique(rows, "the FIPS file")
    return rows


def sic_rows(companies: Iterable[tuple[str | None, str | None]]) -> list[tuple[str, str, str]]:
    """The rows of the SIC seed from the code and the description of each company.

    A code takes the description which the most companies carry; the smaller text decides
    between two with the same number. A company without a code, a code without a description
    and the code 0000 give no row: the company dimension shows such a company as not
    classified. The office of the SEC is not known from a company and stays empty.
    """
    texts: dict[str, Counter[str]] = defaultdict(Counter)
    for sic, description in companies:
        code, text = (sic or "").strip(), " ".join((description or "").split())
        if not code or not text or code == "0000":
            continue
        if not _SIC.fullmatch(code):
            raise SeedError(f"the company snapshot: {code!r} is no SIC code of four digits")
        texts[code][text] += 1
    rows = []
    for code in sorted(texts):
        (text, _), *_ = sorted(texts[code].items(), key=lambda item: (-item[1], item[0]))
        rows.append((code, "", text))
    return rows


class _TableRows(HTMLParser):
    """The rows of the tables of a page: the text of each cell, with single spaces."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.rows: list[list[str]] = []
        self._row: list[str] | None = None
        self._cell: list[str] | None = None

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag == "tr":
            self._row = []
        elif tag in ("td", "th") and self._row is not None:
            self._cell = []

    def handle_endtag(self, tag: str) -> None:
        if tag in ("td", "th") and self._row is not None and self._cell is not None:
            self._row.append(" ".join("".join(self._cell).split()))
            self._cell = None
        elif tag == "tr" and self._row is not None:
            self.rows.append(self._row)
            self._row = None

    def handle_data(self, data: str) -> None:
        if self._cell is not None:
            self._cell.append(data)


def page_rows(text: str) -> list[tuple[str, str, str]]:
    """The rows of the SIC seed from the SIC code list page of the SEC, in the order of the codes.

    The page holds one table with the header "SIC Code", "Office" and "Industry Title". The
    page writes a code without a zero in front ("100"); the seed writes four digits. The
    office and the title stay as the page gives them.
    """
    parser = _TableRows()
    parser.feed(text)
    if list(PAGE_HEADER) not in parser.rows:
        raise SeedError(f"the SIC page holds no table with the header {', '.join(PAGE_HEADER)}")
    rows = []
    for number, cells in enumerate(parser.rows[parser.rows.index(list(PAGE_HEADER)) + 1 :], 1):
        if len(cells) != len(PAGE_HEADER):
            raise SeedError(f"the SIC page, row {number}: not three cells")
        code, office, title = cells
        if not _PAGE_CODE.fullmatch(code):
            raise SeedError(
                f"the SIC page, row {number}: {code!r} is no code of three or four digits"
            )
        if office.lower() in _READ_AS_MISSING or title.lower() in _READ_AS_MISSING:
            raise SeedError(
                f"the SIC page, row {number}: the code {code} has no office or no title"
            )
        rows.append((code.zfill(4), office, title))
    if not rows:
        raise SeedError("the SIC page holds no code")
    _unique([(code, title) for code, _, title in rows], "the SIC page")
    return sorted(rows)


def snapshot_companies() -> tuple[str, list[tuple[str | None, str | None]]]:
    """The newest snapshot date of the stack and the SIC code and description of each company.

    Runs in the toolbox of a stack: the function reads the silver table sec_company_snapshot.
    """
    from gbmi.config import get_settings
    from gbmi.lake.catalog import load_lake_catalog
    from gbmi.lake.tables import SEC_COMPANY_SNAPSHOT

    settings = get_settings()
    table = load_lake_catalog(settings).load_table(
        (settings.silver_namespace, SEC_COMPANY_SNAPSHOT)
    )
    rows = table.scan(selected_fields=("snapshot_date", "sic", "sic_description")).to_arrow()
    days = rows.column("snapshot_date").to_pylist()
    if not days:
        raise SeedError("the stack holds no company snapshot")
    newest = max(days)
    codes = rows.column("sic").to_pylist()
    texts = rows.column("sic_description").to_pylist()
    kept = [(sic, text) for day, sic, text in zip(days, codes, texts, strict=True) if day == newest]
    return newest.isoformat(), kept


def seed_text(header: Sequence[str], rows: Iterable[Sequence[str]]) -> str:
    stream = io.StringIO()
    writer = csv.writer(stream, lineterminator="\n")
    writer.writerow(header)
    writer.writerows(rows)
    return stream.getvalue()


def _read(path: Path, header: Sequence[str]) -> list[dict[str, str]]:
    with path.open(encoding="utf-8", newline="") as stream:
        reader = csv.DictReader(stream)
        if tuple(reader.fieldnames or ()) != tuple(header):
            raise SeedError(f"{path.name}: the header is not {','.join(header)}")
        return list(reader)


def divisions(seeds: Path = SEEDS) -> dict[int, str]:
    """The division of each major group of the SIC manual, from the seed of the divisions."""
    by_group: dict[int, str] = {}
    letters = []
    for row in _read(seeds / DIVISION_FILE, DIVISION_HEADER):
        first, last = int(row["first_major_group"]), int(row["last_major_group"])
        if not (1 <= first <= last <= 99) or not row["division_title"].strip():
            raise SeedError(f"{DIVISION_FILE}: division {row['division']} has no title or range")
        letters.append(row["division"])
        for group in range(first, last + 1):
            if group in by_group:
                raise SeedError(f"{DIVISION_FILE}: major group {group} lies in two divisions")
            by_group[group] = row["division"]
    if letters != sorted(set(letters)) or not all(re.fullmatch("[A-Z]", name) for name in letters):
        raise SeedError(f"{DIVISION_FILE}: the divisions are not single letters in order")
    return by_group


def check(seeds: Path = SEEDS) -> dict[str, int]:
    """Read the four seeds and hold each against its rules; give the rows of each seed."""
    cameo = _read(seeds / CAMEO_FILE, CAMEO_HEADER)
    cameo_rows(
        "\t".join(CAMEO_SOURCE_HEADER)
        + "\n"
        + "".join(f"{row['event_code']}\t{row['description']}\n" for row in cameo)
    )
    fips = _read(seeds / FIPS_FILE, FIPS_HEADER)
    fips_rows("".join(f"{row['country_code']}\t{row['country_name']}\n" for row in fips))
    by_group = divisions(seeds)
    sic = _read(seeds / SIC_FILE, SIC_HEADER)
    codes = [row["sic"] for row in sic]
    for row in sic:
        if (
            not _SIC.fullmatch(row["sic"])
            or row["industry_title"].strip().lower() in _READ_AS_MISSING
        ):
            raise SeedError(f"{SIC_FILE}: {row['sic']!r} is no code of four digits with a title")
        if int(row["sic"][:2]) not in by_group:
            raise SeedError(f"{SIC_FILE}: the major group of {row['sic']} lies in no division")
    if codes != sorted(set(codes)):
        raise SeedError(f"{SIC_FILE}: the codes are not in order, or a code stands twice")
    # The seed from the page names an office for every code; the fallback seed names none.
    with_office = [row["sic"] for row in sic if row["office"].strip()]
    if with_office and len(with_office) != len(sic):
        raise SeedError(f"{SIC_FILE}: {len(sic) - len(with_office)} codes have no office")
    return {
        CAMEO_FILE: len(cameo),
        FIPS_FILE: len(fips),
        SIC_FILE: len(sic),
        DIVISION_FILE: len(set(by_group.values())),
    }


def main(arguments: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    commands = parser.add_subparsers(dest="command", required=True)
    gdelt = commands.add_parser("gdelt", help="the two seeds from the lookup files of GDELT")
    gdelt.add_argument("--cameo", type=Path, required=True, help="CAMEO.eventcodes.txt")
    gdelt.add_argument("--fips", type=Path, required=True, help="FIPS.country.txt")
    page = commands.add_parser("sic-from-page", help="the SIC seed from the recorded SIC page")
    page.add_argument("page", type=Path, help="the recorded page of the SIC code list")
    commands.add_parser("sic-from-snapshot", help="the SIC seed from the company snapshot")
    commands.add_parser("check", help="hold the four seeds against their rules")
    for command in commands.choices.values():
        command.add_argument("--seeds", type=Path, default=SEEDS, help="the seed folder")
    options = parser.parse_args(arguments)
    try:
        if options.command == "gdelt":
            cameo = cameo_rows(options.cameo.read_text(encoding="utf-8"))
            fips = fips_rows(options.fips.read_text(encoding="utf-8"))
            (options.seeds / CAMEO_FILE).write_text(
                seed_text(CAMEO_HEADER, cameo), encoding="utf-8"
            )
            (options.seeds / FIPS_FILE).write_text(seed_text(FIPS_HEADER, fips), encoding="utf-8")
            print(f"{CAMEO_FILE}: {len(cameo)} codes; {FIPS_FILE}: {len(fips)} codes")
        elif options.command == "sic-from-page":
            rows = page_rows(options.page.read_text(encoding="utf-8"))
            (options.seeds / SIC_FILE).write_text(seed_text(SIC_HEADER, rows), encoding="utf-8")
            print(f"{SIC_FILE}: {len(rows)} codes from the page {options.page.name}")
        elif options.command == "sic-from-snapshot":
            day, companies = snapshot_companies()
            rows = sic_rows(companies)
            (options.seeds / SIC_FILE).write_text(seed_text(SIC_HEADER, rows), encoding="utf-8")
            print(f"{SIC_FILE}: {len(rows)} codes from the {len(companies)} companies of {day}")
        else:
            for name, count in check(options.seeds).items():
                print(f"{name}: {count}")
    except SeedError as error:
        print(f"error: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
