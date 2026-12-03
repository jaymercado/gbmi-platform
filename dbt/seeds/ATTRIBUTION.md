# Lookup seeds

Four seed files of the folder hold reference data of other sources. Each file is small. The table names the source of each file and what differs from the source.

| Seed | Source | State of the source | What differs |
|---|---|---|---|
| `cameo_event_code.csv` | The GDELT Project, <https://www.gdeltproject.org/>: the lookup file <https://www.gdeltproject.org/data/lookups/CAMEO.eventcodes.txt> (12,157 bytes) | Read on 2026-12-01 | Commas in place of tabs, and the two names of the header line. The 310 codes and their descriptions are unchanged |
| `fips_country.csv` | The GDELT Project: the lookup file <https://www.gdeltproject.org/data/lookups/FIPS.country.txt> (4,268 bytes) | Read on 2026-12-01 | Commas in place of tabs, and a header line. The 274 codes and their names are unchanged |
| `sic_code.csv` | U.S. Securities and Exchange Commission, <https://www.sec.gov/>: the page "Standard Industrial Classification (SIC) Code List", <https://www.sec.gov/search-filings/standard-industrial-classification-sic-code-list> (109,398 bytes) | Read on 2026-12-03 with one request of the fair-access client of the host; the header `Last-Modified` of the answer names 2026-12-02 | A code has four digits, with a zero in front where the page writes three. The 444 codes, their offices and their industry titles are unchanged |
| `sic_division.csv` | U.S. Department of Labor, Occupational Safety and Health Administration: the Standard Industrial Classification (SIC) Manual, <https://www.osha.gov/data/sic-manual> | Read on 2026-12-01 | The ten divisions of the manual, each with the first and the last major group of the division |

**Terms of GDELT.** GDELT makes its data available for unlimited and unrestricted use, and permits redistribution, provided that the GDELT Project is cited and linked (<https://www.gdeltproject.org/about.html#termsofuse>).

**The SEC.** The project uses public data of the EDGAR system. The project is not affiliated with, endorsed by or sponsored by the SEC.

**The country codes are FIPS 10-4 codes, not ISO 3166 codes.** GDELT codes the place of an event with FIPS 10-4: `CH` is China and `SZ` is Switzerland. A chart which shows the bare code misleads a reader, so the dimension `dim_country` gives each code its name.

## How the files are built

```bash
uv run python tools/build_lookup_seeds.py gdelt --cameo CAMEO.eventcodes.txt --fips FIPS.country.txt
uv run python tools/build_lookup_seeds.py sic-from-page sic-code-list-2026-12-03.html
uv run python tools/build_lookup_seeds.py check
```

The first command reads the two lookup files of GDELT. The second command reads the recorded page of the SIC code list: the raw page is the object `artifacts/sec/sic-code-list-2026-12-03.html` of the ops bucket. The third command holds the four files against their rules: every code once, every SIC code in a division of the manual and with an office, every event code under a root code.

A stack without the recorded page can build the SIC seed from its newest company snapshot, with an empty office column: `make toolbox CMD="python tools/build_lookup_seeds.py sic-from-snapshot"`. The seed came from the company snapshot of 2026-11-28 until the page was recorded.
