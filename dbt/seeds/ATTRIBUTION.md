# Lookup seeds

Four seed files of the folder hold reference data of other sources. Each file is small. The table names the source of each file and what differs from the source.

| Seed | Source | State of the source | What differs |
|---|---|---|---|
| `cameo_event_code.csv` | The GDELT Project, <https://www.gdeltproject.org/>: the lookup file <https://www.gdeltproject.org/data/lookups/CAMEO.eventcodes.txt> (12,157 bytes) | Read on 2026-12-01 | Commas in place of tabs, and the two names of the header line. The 310 codes and their descriptions are unchanged |
| `fips_country.csv` | The GDELT Project: the lookup file <https://www.gdeltproject.org/data/lookups/FIPS.country.txt> (4,268 bytes) | Read on 2026-12-01 | Commas in place of tabs, and a header line. The 274 codes and their names are unchanged |
| `sic_code.csv` | U.S. Securities and Exchange Commission, EDGAR, <https://www.sec.gov/>: the SIC code and the description of the code in the company data of EDGAR | The company snapshot of 2026-11-28 with 7,988 companies | One row for each of the 400 codes which a company of the snapshot carries, with the description of the code. The column `office` is empty: the SIC code list of the SEC is not recorded yet (week 4 plan, §3.3) |
| `sic_division.csv` | U.S. Department of Labor, Occupational Safety and Health Administration: the Standard Industrial Classification (SIC) Manual, <https://www.osha.gov/data/sic-manual> | Read on 2026-12-01 | The ten divisions of the manual, each with the first and the last major group of the division |

**Terms of GDELT.** GDELT makes its data available for unlimited and unrestricted use, and permits redistribution, provided that the GDELT Project is cited and linked (<https://www.gdeltproject.org/about.html#termsofuse>).

**The SEC.** The project uses public data of the EDGAR system. The project is not affiliated with, endorsed by or sponsored by the SEC.

**The country codes are FIPS 10-4 codes, not ISO 3166 codes.** GDELT codes the place of an event with FIPS 10-4: `CH` is China and `SZ` is Switzerland. A chart which shows the bare code misleads a reader, so the dimension `dim_country` gives each code its name.

## How the files are built

```bash
uv run python tools/build_lookup_seeds.py gdelt --cameo CAMEO.eventcodes.txt --fips FIPS.country.txt
make toolbox CMD="python tools/build_lookup_seeds.py sic-from-snapshot"
uv run python tools/build_lookup_seeds.py check
```

The first command reads the two lookup files of GDELT. The second command runs in the toolbox of a stack and reads the newest company snapshot of the stack. The third command holds the four files against their rules: every code once, every SIC code in a division of the manual, every event code under a root code.
