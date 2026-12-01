# Labelling sheets for the entity-resolution gold set

Entity resolution is the centrepiece of the platform, and its precision is only as credible as the labelled sample it is measured on (blueprint §8.8). The first sheet was drawn and labelled in week 1, so that 200 labels exist when phase P3 needs them (risk R25).

## `gold_sheet_v0.csv`

| | |
|---|---|
| Drawn by | `benchmarks/source_profile/sample_org_strings.py`. A new draw, written to another path with `--out`, reproduces the first eight columns byte for byte. The script does not overwrite a sheet with labels |
| Source | Eight GDELT 2.0 GKG slots, 2026-11-25 08:00–09:45 UTC, each verified against the size and MD5 in the master file list |
| Population | 7,549 records; 5,612 (74.3%) name at least one organisation; 7,650 distinct organisation strings |
| Sample | 200 strings: the 100 with the most documents (stratum `top`, 20 to 461 documents each) and 100 drawn at random from the rest with seed 20261125 (stratum `random`) |
| Shown for a label | The string exactly as GDELT gives it, the number of documents that mention it, and up to five article titles |
| Labelled | All 200 strings, on 2026-11-26 — see [The labels of 2026-11-26](#the-labels-of-2026-11-26) |

The sheet is **blind by construction**: no matching system exists yet, so nothing but the string and the titles can influence a label. The strata of blueprint §8.8 (ambiguous short names, subsidiaries and brands, non-companies) are drawn in phase P3 by the real `gbmi er sample-gold` command; these 200 labels count towards the MVP's 200.

## How to label

Fill in three columns. Leave the others untouched.

| Column | Value |
|---|---|
| `label` | One of the four labels below |
| `cik` | The SEC Central Index Key, digits only, when the label is `company_in_universe`; the most likely candidate when it is `ambiguous`; otherwise empty |
| `note` | Free text: anything that made the decision hard |

| Label | Use it when |
|---|---|
| `company_in_universe` | The string names one company of the universe: a company which the SEC ticker list holds, with a CIK and at least one ticker. Most universe companies are listed on a US exchange |
| `company_not_in_universe` | The string names a company which the SEC ticker list does not hold: private, listed only abroad, or defunct |
| `not_a_company` | Anything else: a country, government body, court, university, charity, sports team, place, person or parsing error |
| `ambiguous` | The string could be a universe company or something else depending on the article — typically a short name that is also a common word |

Rules:

1. **Judge the string, using the titles only as context.** The label applies to the string as a whole, across all the documents that use it.
2. **Look up the CIK by hand** in EDGAR's company search (<https://www.sec.gov/edgar/searchedgar/companysearch>). No automated SEC request is made in week 1.
3. **Brands, products and subsidiaries of a listed company:** label `company_in_universe`, give the *parent's* CIK, and start the note with `brand:` or `subsidiary:`. Whether such strings should count as matches is decided in phase P3 (ADR-008); the note keeps both choices open without relabelling.
4. **If you cannot decide in about a minute**, choose `ambiguous` and say why in the note. An honest "ambiguous" is worth more than a guessed label.
5. **A foreign company with only an over-the-counter ticker** in the SEC ticker list belongs to the universe. Label the string `company_in_universe` and write `otc:` in the note, after `brand:` or `subsidiary:` when rule 3 applies too. Blueprint §8.5 (pipeline PL-3, phase P2) defines the universe as the CIKs with a ticker in the SEC ticker file, and the file includes over-the-counter tickers. The marker keeps a narrower universe possible without relabelling.
6. **What counts as a company:** an organisation whose main activity is to sell goods or services, whoever owns the organisation. A cooperative, a law firm, a hotel and a not-for-profit news agency count. A public body, a state news agency, a university, a hospital, a charity, an association, a political party, a church, a club, a venue and an airport are `not_a_company`.
7. **Cut and joined strings.** GDELT cuts some names and joins others. A cut name gets the label of the organisation which the cut name belongs to, and the note starts with `truncated:` (after `brand:` when rule 3 applies). A string which joins several names, or which is no name, is `not_a_company`; the note starts with `parsing error:` or `generic:`.

## The labels of 2026-11-26

| | |
|---|---|
| Labelling | Each string has one label, set on 2026-11-26 (week 1 plan, D14). The sheet has no second labelling. The labels are not reviewed |
| Scope | All 200 strings |
| Blind | Yes: no matching system existed, so no decision of a system could influence a label |
| Universe and CIKs | A copy of the SEC ticker list: the file `company_tickers.parquet` of the open-source library [edgartools](https://github.com/dgunning/edgartools), refreshed from the SEC on 2026-10-22, with 10,443 tickers and 8,029 CIKs. Each of the 200 strings was searched in the copy, and each CIK was read from the copy. No request went to the SEC (week 1 plan, D7), so the search in the copy took the place of rule 2 |
| Web searches | Twelve names, on 2026-11-26: the owners of CNN, Twitter, ESPN and the Eastern Daily Press, and the identity of Amazon Autos, Global Airlines, Rembrandt Holdings, Scandesor Development, Getaway Negril Hotel, Foundation For Operational Forecasting, Green Ideas Technology and Origin Sciences |

| Label | `top` | `random` | Both |
|---|---|---|---|
| `company_in_universe` | 23 | 2 | 25 |
| `company_not_in_universe` | 7 | 18 | 25 |
| `not_a_company` | 70 | 79 | 149 |
| `ambiguous` | 0 | 1 | 1 |

**A label states the facts of the labelling day.** CNN belongs to Skydance Corp only since 2026-10-06, and Twitter belongs to a listed company only since SpaceX went public in 2026. Whoever uses the gold set compares each CIK with the universe of the day of use.

**Limits**

- **One labelling, not reviewed.** Each string has one label. The sheet has no second labelling, so no agreement between two labellings can be measured, and the share of wrong labels is not known. A review of the labels is open: the 26 rows with a CIK and a random sample of the other rows, before the precision gate of phase P3 is treated as binding.
- **The copy of the SEC ticker list is 35 days older than the labels.** Phase P2 loads the SEC reference data (pipeline PL-3). The CIKs of the sheet have to be compared with the SEC reference data then.
- **The line between `company_not_in_universe` and `not_a_company` is a judgement** for news agencies, hotels and hospitals (rule 6). The line does not change precision or recall, because neither label is a match.

## What the labels show

| Finding | Numbers | Matters for |
|---|---|---|
| Most strings do not name a company | 149 of 200. In the `random` stratum, 3 of 100 strings can belong to a universe company | The matcher rejects far more strings than the matcher accepts (P3) |
| Half of the universe strings are brands or subsidiaries | 13 of 25, for example Instagram, YouTube, CNN, Reuters and Cessna. The company names in SEC data do not contain the brand names | Curated aliases and ADR-008 (P3) |
| The SEC ticker list holds companies with only an over-the-counter ticker | 1,795 of the 8,029 CIKs in the copy. easyJet and Lufthansa are in the list; Hyundai, Subaru and Fujitsu are not | The definition of the universe (P2, pipeline PL-3) |
| Owners change | Two of the 25 universe strings changed owner or listing in 2026: CNN and Twitter | Aliases and labels need a date (P3) |
| A few syndicated articles fill the `top` stratum | 30 of the 100 `top` strings show one title only. Seven articles with many copies produce the 30 strings, and one list of college campuses produces 19 of the 30 | Story collapsing before document counts are trusted (P3) |
| GDELT cuts names and joins names | 23 strings are cut names, 16 are joined names or page text, and 16 are generic words | Normalisation and the negative list (P3) |

## `gold_sheet_v1_draw2.csv`

The second sheet is the held-out half of the gold set v1 (week 4 plan §3.3); the first sheet is the tuning half.

| | |
|---|---|
| Drawn by | `gbmi er sample-gold` on 2026-12-01, with the seed 20261201. The command prints counts and no string, and does not overwrite a sheet with labels |
| Source | The table `gdelt_gkg_org` of the working stack for the 30 days 2026-10-26 to 2026-11-24, with the titles of `gdelt_gkg_doc` |
| Population | 408,480 distinct strings of the held-out side: the identifier of such a string ends with 8 to f. The 76 strings of the first sheet on that side are left out. No profile and no seed list of entity resolution has shown a string of the held-out side |
| Sample | 200 strings in four strata. A stratum is drawn from what a string is, never from a decision of the matching |
| Shown for a label | One written form of the string, the number of documents of the 30 days which name the string, and up to five titles of documents. 139 rows show five titles, and every row shows one title or more. The rows stand in the order of the identifiers, and the sheet shows no stratum |
| Key file | `gold_sheet_v1_draw2.key.csv`: the identifier, the normal form, the stratum and the band of each row, and the labels of each pass. The key file was committed after the sheet with the labels |

| Stratum | Rule | Strings |
|---|---|---|
| `high_volume` | The 30 strings with the most documents | 30 |
| `short_name` | One word of at most 6 characters, among the 2,000 strings with the most documents | 40 |
| `alias_equal` | The normal form or the base form of the string equals an alias of the alias snapshot `a20261128c782b1`; 3,436 strings of the population do. Three bands of the document count: 100 or more (34 strings), 10 to 99 (33) and 1 to 9 (33) | 100 |
| `random` | Drawn from the rest | 30 |

## The labels of the second sheet

| | |
|---|---|
| Labelling | Two passes labelled the 200 rows with one method, on 2026-12-01. No pass had the labels of the other pass. A third pass labelled the row on which the two passes differ, without the two labels. The labels are not reviewed |
| What a pass had | The sheet, the rules of [How to label](#how-to-label) and a lookup file of the universe: the 7,988 companies of the SEC snapshot of 2026-11-28 with name, tickers, exchanges and former names, exported from the working stack with `gbmi er sample-gold --lookup`. For the second sheet rule 2 reads: the CIK is read from the lookup file. No pass had the key file, a seed list of entity resolution or an output of the matching |
| Blind | Yes: no decision of the matching existed when the labels were made |
| The two passes | The passes agree on 199 of the 200 rows, in the label and in the CIK. The third pass decided 1 row. The agreement shows how stable the method is. The agreement does not show how many labels are right |
| Web searches | For the owner of a brand or of a subsidiary, and for what an organisation is: 36 names in the first pass, 25 in the second pass and 2 in the third pass. No pass opened a page of the SEC. One search result of the second pass listed two pages of the SEC, and the summary of the search service drew on the two pages |
| CIKs | Every CIK of the gold set v1 is a CIK of the universe: 151 of 151, compared with the SEC snapshot of 2026-11-28 (`benchmarks/source_profile/results/gold-seed-v1-vs-sec.json`) |

| Label | `high_volume` | `short_name` | `alias_equal` | `random` | All |
|---|---|---|---|---|---|
| `company_in_universe` | 5 | 15 | 94 | 2 | 116 |
| `company_not_in_universe` | 4 | 11 | 1 | 3 | 19 |
| `not_a_company` | 20 | 10 | 1 | 25 | 56 |
| `ambiguous` | 1 | 4 | 4 | 0 | 9 |
| All | 30 | 40 | 100 | 30 | 200 |

The notes of the sheet mark 7 subsidiaries, 2 brands, 8 companies with only an over-the-counter ticker, 13 cut names, 7 parsing errors and 6 generic words.

**Limits**

- **Limits of the gold labels: one source made the labels of both sheets, the curated lists and the review decisions; the labels are not reviewed; the gate is advisory in P3.**
- **The strata have different sampling rates.** 100 of the 200 strings equal an alias, and 3,436 of the 408,480 strings of the population do. A number over the four strata describes the sample, not every string of the news.
- **The held-out half holds 116 strings with the label `company_in_universe`.** The gate of blueprint §3.4 asks for 150 accepted strings, so the gold set v1 cannot make the gate binding.
- **No stratum of brands and subsidiaries.** Such a stratum cannot be drawn without a list of brands. 9 rows of the sheet carry the marker `brand:` or `subsidiary:`; the first sheet holds 13.
- **A label states the facts of the labelling day,** 2026-12-01.

## The gold set v1

`dbt/seeds/er_gold_label.csv` holds both halves, 400 rows: `tools/build_gold_seed.py` builds the file from the two sheets, and `--check` compares the file with the sheets. A row has the identifier and the normal form of the string, the string as the sheet shows the string, the sheet, the stratum, the document count with its basis (eight slots for the first sheet, 30 days for the second), the label, the CIK, the markers of the note and the half. `gbmi er evaluate` reads the file; dbt loads the same file. `tools/merge_label_passes.py` holds the rule of the passes: the agreed label, or the label of the third pass.

| Half | Sheet | `company_in_universe` | `company_not_in_universe` | `not_a_company` | `ambiguous` | All |
|---|---|---|---|---|---|---|
| Tuning | `gold_sheet_v0.csv` | 25 | 25 | 149 | 1 | 200 |
| Held-out | `gold_sheet_v1_draw2.csv` | 116 | 19 | 56 | 9 | 200 |

## Attribution

Organisation strings and article titles come from [The GDELT Project](https://www.gdeltproject.org/). Titles are metadata; no article text is stored. Company names, tickers and CIKs come from the [U.S. Securities and Exchange Commission](https://www.sec.gov/) (EDGAR): through the copy named above for the first sheet, and through the SEC reference data of the platform for the second sheet.
