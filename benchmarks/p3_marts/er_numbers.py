"""The numbers of entity resolution in the marts of the working stack (week 4 plan, WP-12
steps 3 and 4).

A mention is a row of fct_news_org_mention: one organisation string in one article. The
script counts the mentions and the articles whose string the bridge holds, the mentions for
each decision and method of the match version of the bridge, and the watchlist companies with
a matched mention.

The option --strings adds, for the decisions needs_review and unmatched, the 20 strings with
the most mentions. The two lists hold strings of the open side only: the strings whose
identifier ends with 0 to 7. The held-out half of the gold set is drawn from the other side,
and no list of the script shows a string of the other side (gbmi.er.gold).

    make toolbox CMD="python -m benchmarks.p3_marts.er_numbers --strings --out <file>"
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

from gbmi.er.seeds import OPEN_SIDE
from gbmi.warehouse.client import connect

MENTIONS = "marts.fct_news_org_mention"
BRIDGE = "marts.bridge_org_company"
OPEN = f"match(org_string_id, '[{''.join(sorted(OPEN_SIDE))}]$')"


def one(client: Any, statement: str) -> tuple[Any, ...]:
    return tuple(client.query(statement).result_rows[0])


def share(part: int, whole: int) -> float | None:
    return round(100 * part / whole, 3) if whole else None


def coverage(client: Any) -> dict[str, Any]:
    strings, companies, version = one(
        client, f"SELECT count(), uniqExact(cik), any(match_version) FROM {BRIDGE}"
    )
    mentions, matched = one(
        client,
        f"SELECT count(), countIf(org_string_id IN (SELECT org_string_id FROM {BRIDGE})) "
        f"FROM {MENTIONS}",
    )
    documents = one(client, "SELECT count() FROM marts.fct_news_document")[0]
    with_a_string, with_a_company = one(
        client,
        "SELECT uniqExact(gkg_record_id), uniqExactIf(gkg_record_id, org_string_id IN "
        f"(SELECT org_string_id FROM {BRIDGE})) FROM {MENTIONS}",
    )
    return {
        "match_version": str(version),
        "bridge_strings": int(strings),
        "bridge_companies": int(companies),
        "mentions": int(mentions),
        "mentions_with_an_accepted_string": int(matched),
        "mentions_with_an_accepted_string_pct": share(int(matched), int(mentions)),
        "documents": int(documents),
        "documents_with_an_organisation": int(with_a_string),
        "documents_with_an_accepted_string": int(with_a_company),
        "documents_with_an_accepted_string_pct": share(int(with_a_company), int(documents)),
    }


def by_decision(client: Any, version: str) -> list[dict[str, Any]]:
    """The strings and the mentions for each decision and method of the match version."""
    rows = client.query(
        "SELECT decisions.decision, ifNull(decisions.method, ''), count() AS strings, "
        "countIf(counts.mentions > 0) AS strings_in_the_marts, sum(counts.mentions) AS mentions "
        "FROM (SELECT org_string_id, decision, method FROM lake.er_org_match "
        "WHERE match_version = %(version)s) AS decisions "
        f"LEFT JOIN (SELECT org_string_id, count() AS mentions FROM {MENTIONS} "
        "GROUP BY org_string_id) AS counts ON decisions.org_string_id = counts.org_string_id "
        "GROUP BY decisions.decision, ifNull(decisions.method, '') "
        "ORDER BY decisions.decision, ifNull(decisions.method, '')",
        parameters={"version": version},
    ).result_rows
    return [
        {
            "decision": str(decision),
            "method": str(method),
            "strings": int(strings),
            "strings_in_the_marts": int(present),
            "mentions": int(mentions),
        }
        for decision, method, strings, present, mentions in rows
    ]


def watchlist(client: Any) -> dict[str, Any]:
    rows = client.query(
        "SELECT companies.cik, any(companies.name), any(companies.primary_ticker), "
        "ifNull(sum(news.documents), 0) FROM (SELECT cik, name, primary_ticker "
        "FROM marts.dim_company WHERE is_current AND is_watchlist) AS companies "
        "LEFT JOIN (SELECT cik, sum(documents) AS documents FROM marts.fct_company_news_daily "
        "GROUP BY cik) AS news ON companies.cik = news.cik "
        "GROUP BY companies.cik ORDER BY 4 DESC, 1"
    ).result_rows
    return {
        "companies": len(rows),
        "companies_with_a_matched_mention": sum(1 for row in rows if int(row[3]) > 0),
        "documents_by_company": [
            {"cik": int(cik), "name": str(name), "ticker": ticker, "documents": int(documents)}
            for cik, name, ticker, documents in rows
        ],
    }


def top_strings(client: Any, version: str, decision: str, top: int = 20) -> list[dict[str, Any]]:
    """The strings of the open side with the most mentions among the strings of one decision."""
    rows = client.query(
        "SELECT decisions.org_string_norm, counts.mentions "
        f"FROM (SELECT org_string_id, count() AS mentions FROM {MENTIONS} WHERE {OPEN} "
        "GROUP BY org_string_id) AS counts "
        "INNER JOIN (SELECT org_string_id, org_string_norm FROM lake.er_org_match "
        f"WHERE match_version = %(version)s AND decision = %(decision)s AND {OPEN}) AS decisions "
        "ON counts.org_string_id = decisions.org_string_id "
        "ORDER BY counts.mentions DESC, decisions.org_string_norm ASC LIMIT %(top)s",
        parameters={"version": version, "decision": decision, "top": top},
    ).result_rows
    return [{"org_string_norm": str(text), "mentions": int(count)} for text, count in rows]


def main() -> int:
    parser = argparse.ArgumentParser(description="Numbers of entity resolution in the marts.")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--strings", action="store_true", help="add the two lists of strings")
    options = parser.parse_args()
    client = connect()
    try:
        result: dict[str, Any] = coverage(client)
        version = result["match_version"]
        result["by_decision_and_method"] = by_decision(client, version)
        result["watchlist"] = watchlist(client)
        if options.strings:
            result["open_side_strings_with_the_most_mentions"] = {
                decision: top_strings(client, version, decision)
                for decision in ("needs_review", "unmatched")
            }
    finally:
        client.close()
    options.out.parent.mkdir(parents=True, exist_ok=True)
    options.out.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    summary = {key: value for key, value in result.items() if not isinstance(value, list | dict)}
    summary["watchlist_companies_with_a_matched_mention"] = result["watchlist"][
        "companies_with_a_matched_mention"
    ]
    print(json.dumps(summary))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
