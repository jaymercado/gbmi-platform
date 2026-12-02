"""The data dictionary is complete: descriptions, grains and the lineage of the models of week 4
(week 4 plan, WP-16 step 1 and exit-gate row 6; change C50).

    python3 tools/docs_check.py manifest dbt/target/manifest.json
    python3 tools/docs_check.py site site/index.html
    python3 tools/docs_check.py table dbt/target/manifest.json

``manifest`` reads the manifest which ``dbt parse`` writes. The workflow dbt runs the mode for
every pull request:

* every model of the project has a description, and every column which a model declares
  has a description;
* every mart names its grain;
* every model of week 4 exists, with the parents which the list below names;
* docs/data-dictionary.md has a row for every mart, with the grain of the mart.

``site`` reads the manifest and the catalog out of the one file of the documentation site
(``dbt docs generate --static`` writes both into the file). ``make docs`` runs the mode: the
checks above against what the site shows, and one more, which needs the columns of the
warehouse: every column which the catalog shows for a mart has a description.

``table`` prints the rows of the marts for docs/data-dictionary.md.

A mart is a model of the folders ``marts`` and ``ops`` of the dbt project: a dashboard reads the
tables of both. The standard library only: the script runs with any Python 3 of a runner.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

REPO = Path(__file__).resolve().parents[1]
DICTIONARY = REPO / "docs" / "data-dictionary.md"
MART_LAYERS = ("marts", "ops")
#: The models of week 4 (week 4 plan 3.3, the table "Models of week 4"), each with its parents
#: in the lineage data. A parent is a model, a seed, or a table of the lake, written
#: lake.<table>. A staging model over the operational database reads PostgreSQL through the
#: macro ops_table and has no parent, and dim_date reads no table.
MODELS_OF_WEEK_4: dict[str, tuple[str, ...]] = {
    "stg_gdelt__gkg_doc": ("lake.gdelt_gkg_doc",),
    "stg_gdelt__gkg_org": ("lake.gdelt_gkg_org",),
    "stg_er__org_match": ("lake.er_org_match",),
    "stg_ref__company_alias": ("lake.ref_company_alias",),
    "stg_ops__pipeline_run": (),
    "stg_ops__dq_result": (),
    "stg_ops__er_match_version": (),
    "stg_ops__er_publication": (),
    "stg_ops__er_eval_run": (),
    "stg_ops__mart_watermark": (),
    "int_news__documents": ("stg_gdelt__gkg_doc",),
    "int_news__org_mentions": ("int_news__documents", "stg_gdelt__gkg_org"),
    "int_news__company_mentions": ("bridge_org_company", "fct_news_org_mention"),
    "fct_news_document": ("int_news__documents",),
    "fct_news_org_mention": ("int_news__org_mentions",),
    "bridge_org_company": ("stg_er__org_match", "stg_ops__er_match_version"),
    "fct_company_news_daily": (
        "bridge_org_company",
        "int_news__company_mentions",
        "ops_slot_status_daily",
    ),
    "fct_industry_news_daily": ("bridge_org_company", "dim_company", "int_news__company_mentions"),
    "fct_company_news_story_daily": (
        "bridge_org_company",
        "fct_news_document",
        "int_news__company_mentions",
    ),
    "fct_gdelt_event_daily": ("stg_gdelt__event",),
    "dim_news_source": ("fct_news_document",),
    "dim_industry": ("dim_company", "sic_code", "sic_division"),
    "dim_date": (),
    "dim_cameo_event": ("cameo_event_code",),
    "dim_country": ("fips_country",),
    "ops_slot_status_daily": ("stg_ops__source_slot",),
    "ops_pipeline_runs": ("stg_ops__pipeline_run",),
    "ops_dq_results": ("stg_ops__dq_result",),
    "ops_er_metrics": ("stg_ops__er_eval_run", "stg_ops__er_publication"),
    "ops_mart_freshness": ("stg_ops__mart_watermark",),
}


class SiteError(Exception):
    """The file of the site does not hold the data of dbt in the form which the script knows."""


def read_site(text: str) -> tuple[dict[str, Any], dict[str, Any]]:
    """The manifest and the catalog which dbt wrote into the one file of a static site."""
    decoder = json.JSONDecoder()
    found = []
    position = 0
    for name in ("manifest", "catalog"):
        start = text.find(name + ':{"metadata"', position)
        if start < 0:
            raise SiteError(f"the file of the site holds no {name} of dbt")
        document, position = decoder.raw_decode(text, start + len(name) + 1)
        found.append(document)
    return found[0], found[1]


def models(manifest: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """The models of the project by name, each with its id in the manifest."""
    project = manifest["metadata"]["project_name"]
    return {
        node["name"]: {**node, "unique_id": identifier}
        for identifier, node in manifest["nodes"].items()
        if node["resource_type"] == "model" and node["package_name"] == project
    }


def is_mart(node: dict[str, Any]) -> bool:
    return len(node["fqn"]) > 1 and node["fqn"][1] in MART_LAYERS


def grain(node: dict[str, Any]) -> str:
    return str((node.get("config", {}).get("meta") or {}).get("grain") or "").strip()


def description_problems(
    manifest: dict[str, Any], catalog: dict[str, Any] | None = None
) -> list[str]:
    """A model without a description; a declared column without one; a mart without a grain.
    With a catalog, the columns of a mart are the columns of its table in the warehouse: a
    column which the model does not declare is then a column without a description."""
    problems = []
    for name, node in sorted(models(manifest).items()):
        if not node["description"].strip():
            problems.append(f"the model {name} has no description")
        mart = is_mart(node)
        if mart and not grain(node):
            problems.append(f"the mart {name} names no grain (meta.grain)")
        described = {
            column.lower(): entry.get("description", "").strip()
            for column, entry in node["columns"].items()
        }
        columns = list(node["columns"])
        if mart and catalog is not None:
            table = catalog.get("nodes", {}).get(node["unique_id"])
            if table is None:
                problems.append(f"the catalog of the site holds no table of the mart {name}")
                continue
            columns = list(table["columns"])
        kind = "mart" if mart else "model"
        problems += [
            f"the column {column} of the {kind} {name} has no description"
            for column in columns
            if not described.get(column.lower())
        ]
    return problems


def parents(manifest: dict[str, Any], identifier: str) -> tuple[list[str], list[str]]:
    """The parents of a node in the lineage data, by name, and the parents which the manifest
    does not hold as a node or as a source."""
    names, unknown = [], []
    for parent in manifest["parent_map"].get(identifier, []):
        if parent in manifest["nodes"]:
            names.append(manifest["nodes"][parent]["name"])
        elif parent in manifest["sources"]:
            source = manifest["sources"][parent]
            names.append(f"{source['source_name']}.{source['name']}")
        else:
            unknown.append(parent)
    return sorted(names), unknown


def lineage_problems(manifest: dict[str, Any]) -> list[str]:
    """A model of week 4 which is missing, or whose parents are not the parents of the list."""
    problems = []
    found = models(manifest)
    for name, expected in MODELS_OF_WEEK_4.items():
        node = found.get(name)
        if node is None:
            problems.append(f"the model {name} of the week 4 plan is missing")
            continue
        if node["unique_id"] not in manifest["parent_map"]:
            problems.append(f"the lineage data holds no entry for the model {name}")
            continue
        names, unknown = parents(manifest, node["unique_id"])
        if unknown:
            problems.append(f"the model {name} has parents which the manifest does not hold")
        if names != sorted(expected):
            problems.append(
                f"the model {name} has the parents {names}; the list of the check names "
                f"{sorted(expected)}"
            )
    return problems


def table_rows(manifest: dict[str, Any]) -> list[str]:
    """One row of docs/data-dictionary.md for each mart: the model, the grain and the build."""
    rows = []
    marts = [node for node in models(manifest).values() if is_mart(node)]
    for node in sorted(marts, key=lambda entry: (entry["fqn"][1:-1], entry["name"])):
        meta = node.get("config", {}).get("meta") or {}
        partition = node.get("config", {}).get("partition_by")
        shown = f"`{partition}`" if partition else "none"
        rows.append(f"| `{node['name']}` | {grain(node)} | {meta.get('build', '')} | {shown} |")
    return rows


def dictionary_problems(manifest: dict[str, Any], text: str) -> list[str]:
    """A mart without its row in docs/data-dictionary.md."""
    lines = set(text.splitlines())
    return [
        f"docs/data-dictionary.md has no row for the mart {row.split('`')[1]} with its grain "
        "and its build: python3 tools/docs_check.py table prints the rows"
        for row in table_rows(manifest)
        if row not in lines
    ]


def main(arguments: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("mode", choices=("manifest", "site", "table"))
    parser.add_argument("file", type=Path)
    parser.add_argument("--dictionary", type=Path, default=DICTIONARY)
    options = parser.parse_args(arguments)
    if not options.file.is_file():
        sys.stderr.write(f"docs-check: the file {options.file} is missing\n")
        return 1
    text = options.file.read_text("utf-8")
    catalog = None
    try:
        if options.mode == "site":
            manifest, catalog = read_site(text)
        else:
            manifest = json.loads(text)
    except (SiteError, ValueError) as error:
        sys.stderr.write(f"docs-check: {error}\n")
        return 1
    if options.mode == "table":
        sys.stdout.write("\n".join(table_rows(manifest)) + "\n")
        return 0
    problems = description_problems(manifest, catalog) + lineage_problems(manifest)
    problems += dictionary_problems(manifest, options.dictionary.read_text("utf-8"))
    for problem in problems:
        sys.stdout.write(f"docs-check: {problem}\n")
    if problems:
        return 1
    found = models(manifest)
    marts = [node for node in found.values() if is_mart(node)]
    columns = sum(len(node["columns"]) for node in found.values())
    sys.stdout.write(
        f"docs-check: passed for the {options.mode}; {len(found)} models with {columns} "
        f"described columns, {len(marts)} marts with a grain, "
        f"{len(MODELS_OF_WEEK_4)} models of week 4 with their parents\n"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
