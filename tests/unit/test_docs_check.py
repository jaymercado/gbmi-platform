"""tools/docs_check.py: descriptions, grains and the lineage of the models of week 4 (week 4
plan, WP-16 step 1; change C50).

The tests build a small manifest and a small catalog in the form of dbt, and read the file of
a made-up site. Three tests read the repository: every model of the list of the check has a
file, every parent of the list exists, and the dictionary page names every mart of the list.
"""

from __future__ import annotations

import copy
import importlib.util
import json
import sys
from pathlib import Path
from typing import Any

import pytest

REPO = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location("docs_check", REPO / "tools" / "docs_check.py")
assert SPEC is not None and SPEC.loader is not None
docs_check = importlib.util.module_from_spec(SPEC)
sys.modules["docs_check"] = docs_check
SPEC.loader.exec_module(docs_check)

PROJECT = "gbmi"


def model(name: str, layer: str, columns: dict[str, str], **meta: str) -> dict[str, Any]:
    return {
        "name": name,
        "resource_type": "model",
        "package_name": PROJECT,
        "fqn": [PROJECT, layer, name],
        "description": f"The model {name}.",
        "columns": {column: {"description": text} for column, text in columns.items()},
        "config": {"meta": dict(meta), "partition_by": None},
    }


@pytest.fixture
def manifest(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """A project of three models: a staging model over a table of the lake, a mart over the
    staging model and a seed, and a mart without a parent."""
    monkeypatch.setattr(
        docs_check,
        "MODELS_OF_WEEK_4",
        {"stg_news": ("lake.news",), "fct_news": ("sources_seed", "stg_news"), "dim_date": ()},
    )
    fact = model(
        "fct_news",
        "marts",
        {"day": "The UTC day.", "articles": "The number of articles."},
        grain="one row per UTC day (day)",
        build="partition replace by day",
    )
    fact["config"]["partition_by"] = "day"
    return {
        "metadata": {"project_name": PROJECT},
        "nodes": {
            "model.gbmi.stg_news": model("stg_news", "staging", {"day": "The UTC day."}),
            "model.gbmi.fct_news": fact,
            "model.gbmi.dim_date": model(
                "dim_date",
                "marts",
                {"date": "The day."},
                grain="one row per calendar day (date)",
                build="full rebuild",
            ),
            "seed.gbmi.sources_seed": {
                "name": "sources_seed",
                "resource_type": "seed",
                "package_name": PROJECT,
            },
        },
        "sources": {"source.gbmi.lake.news": {"source_name": "lake", "name": "news"}},
        "parent_map": {
            "model.gbmi.stg_news": ["source.gbmi.lake.news"],
            "model.gbmi.fct_news": ["model.gbmi.stg_news", "seed.gbmi.sources_seed"],
            "model.gbmi.dim_date": [],
        },
    }


@pytest.fixture
def catalog() -> dict[str, Any]:
    # The view of the staging model has a column which the model does not declare.
    return {
        "metadata": {},
        "nodes": {
            "model.gbmi.stg_news": {"columns": {"day": {}, "_run_id": {}}},
            "model.gbmi.fct_news": {"columns": {"day": {}, "articles": {}}},
            "model.gbmi.dim_date": {"columns": {"date": {}}},
        },
    }


def problems(manifest: dict[str, Any], catalog: dict[str, Any] | None = None) -> list[str]:
    found: list[str] = docs_check.description_problems(manifest, catalog)
    found += docs_check.lineage_problems(manifest)
    return found


def test_a_complete_project_has_no_problem(
    manifest: dict[str, Any], catalog: dict[str, Any]
) -> None:
    # The column of the staging view which the model does not declare is no problem: only a
    # mart has to describe every column of its table.
    assert problems(manifest) == []
    assert problems(manifest, catalog) == []


def test_a_model_without_a_description_is_a_problem(manifest: dict[str, Any]) -> None:
    manifest["nodes"]["model.gbmi.stg_news"]["description"] = "  "

    assert problems(manifest) == ["the model stg_news has no description"]


def test_a_declared_column_without_a_description_is_a_problem(manifest: dict[str, Any]) -> None:
    manifest["nodes"]["model.gbmi.fct_news"]["columns"]["articles"]["description"] = ""
    manifest["nodes"]["model.gbmi.stg_news"]["columns"]["day"]["description"] = " "

    assert problems(manifest) == [
        "the column articles of the mart fct_news has no description",
        "the column day of the model stg_news has no description",
    ]


def test_a_column_which_only_the_warehouse_knows_is_a_problem_of_the_site(
    manifest: dict[str, Any], catalog: dict[str, Any]
) -> None:
    # The model declares two columns; its table has a third one.
    catalog["nodes"]["model.gbmi.fct_news"]["columns"]["Sources"] = {}

    assert problems(manifest) == []
    assert problems(manifest, catalog) == [
        "the column Sources of the mart fct_news has no description"
    ]


def test_a_mart_without_its_table_in_the_catalog_is_a_problem_of_the_site(
    manifest: dict[str, Any], catalog: dict[str, Any]
) -> None:
    del catalog["nodes"]["model.gbmi.dim_date"]

    assert problems(manifest, catalog) == [
        "the catalog of the site holds no table of the mart dim_date"
    ]


def test_a_mart_without_a_grain_is_a_problem(manifest: dict[str, Any]) -> None:
    manifest["nodes"]["model.gbmi.dim_date"]["config"]["meta"] = {}

    assert problems(manifest) == ["the mart dim_date names no grain (meta.grain)"]


def test_a_missing_model_of_the_list_is_a_problem(manifest: dict[str, Any]) -> None:
    del manifest["nodes"]["model.gbmi.dim_date"]

    assert problems(manifest) == ["the model dim_date of the week 4 plan is missing"]


def test_a_model_with_other_parents_than_the_list_is_a_problem(manifest: dict[str, Any]) -> None:
    # The mart reads a table by its name: the edge to the seed is gone from the lineage data.
    manifest["parent_map"]["model.gbmi.fct_news"] = ["model.gbmi.stg_news"]

    (problem,) = problems(manifest)

    assert problem.startswith("the model fct_news has the parents ['stg_news']")
    assert "['sources_seed', 'stg_news']" in problem


def test_a_model_without_an_entry_in_the_lineage_data_is_a_problem(
    manifest: dict[str, Any],
) -> None:
    del manifest["parent_map"]["model.gbmi.stg_news"]

    assert problems(manifest) == ["the lineage data holds no entry for the model stg_news"]


def test_a_model_of_another_package_is_no_model_of_the_project(manifest: dict[str, Any]) -> None:
    other = copy.deepcopy(manifest["nodes"]["model.gbmi.stg_news"])
    other.update(name="helper", package_name="a_package", description="")
    manifest["nodes"]["model.a_package.helper"] = other

    assert problems(manifest) == []


def test_the_dictionary_page_needs_a_row_for_each_mart(manifest: dict[str, Any]) -> None:
    rows = docs_check.table_rows(manifest)
    assert rows == [
        "| `dim_date` | one row per calendar day (date) | full rebuild | none |",
        "| `fct_news` | one row per UTC day (day) | partition replace by day | `day` |",
    ]

    assert docs_check.dictionary_problems(manifest, "\n".join(rows)) == []
    (problem,) = docs_check.dictionary_problems(manifest, rows[0])
    assert "no row for the mart fct_news" in problem


def site_file(folder: Path, manifest: dict[str, Any], catalog: dict[str, Any]) -> Path:
    """The form in which dbt writes both documents into the one file of a static site."""
    path = folder / "index.html"
    path.write_text(
        "<!doctype html><script>var n={manifest:"
        + json.dumps(manifest)
        + ",catalog:"
        + json.dumps(catalog)
        + "};</script>",
        encoding="utf-8",
    )
    return path


def test_the_site_mode_reads_both_documents_out_of_the_file_of_the_site(
    tmp_path: Path,
    manifest: dict[str, Any],
    catalog: dict[str, Any],
    capsys: pytest.CaptureFixture[str],
) -> None:
    dictionary = tmp_path / "dictionary.md"
    dictionary.write_text("\n".join(docs_check.table_rows(manifest)), encoding="utf-8")
    site = site_file(tmp_path, manifest, catalog)

    code = docs_check.main(["site", str(site), "--dictionary", str(dictionary)])

    assert code == 0
    assert "passed for the site; 3 models with 4 described columns, 2 marts" in (
        capsys.readouterr().out
    )

    catalog["nodes"]["model.gbmi.fct_news"]["columns"]["sources"] = {}
    site = site_file(tmp_path, manifest, catalog)

    assert docs_check.main(["site", str(site), "--dictionary", str(dictionary)]) == 1
    assert "the column sources of the mart fct_news" in capsys.readouterr().out


def test_a_file_which_is_no_site_of_dbt_fails_with_one_line(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    page = tmp_path / "index.html"
    page.write_text("<!doctype html><p>no data</p>", encoding="utf-8")

    assert docs_check.main(["site", str(page)]) == 1
    assert "holds no manifest of dbt" in capsys.readouterr().err
    assert docs_check.main(["manifest", str(tmp_path / "missing.json")]) == 1


# --- the list of the check against the repository ----------------------------------------------


def test_every_model_of_the_list_has_a_file_in_the_dbt_project() -> None:
    files = {path.stem for path in (REPO / "dbt" / "models").rglob("*.sql")}

    assert set(docs_check.MODELS_OF_WEEK_4) <= files
    assert len(docs_check.MODELS_OF_WEEK_4) == 30


def test_every_parent_of_the_list_is_a_model_a_seed_or_a_table_of_the_lake() -> None:
    models = {path.stem for path in (REPO / "dbt" / "models").rglob("*.sql")}
    seeds = {path.stem for path in (REPO / "dbt" / "seeds").glob("*.csv")}
    sources = "\n".join(
        path.read_text("utf-8") for path in (REPO / "dbt" / "models").rglob("_*__sources.yml")
    )
    for model_name, parents in docs_check.MODELS_OF_WEEK_4.items():
        for parent in parents:
            if parent.startswith("lake."):
                assert f"- name: {parent.removeprefix('lake.')}" in sources, (model_name, parent)
            else:
                assert parent in models | seeds, (model_name, parent)


def test_the_dictionary_page_names_every_mart_of_the_list() -> None:
    page = (REPO / "docs" / "data-dictionary.md").read_text("utf-8")
    marts = [
        name
        for name in docs_check.MODELS_OF_WEEK_4
        if name.startswith(("fct_", "dim_", "bridge_", "ops_"))
    ]

    for name in marts:
        assert f"| `{name}` | one row per " in page, name
