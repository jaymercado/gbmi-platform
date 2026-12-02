"""Provision Metabase through its REST API (week 1 plan, WP-09 step 8; week 4 plan, WP-11).

Metabase OSS has no file export for dashboards, so the definitions in ``dashboards.py`` and
this script are the committed state of what the instance shows (week 1 plan, difference D10).
The script is idempotent: every run brings the instance to the same state, whatever it finds,
and a second run keeps every identifier.

    1. first-run setup: the administrator from METABASE_ADMIN_EMAIL / METABASE_ADMIN_PASSWORD
    2. a ClickHouse connection as the read-only user ``bi`` (role bi_ro: marts and ops only)
    3. every question of the definitions, created or replaced by name
    4. the three dashboards with their filters; each ends with the attribution of GDELT and
       of the SEC (blueprint 4.7)
    5. the dashboard of phase P0 is removed; its question is a part of the industry dashboard

Run on the Compose network:
    make toolbox CMD="python -m monitoring.metabase.provision"
"""

from __future__ import annotations

import json
import os
import time
import uuid
from collections.abc import Mapping
from typing import Any

import httpx

from monitoring.metabase.dashboards import (
    ATTRIBUTION,
    DASHBOARDS,
    DATE,
    EVENTS_BY_ROOT_CODE,
    GRID,
    TRACER_DASHBOARD,
    Dashboard,
    Parameter,
    Question,
    all_questions,
    variables,
)

DATABASE_NAME = "GBMI warehouse"
#: The question of phase P0, which the end-to-end tests read by name.
CARD_NAME = EVENTS_BY_ROOT_CODE.name
#: The identifiers of the variables of a question are derived from the names: a second run of
#: the provisioning sends the same identifiers.
_NAMESPACE = uuid.UUID("6f0f6e3a-7c0a-4d55-9b5e-0c2f5a1d9e11")


def parameters_by_slug() -> dict[str, Parameter]:
    """Each filter of the dashboards by the name of its variable; one kind for one name."""
    found: dict[str, Parameter] = {}
    for dashboard in DASHBOARDS:
        for parameter in dashboard.parameters:
            known = found.setdefault(parameter.slug, parameter)
            if (known.kind, known.label) != (parameter.kind, parameter.label):
                raise ValueError(f"the filter {parameter.slug} has two definitions")
    return found


class MetabaseClient:
    """The few Metabase API calls the platform needs."""

    def __init__(
        self, base_url: str | None = None, email: str | None = None, password: str | None = None
    ) -> None:
        self.base_url = (base_url or os.environ.get("METABASE_URL", "http://metabase:3000")).rstrip(
            "/"
        )
        self.email = email or os.environ.get("METABASE_ADMIN_EMAIL", "admin@example.com")
        self._password = password or os.environ["METABASE_ADMIN_PASSWORD"]
        self._http = httpx.Client(base_url=self.base_url, timeout=120)

    # --- session ------------------------------------------------------------------------

    def wait_until_healthy(self, timeout: float = 300) -> None:
        deadline = time.monotonic() + timeout
        while True:
            try:
                if self._http.get("/api/health").json().get("status") == "ok":
                    return
            except (httpx.HTTPError, ValueError):
                pass
            if time.monotonic() > deadline:
                raise TimeoutError(
                    f"Metabase at {self.base_url} is not healthy after {timeout:.0f} s"
                )
            time.sleep(3)

    def set_up_and_log_in(self) -> None:
        """Create the administrator on a fresh instance, then open a session."""
        token = self._http.get("/api/session/properties").json().get("setup-token")
        if token:
            self._http.post(
                "/api/setup",
                json={
                    "token": token,
                    "user": {
                        "email": self.email,
                        "password": self._password,
                        "first_name": "GBMI",
                        "last_name": "Admin",
                    },
                    "prefs": {"site_name": "GBMI Platform", "site_locale": "en"},
                },
            ).raise_for_status()
        response = self._http.post(
            "/api/session", json={"username": self.email, "password": self._password}
        )
        response.raise_for_status()
        self._http.headers["X-Metabase-Session"] = response.json()["id"]

    def _request(self, method: str, path: str, **kwargs: Any) -> Any:
        response = self._http.request(method, f"/api{path}", **kwargs)
        if response.status_code >= 400:
            raise RuntimeError(
                f"Metabase {method} {path}: HTTP {response.status_code}: {response.text[:500]}"
            )
        return response.json() if response.content else None

    # --- database -----------------------------------------------------------------------

    def ensure_database(self, details: dict[str, Any]) -> int:
        existing = [
            database
            for database in self._request("GET", "/database")["data"]
            if database["name"] == DATABASE_NAME
        ]
        body = {
            "engine": "clickhouse",
            "name": DATABASE_NAME,
            "details": details,
            "is_full_sync": True,
        }
        if existing:
            database_id = int(existing[0]["id"])
            self._request("PUT", f"/database/{database_id}", json=body)
        else:
            database_id = int(self._request("POST", "/database", json=body)["id"])
        return database_id

    def sync_until_table_is_known(self, database_id: int, table: str, timeout: float = 180) -> None:
        """Metabase learns about a new table only when it syncs the schema."""
        deadline = time.monotonic() + timeout
        while True:
            self._request("POST", f"/database/{database_id}/sync_schema")
            metadata = self._request("GET", f"/database/{database_id}/metadata")
            if any(known["name"] == table for known in metadata.get("tables", [])):
                return
            if time.monotonic() > deadline:
                raise TimeoutError(f"Metabase does not see table {table!r} after {timeout:.0f} s")
            time.sleep(3)

    # --- content ------------------------------------------------------------------------

    def find_card(self, name: str = CARD_NAME) -> int | None:
        cards = [
            card
            for card in self._request("GET", "/card")
            if card["name"] == name and not card.get("archived")
        ]
        return int(cards[0]["id"]) if cards else None

    def find_dashboard(self, name: str) -> int | None:
        dashboards = [
            dashboard
            for dashboard in self._request("GET", "/dashboard")
            if dashboard["name"] == name and not dashboard.get("archived")
        ]
        return int(dashboards[0]["id"]) if dashboards else None

    def ensure_card(self, database_id: int, question: Question) -> int:
        """Create the question, or replace the question of the same name."""
        filters = parameters_by_slug()
        tags = {
            name: {
                "id": str(uuid.uuid5(_NAMESPACE, f"{question.name}/{name}")),
                "name": name,
                "display-name": filters[name].label,
                "type": filters[name].kind,
            }
            for name in variables(question)
        }
        body = {
            "name": question.name,
            "description": question.description,
            "dataset_query": {
                "database": database_id,
                "type": "native",
                "native": {"query": question.sql, "template-tags": tags},
            },
            "display": question.display,
            "visualization_settings": dict(question.settings),
            "collection_id": None,
        }
        card_id = self.find_card(question.name)
        if card_id is None:
            return int(self._request("POST", "/card", json=body)["id"])
        self._request("PUT", f"/card/{card_id}", json=body)
        return card_id

    @staticmethod
    def _parameter(parameter: Parameter, cards: Mapping[str, int]) -> dict[str, Any]:
        """One filter of a dashboard as Metabase stores the filter."""
        if parameter.kind == DATE:
            return {
                "id": parameter.slug,
                "name": parameter.label,
                "slug": parameter.slug,
                "type": "date/single",
                "sectionId": "date",
            }
        body: dict[str, Any] = {
            "id": parameter.slug,
            "name": parameter.label,
            "slug": parameter.slug,
            "type": "string/=",
            "sectionId": "string",
            # The variable of the SQL takes one value.
            "isMultiSelect": False,
        }
        if parameter.values_from is not None:
            # The filter offers the values of a saved question.
            body.update(
                {
                    "values_query_type": "list",
                    "values_source_type": "card",
                    "values_source_config": {
                        "card_id": cards[parameter.values_from],
                        "value_field": [
                            "field",
                            parameter.values_column,
                            {"base-type": "type/Text"},
                        ],
                    },
                }
            )
        return body

    def ensure_dashboard(self, dashboard: Dashboard, cards: Mapping[str, int]) -> int:
        """Create the dashboard, or replace the layout and the filters of the dashboard of
        the same name. A card which the dashboard holds already keeps its identifier."""
        dashboard_id = self.find_dashboard(dashboard.name)
        if dashboard_id is None:
            created = self._request("POST", "/dashboard", json={"name": dashboard.name})
            dashboard_id = int(created["id"])
        # The cards which the dashboard holds, in the order of the layout: the API promises no
        # order.
        existing = sorted(
            self.dashboard(dashboard_id).get("dashcards", []),
            key=lambda card: (card["row"], card["col"]),
        )
        of_question = {
            int(card["card_id"]): int(card["id"]) for card in existing if card["card_id"]
        }
        of_text = [int(card["id"]) for card in existing if not card["card_id"]]
        slugs = {parameter.slug for parameter in dashboard.parameters}
        dashcards: list[dict[str, Any]] = []
        row = column = tallest = 0

        def identifier(known: int | None) -> int:
            # A negative identifier asks Metabase for a new card of the dashboard.
            return known if known is not None else -(len(dashcards) + 1)

        for question in dashboard.questions:
            width, height = question.size
            if column + width > GRID:
                row, column, tallest = row + tallest, 0, 0
            card_id = cards[question.name]
            dashcards.append(
                {
                    "id": identifier(of_question.get(card_id)),
                    "card_id": card_id,
                    "row": row,
                    "col": column,
                    "size_x": width,
                    "size_y": height,
                    "parameter_mappings": [
                        {
                            "parameter_id": name,
                            "card_id": card_id,
                            "target": ["variable", ["template-tag", name]],
                        }
                        for name in variables(question)
                        if name in slugs
                    ],
                    "visualization_settings": {},
                }
            )
            column, tallest = column + width, max(tallest, height)
        row += tallest
        for position, text in enumerate((*dashboard.notes, ATTRIBUTION)):
            dashcards.append(
                {
                    "id": identifier(of_text[position] if position < len(of_text) else None),
                    "card_id": None,
                    "row": row,
                    "col": 0,
                    "size_x": GRID,
                    "size_y": 2,
                    "parameter_mappings": [],
                    "visualization_settings": {
                        "virtual_card": {
                            "name": None,
                            "display": "text",
                            "visualization_settings": {},
                            "dataset_query": {},
                            "archived": False,
                        },
                        "text": text,
                    },
                }
            )
            row += 2
        self._request(
            "PUT",
            f"/dashboard/{dashboard_id}",
            json={
                "name": dashboard.name,
                "description": dashboard.description,
                "parameters": [self._parameter(item, cards) for item in dashboard.parameters],
                # The list is the whole layout: a card which is not in the list is dropped.
                "dashcards": dashcards,
            },
        )
        return dashboard_id

    def remove_dashboard(self, name: str) -> bool:
        """Move a dashboard to the trash of Metabase; False when no such dashboard exists."""
        dashboard_id = self.find_dashboard(name)
        if dashboard_id is None:
            return False
        self._request("PUT", f"/dashboard/{dashboard_id}", json={"archived": True})
        return True

    # --- reading ------------------------------------------------------------------------

    @staticmethod
    def _completed(result: dict[str, Any], what: str) -> dict[str, Any]:
        if result.get("status") != "completed":
            raise RuntimeError(f"{what} did not complete: {str(result.get('error'))[:500]}")
        data: dict[str, Any] = result["data"]
        return data

    def card_rows(self, card_id: int) -> list[list[Any]]:
        """Run a saved question without a filter and return its rows."""
        result = self._request("POST", f"/card/{card_id}/query")
        rows: list[list[Any]] = self._completed(result, f"card {card_id}")["rows"]
        return rows

    def dashboard(self, dashboard_id: int) -> dict[str, Any]:
        dashboard: dict[str, Any] = self._request("GET", f"/dashboard/{dashboard_id}")
        return dashboard

    def dashcard_data(
        self, dashboard_id: int, dashcard_id: int, card_id: int, values: Mapping[str, str]
    ) -> dict[str, Any]:
        """Run one question of a dashboard as a person who has set the filters does: the
        values go through the filters of the dashboard. Returns the columns and the rows."""
        result = self._request(
            "POST",
            f"/dashboard/{dashboard_id}/dashcard/{dashcard_id}/card/{card_id}/query",
            json={"parameters": [{"id": name, "value": value} for name, value in values.items()]},
        )
        return self._completed(result, f"card {card_id} of the dashboard {dashboard_id}")

    def parameter_values(self, dashboard_id: int, slug: str) -> list[str]:
        """The values which a filter of a dashboard offers."""
        answer = self._request("GET", f"/dashboard/{dashboard_id}/params/{slug}/values")
        return [str(row[0]) for row in answer["values"]]


def provision(client: MetabaseClient | None = None) -> dict[str, Any]:
    """Bring Metabase to the committed state and return the ids of what it holds."""
    client = client or MetabaseClient()
    client.wait_until_healthy()
    client.set_up_and_log_in()
    database_id = client.ensure_database(
        {
            "host": os.environ.get("DBT_CH_HOST", "clickhouse"),
            "port": int(os.environ.get("DBT_CH_PORT", "8123")),
            "user": "bi",
            "password": os.environ["CH_BI_PASSWORD"],
            "dbname": "marts",
            "ssl": False,
        }
    )
    client.sync_until_table_is_known(database_id, "fct_gdelt_event_daily")
    cards = {
        question.name: client.ensure_card(database_id, question) for question in all_questions()
    }
    dashboards = {
        dashboard.name: client.ensure_dashboard(dashboard, cards) for dashboard in DASHBOARDS
    }
    removed = [TRACER_DASHBOARD] if client.remove_dashboard(TRACER_DASHBOARD) else []
    return {
        "database_id": database_id,
        "cards": cards,
        "dashboards": dashboards,
        "dashboard_paths": {name: f"/dashboard/{ident}" for name, ident in dashboards.items()},
        "removed_dashboards": removed,
    }


def main() -> None:
    print(json.dumps(provision(), indent=2))


if __name__ == "__main__":
    main()
