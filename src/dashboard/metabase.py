"""Provision and verify the TelecomPulse Metabase dashboard against read-only PostgreSQL SQL."""

import argparse
from dataclasses import dataclass
from datetime import date
import json
import os
import re
import subprocess
from time import monotonic, sleep
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from dotenv import load_dotenv

from src.inspection import ROOT

DASHBOARD_NAME = "TelecomPulse · Milan Network Activity"
DATABASE_NAME = "TelecomPulse Warehouse"
COLLECTION_NAME = "TelecomPulse"

ATTRIBUTION_TEXT = (
    "**Milan Mobile Activity (Proportional Source Units)**\n\n"
    "- **Attribution:** Telecom Italia (2015), *Telecommunications - SMS, Call, Internet - MI*, "
    "Harvard Dataverse v1.3 (`10.7910/DVN/EGZHFV`), ODbL 1.0, `from BigDataChallenge contest` "
    "(http://theodi.fbk.eu/).\n"
    "- **Interpretation:** Activity values are proportional intensity units, not absolute bytes, "
    "call counts, or tower capacity/congestion evidence. Always read activity totals alongside "
    "contributing observation coverage."
)


@dataclass(frozen=True)
class CardSpec:
    name: str
    display: str
    sql: str
    row: int
    col: int
    size_x: int
    size_y: int
    viz_settings: dict
    has_date: bool = True
    has_cell: bool = True


CARDS: tuple[CardSpec, ...] = (
    CardSpec(
        name="Daily Summary & Coverage",
        display="table",
        sql=(
            "SELECT d.calendar_date::text AS calendar_date,\n"
            "       count(*) AS fact_rows,\n"
            "       sum(f.observation_count) AS total_observations,\n"
            "       count(DISTINCT f.cell_key) AS active_squares,\n"
            "       round(sum(f.internet_activity)::numeric, 2) AS internet_activity_units,\n"
            "       sum(f.internet_activity_coverage) AS internet_observations,\n"
            "       round(sum(f.call_in)::numeric, 2) AS call_in_units,\n"
            "       sum(f.call_in_coverage) AS call_in_observations,\n"
            "       round(sum(f.call_out)::numeric, 2) AS call_out_units,\n"
            "       sum(f.call_out_coverage) AS call_out_observations\n"
            "FROM warehouse.fact_network_activity f\n"
            "JOIN warehouse.dim_date d USING (date_key)\n"
            "JOIN warehouse.dim_cell c USING (cell_key)\n"
            "WHERE d.calendar_date = {{source_date}}\n"
            "[[AND c.cell_id = {{cell_id}}]]\n"
            "GROUP BY d.calendar_date"
        ),
        row=2,
        col=0,
        size_x=24,
        size_y=4,
        viz_settings={},
    ),
    CardSpec(
        name="Hourly Network Activity (Milan Local Time)",
        display="line",
        sql=(
            "WITH hours AS (SELECT generate_series(0, 23) AS hour_of_day),\n"
            "observed AS (\n"
            "    SELECT t.hour_of_day,\n"
            "           round(sum(f.internet_activity)::numeric, 2) AS internet_activity,\n"
            "           sum(f.internet_activity_coverage) AS internet_observations,\n"
            "           round(sum(f.sms_in)::numeric, 2) AS sms_in,\n"
            "           round(sum(f.sms_out)::numeric, 2) AS sms_out,\n"
            "           round(sum(f.call_in)::numeric, 2) AS call_in,\n"
            "           round(sum(f.call_out)::numeric, 2) AS call_out,\n"
            "           sum(f.observation_count) AS total_observations\n"
            "    FROM warehouse.fact_network_activity f\n"
            "    JOIN warehouse.dim_date d USING (date_key)\n"
            "    JOIN warehouse.dim_time t USING (time_key)\n"
            "    JOIN warehouse.dim_cell c USING (cell_key)\n"
            "    WHERE d.calendar_date = {{source_date}}\n"
            "    [[AND c.cell_id = {{cell_id}}]]\n"
            "    GROUP BY t.hour_of_day\n"
            ")\n"
            "SELECT h.hour_of_day,\n"
            "       o.internet_activity,\n"
            "       coalesce(o.internet_observations, 0) AS internet_observations,\n"
            "       o.sms_in,\n"
            "       o.sms_out,\n"
            "       o.call_in,\n"
            "       o.call_out,\n"
            "       coalesce(o.total_observations, 0) AS total_observations\n"
            "FROM hours h\n"
            "LEFT JOIN observed o USING (hour_of_day)\n"
            "ORDER BY h.hour_of_day"
        ),
        row=6,
        col=0,
        size_x=14,
        size_y=7,
        viz_settings={
            "graph.dimensions": ["hour_of_day"],
            "graph.metrics": ["internet_activity"],
            "graph.x_axis.title_text": "Milan Hour (0-23)",
            "graph.y_axis.title_text": "Internet Activity Units",
        },
    ),
    CardSpec(
        name="Daily Call Intensity (Incoming vs Outgoing)",
        display="bar",
        sql=(
            "SELECT d.calendar_date::text AS calendar_date,\n"
            "       round(sum(f.call_in)::numeric, 2) AS call_in_units,\n"
            "       round(sum(f.call_out)::numeric, 2) AS call_out_units,\n"
            "       sum(f.call_in_coverage) AS call_in_observations,\n"
            "       sum(f.call_out_coverage) AS call_out_observations\n"
            "FROM warehouse.fact_network_activity f\n"
            "JOIN warehouse.dim_date d USING (date_key)\n"
            "JOIN warehouse.dim_cell c USING (cell_key)\n"
            "WHERE 1 = 1\n"
            "[[AND d.calendar_date = {{source_date}}]]\n"
            "[[AND c.cell_id = {{cell_id}}]]\n"
            "GROUP BY d.calendar_date\n"
            "ORDER BY d.calendar_date"
        ),
        row=6,
        col=14,
        size_x=10,
        size_y=7,
        viz_settings={
            "graph.dimensions": ["calendar_date"],
            "graph.metrics": ["call_in_units", "call_out_units"],
            "graph.x_axis.title_text": "Reporting Date",
            "graph.y_axis.title_text": "Call Activity Units",
        },
    ),
    CardSpec(
        name="Top Squares by Internet Activity",
        display="table",
        sql=(
            "SELECT c.cell_id,\n"
            "       round(sum(f.internet_activity)::numeric, 2) AS recorded_internet_activity,\n"
            "       sum(f.internet_activity_coverage) AS contributing_observations,\n"
            "       sum(f.observation_count) AS total_observations\n"
            "FROM warehouse.fact_network_activity f\n"
            "JOIN warehouse.dim_cell c USING (cell_key)\n"
            "JOIN warehouse.dim_date d USING (date_key)\n"
            "WHERE d.calendar_date = {{source_date}}\n"
            "[[AND c.cell_id = {{cell_id}}]]\n"
            "GROUP BY c.cell_id\n"
            "HAVING sum(f.internet_activity_coverage) > 0\n"
            "ORDER BY sum(f.internet_activity) DESC, c.cell_id\n"
            "LIMIT 10"
        ),
        row=13,
        col=0,
        size_x=11,
        size_y=7,
        viz_settings={},
    ),
    CardSpec(
        name="Largest 10-Minute Internet Activity Spikes",
        display="table",
        sql=(
            "WITH changes AS (\n"
            "    SELECT c.cell_id,\n"
            "           f.event_time_utc,\n"
            "           to_char(f.event_time_utc AT TIME ZONE 'Europe/Rome', 'YYYY-MM-DD HH24:MI') "
            "AS milan_local_time,\n"
            "           f.internet_activity,\n"
            "           f.internet_activity_coverage AS contributing_observations,\n"
            "           lag(f.event_time_utc) OVER w AS prior_time,\n"
            "           lag(f.internet_activity) OVER w AS prior_activity,\n"
            "           lead(f.internet_activity) OVER w AS next_observed_activity\n"
            "    FROM warehouse.fact_network_activity f\n"
            "    JOIN warehouse.dim_cell c USING (cell_key)\n"
            "    JOIN warehouse.dim_date d USING (date_key)\n"
            "    WHERE d.calendar_date = {{source_date}}\n"
            "    [[AND c.cell_id = {{cell_id}}]]\n"
            "    WINDOW w AS (PARTITION BY f.cell_key ORDER BY f.event_time_utc)\n"
            "), ranked AS (\n"
            "    SELECT cell_id,\n"
            "           milan_local_time,\n"
            "           round((internet_activity - prior_activity)::numeric, 2) AS internet_increase,\n"
            "           round(prior_activity::numeric, 2) AS prior_activity,\n"
            "           round(internet_activity::numeric, 2) AS current_activity,\n"
            "           round(next_observed_activity::numeric, 2) AS next_observed_activity,\n"
            "           contributing_observations,\n"
            "           row_number() OVER (\n"
            "               PARTITION BY cell_id\n"
            "               ORDER BY internet_activity - prior_activity DESC, event_time_utc\n"
            "           ) AS rank_in_square\n"
            "    FROM changes\n"
            "    WHERE event_time_utc - prior_time = interval '10 minutes'\n"
            "      AND internet_activity > prior_activity\n"
            ")\n"
            "SELECT cell_id,\n"
            "       milan_local_time,\n"
            "       internet_increase,\n"
            "       prior_activity,\n"
            "       current_activity,\n"
            "       next_observed_activity,\n"
            "       contributing_observations\n"
            "FROM ranked\n"
            "WHERE rank_in_square = 1\n"
            "ORDER BY internet_increase DESC, cell_id\n"
            "LIMIT 10"
        ),
        row=13,
        col=11,
        size_x=13,
        size_y=7,
        viz_settings={},
    ),
)


class MetabaseClient:
    def __init__(self, base_url: str):
        self.base_url = base_url.rstrip("/")
        self.session_id: str | None = None

    def request(self, method: str, path: str, body: dict | list | None = None) -> dict | list:
        headers = {"Content-Type": "application/json"}
        if self.session_id:
            headers["X-Metabase-Session"] = self.session_id
        data = json.dumps(body).encode("utf-8") if body is not None else None
        req = Request(self.base_url + path, data=data, headers=headers, method=method)
        try:
            with urlopen(req, timeout=30) as resp:
                raw = resp.read().decode("utf-8")
                return json.loads(raw) if raw else {}
        except HTTPError as exc:
            detail = exc.read().decode("utf-8", errors="replace")
            raise RuntimeError(f"Metabase {method} {path} returned {exc.code}: {detail}") from exc

    def wait_healthy(self, timeout_seconds: float = 180.0) -> None:
        deadline = monotonic() + timeout_seconds
        while monotonic() < deadline:
            try:
                res = self.request("GET", "/api/health")
                if isinstance(res, dict) and res.get("status") == "ok":
                    return
            except (URLError, RuntimeError, OSError):
                pass
            sleep(3)
        raise TimeoutError(f"Metabase did not become healthy within {timeout_seconds}s")

    def authenticate(self, email: str, password: str) -> None:
        props = self.request("GET", "/api/session/properties")
        if not props.get("has-user-setup"):
            token = props.get("setup-token")
            res = self.request(
                "POST",
                "/api/setup",
                {
                    "token": token,
                    "user": {
                        "first_name": "TelecomPulse",
                        "last_name": "Admin",
                        "email": email,
                        "password": password,
                        "site_name": "TelecomPulse",
                    },
                    "prefs": {"site_name": "TelecomPulse", "allow_tracking": False},
                },
            )
            self.session_id = res["id"]
        else:
            res = self.request("POST", "/api/session", {"username": email, "password": password})
            self.session_id = res["id"]


def build_template_tags(spec: CardSpec) -> dict:
    tags = {}
    if spec.has_date:
        tags["source_date"] = {
            "id": "tp-source-date",
            "name": "source_date",
            "display-name": "Source Date",
            "type": "date",
            "required": True,
            "default": "2013-11-01",
        }
    if spec.has_cell:
        tags["cell_id"] = {
            "id": "tp-cell-id",
            "name": "cell_id",
            "display-name": "Grid Square (cell_id)",
            "type": "number",
            "required": False,
        }
    return tags


def render_sql_for_psql(sql: str, source_date: date, cell_id: int | None) -> str:
    """Substitute Metabase template tags and optional [[...]] clauses for direct psql check."""
    out = sql
    if cell_id is None:
        out = re.sub(r"\[\[[^\]]*\{\{cell_id\}\}[^\]]*\]\]", "", out)
    else:
        out = re.sub(r"\[\[([^\]]*\{\{cell_id\}\}[^\]]*)\]\]", r"\1", out)
        out = out.replace("{{cell_id}}", str(int(cell_id)))
    out = re.sub(r"\[\[([^\]]*\{\{source_date\}\}[^\]]*)\]\]", r"\1", out)
    out = out.replace("{{source_date}}", f"DATE '{source_date.isoformat()}'")
    return out


def ensure_database(client: MetabaseClient, warehouse_password: str) -> int:
    dbs = client.request("GET", "/api/database")
    items = dbs.get("data", dbs) if isinstance(dbs, dict) else dbs
    for db in items:
        if db["name"] == DATABASE_NAME:
            return int(db["id"])
    created = client.request(
        "POST",
        "/api/database",
        {
            "name": DATABASE_NAME,
            "engine": "postgres",
            "details": {
                "host": "warehouse",
                "port": 5432,
                "dbname": "telecompulse",
                "user": "tp_metabase",
                "password": warehouse_password,
                "ssl": False,
                "schema-filters-type": "inclusion",
                "schema-filters-patterns": "warehouse",
            },
            "is_full_sync": True,
            "auto_run_queries": True,
        },
    )
    return int(created["id"])


def ensure_collection(client: MetabaseClient) -> int:
    cols = client.request("GET", "/api/collection")
    for col in cols:
        if col.get("name") == COLLECTION_NAME and not col.get("archived"):
            return int(col["id"])
    created = client.request("POST", "/api/collection", {"name": COLLECTION_NAME})
    return int(created["id"])


def ensure_cards_and_dashboard(client: MetabaseClient, db_id: int, collection_id: int) -> tuple[int, dict[str, int]]:
    existing_cards = {
        c["name"]: c
        for c in client.request("GET", "/api/card")
        if not c.get("archived") and c.get("collection_id") == collection_id
    }
    card_ids: dict[str, int] = {}
    for spec in CARDS:
        payload = {
            "name": spec.name,
            "display": spec.display,
            "collection_id": collection_id,
            "dataset_query": {
                "type": "native",
                "database": db_id,
                "native": {"query": spec.sql, "template-tags": build_template_tags(spec)},
            },
            "visualization_settings": spec.viz_settings,
        }
        if spec.name in existing_cards:
            cid = int(existing_cards[spec.name]["id"])
            client.request("PUT", f"/api/card/{cid}", payload)
        else:
            cid = int(client.request("POST", "/api/card", payload)["id"])
        card_ids[spec.name] = cid

    dashboards = client.request("GET", "/api/dashboard")
    existing_dash = next(
        (d for d in dashboards if d.get("name") == DASHBOARD_NAME and not d.get("archived")),
        None,
    )
    params = [
        {
            "id": "param-date",
            "name": "Source Date",
            "slug": "source_date",
            "type": "date/single",
            "default": "2013-11-01",
            "required": True,
        },
        {
            "id": "param-cell",
            "name": "Grid Square (cell_id)",
            "slug": "cell_id",
            "type": "number/=",
            "required": False,
        },
    ]
    if existing_dash:
        dash_id = int(existing_dash["id"])
        client.request("PUT", f"/api/dashboard/{dash_id}", {"name": DASHBOARD_NAME, "parameters": params})
    else:
        dash_id = int(
            client.request(
                "POST",
                "/api/dashboard",
                {"name": DASHBOARD_NAME, "collection_id": collection_id, "parameters": params},
            )["id"]
        )

    dashcards = [
        {
            "id": -1,
            "card_id": None,
            "row": 0,
            "col": 0,
            "size_x": 24,
            "size_y": 2,
            "parameter_mappings": [],
            "visualization_settings": {
                "virtual_card": {"name": None, "display": "text", "visualization_settings": {}, "dataset_query": {}},
                "text": ATTRIBUTION_TEXT,
            },
        }
    ]
    for idx, spec in enumerate(CARDS, start=2):
        cid = card_ids[spec.name]
        mappings = []
        if spec.has_date:
            mappings.append(
                {
                    "parameter_id": "param-date",
                    "card_id": cid,
                    "target": ["variable", ["template-tag", "source_date"]],
                }
            )
        if spec.has_cell:
            mappings.append(
                {
                    "parameter_id": "param-cell",
                    "card_id": cid,
                    "target": ["variable", ["template-tag", "cell_id"]],
                }
            )
        dashcards.append(
            {
                "id": -idx,
                "card_id": cid,
                "row": spec.row,
                "col": spec.col,
                "size_x": spec.size_x,
                "size_y": spec.size_y,
                "parameter_mappings": mappings,
                "visualization_settings": {},
            }
        )
    client.request("PUT", f"/api/dashboard/{dash_id}", {"dashcards": dashcards, "parameters": params})
    return dash_id, card_ids


def _query_psql_json(sql: str) -> list[dict]:
    wrapped = f"SELECT coalesce(json_agg(t), '[]'::json) FROM ({sql}) t;"
    cmd = [
        "docker",
        "compose",
        "exec",
        "-T",
        "warehouse",
        "psql",
        "-X",
        "-A",
        "-t",
        "-U",
        "tp_metabase",
        "-d",
        "telecompulse",
        "-v",
        "ON_ERROR_STOP=1",
        "-c",
        wrapped,
    ]
    proc = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, check=True)
    return json.loads(proc.stdout.strip())


def _query_metabase_card(client: MetabaseClient, card_id: int, source_date: date, cell_id: int | None) -> list[dict]:
    parameters = [
        {
            "id": "tp-source-date",
            "type": "date/single",
            "target": ["variable", ["template-tag", "source_date"]],
            "value": source_date.isoformat(),
        }
    ]
    if cell_id is not None:
        parameters.append(
            {
                "id": "tp-cell-id",
                "type": "number/=",
                "target": ["variable", ["template-tag", "cell_id"]],
                "value": [cell_id],
            }
        )
    res = client.request("POST", f"/api/card/{card_id}/query", {"parameters": parameters})
    data = res["data"]
    cols = [c["name"] for c in data["cols"]]
    return [dict(zip(cols, row, strict=True)) for row in data["rows"]]


def _normalize_row(row: dict) -> dict:
    norm = {}
    for k, v in row.items():
        if isinstance(v, float):
            norm[k] = round(v, 4)
        else:
            norm[k] = v
    return norm


def verify_cards(
    client: MetabaseClient,
    card_ids: dict[str, int],
    source_date: date,
    cell_ids: tuple[int | None, ...] = (None, 5161),
) -> list[dict]:
    results = []
    for cell_id in cell_ids:
        for spec in CARDS:
            cid = card_ids[spec.name]
            mb_rows = [_normalize_row(r) for r in _query_metabase_card(client, cid, source_date, cell_id)]
            rendered_sql = render_sql_for_psql(spec.sql, source_date, cell_id)
            sql_rows = [_normalize_row(r) for r in _query_psql_json(rendered_sql)]
            if mb_rows != sql_rows:
                raise AssertionError(
                    f"Metabase card {spec.name!r} (date={source_date}, cell_id={cell_id}) "
                    f"disagreed with psql:\nMetabase={mb_rows[:2]}\nSQL={sql_rows[:2]}"
                )
            results.append(
                {
                    "card": spec.name,
                    "source_date": source_date.isoformat(),
                    "cell_id": cell_id,
                    "rows": len(mb_rows),
                    "matched_sql": True,
                    "sample": mb_rows[0] if mb_rows else None,
                }
            )
    return results


def main(argv=None):
    load_dotenv(ROOT / ".env")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", default="2013-11-01", type=date.fromisoformat)
    parser.add_argument("--cell-id", type=int, default=5161)
    parser.add_argument("--verify-only", action="store_true")
    args = parser.parse_args(argv)

    port = os.getenv("TP_METABASE_PORT", "13000")
    client = MetabaseClient(f"http://127.0.0.1:{port}")
    client.wait_healthy()
    client.authenticate(
        os.environ["TP_METABASE_ADMIN_EMAIL"],
        os.environ["TP_METABASE_ADMIN_PASSWORD"],
    )
    db_id = ensure_database(client, os.environ["TP_METABASE_WAREHOUSE_PASSWORD"])
    collection_id = ensure_collection(client)
    if args.verify_only:
        cards = {
            c["name"]: int(c["id"])
            for c in client.request("GET", "/api/card")
            if not c.get("archived") and c.get("collection_id") == collection_id
        }
        dash_id = next(
            int(d["id"])
            for d in client.request("GET", "/api/dashboard")
            if d.get("name") == DASHBOARD_NAME and not d.get("archived")
        )
    else:
        dash_id, cards = ensure_cards_and_dashboard(client, db_id, collection_id)

    checks = verify_cards(client, cards, args.date, (None, args.cell_id))
    print(
        json.dumps(
            {
                "metabase_url": f"http://127.0.0.1:{port}/dashboard/{dash_id}",
                "dashboard_id": dash_id,
                "database_id": db_id,
                "verified_checks": checks,
            },
            indent=2,
        ),
        flush=True,
    )


if __name__ == "__main__":
    main()
