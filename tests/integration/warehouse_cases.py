"""Invented dates and measures. All test facts live inside a rolled-back transaction."""
from datetime import date

import psycopg
from psycopg.rows import dict_row

from src.warehouse.load import SQL, reconcile


def apply_rows(conn, day, rows):
    conn.execute((SQL / "transformations/stage.sql").read_text())
    for cell, amount in rows:
        conn.execute("""
            INSERT INTO stage_gold VALUES (
                %s, %s, %s::date::timestamp AT TIME ZONE 'Europe/Rome', 1,
                %s, 1, NULL, 0, NULL, 0, NULL, 0, NULL, 0
            )
        """, (day, cell, day, amount))
    with psycopg.ClientCursor(conn) as cur:
        cur.execute((SQL / "transformations/load_day.sql").read_text(), {"day": day})
    conn.execute("DROP TABLE pg_temp.resolved_gold, pg_temp.stage_gold")


def facts(conn, day):
    return conn.execute("""
        SELECT c.cell_id, f.sms_in, f.internet_activity, f.internet_activity_coverage,
               t.minute_of_day FROM warehouse.fact_network_activity f
        JOIN warehouse.dim_cell c USING (cell_key) JOIN warehouse.dim_date d USING (date_key)
        JOIN warehouse.dim_time t USING (time_key) WHERE calendar_date = %s ORDER BY c.cell_id
    """, (day,)).fetchall()


def check():
    first, second = date(2099, 1, 1), date(2099, 1, 2)
    with psycopg.connect(autocommit=True, row_factory=dict_row) as conn:
        with conn.transaction(force_rollback=True):
            assert not facts(conn, first) and not facts(conn, second)
            apply_rows(conn, first, [(1, 0), (2, 3)])
            apply_rows(conn, second, [(2, 4)])
            neighbor = facts(conn, second)
            apply_rows(conn, first, [(1, 7)])
            expected = [{"cell_id": 1, "sms_in": 7.0, "internet_activity": None,
                         "internet_activity_coverage": 0, "minute_of_day": 0}]
            assert facts(conn, first) == expected and facts(conn, second) == neighbor
            try:
                with conn.transaction():
                    apply_rows(conn, first, [(1, 12)])
                    reconcile(conn, first, {"gold_rows": 99, "silver_rows": 99})
            except ValueError as error:
                assert "count differs" in str(error)
            else:
                raise AssertionError("invalid reconciliation committed")
            assert facts(conn, first) == expected
        assert not facts(conn, first) and not facts(conn, second)
    print("PASS warehouse corrections, stale fact removal, adjacent date isolation and rollback")


if __name__ == "__main__":
    check()
