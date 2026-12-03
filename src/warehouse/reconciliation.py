"""Compare warehouse aggregates to a completed Gold receipt."""
import math

from src.columns import MEASURES


def reconcile(conn, day, receipt):
    metrics = ["count(*) AS fact_rows", "coalesce(sum(observation_count),0)::bigint AS observations"]
    for m in MEASURES:
        metrics.extend([f"sum({m}) AS {m}", f"coalesce(sum({m}_coverage),0)::bigint AS {m}_coverage"])
    result = conn.execute(
        f"SELECT {', '.join(metrics)} FROM warehouse.fact_network_activity f "
        "JOIN warehouse.dim_date d USING (date_key) WHERE d.calendar_date = %s", (day,)
    ).fetchone()
    if (result["fact_rows"], result["observations"]) != (receipt["gold_rows"], receipt["silver_rows"]):
        raise ValueError("warehouse row or observation count differs from Gold")
    for m in MEASURES:
        a, b = result[m], receipt["totals"][m]
        if (result[m + "_coverage"] != receipt["coverage"][m] or (a is None) != (b is None)
                or (a is not None and not math.isclose(a, b, rel_tol=1e-9, abs_tol=1e-10))):
            raise ValueError(f"warehouse reconciliation failed for {m}")
    return result
