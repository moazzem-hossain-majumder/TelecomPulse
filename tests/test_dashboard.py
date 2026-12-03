"""Unit tests for Metabase SQL card rendering and template tags."""

from datetime import date

from src.dashboard.metabase import ATTRIBUTION_TEXT, CARDS, build_template_tags, render_sql_for_psql


def test_card_sql_substitutes_optional_cell_filter():
    for spec in CARDS:
        tags = build_template_tags(spec)
        assert "source_date" in tags and "cell_id" in tags
        city_sql = render_sql_for_psql(spec.sql, date(2013, 11, 1), None)
        assert "{{" not in city_sql and "[[" not in city_sql
        assert "DATE '2013-11-01'" in city_sql
        cell_sql = render_sql_for_psql(spec.sql, date(2013, 11, 1), 5161)
        assert "{{" not in cell_sql and "[[" not in cell_sql
        assert "5161" in cell_sql


def test_attribution_notes_proportional_units_and_odbl():
    assert "ODbL 1.0" in ATTRIBUTION_TEXT
    assert "from BigDataChallenge contest" in ATTRIBUTION_TEXT
    assert "proportional intensity units" in ATTRIBUTION_TEXT
