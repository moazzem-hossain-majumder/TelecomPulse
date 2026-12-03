-- psql accepts -v day=YYYY-MM-DD. Default to the verified Milan day.
\if :{?day}
\else
\set day 2013-11-01
\endif
SET TIME ZONE 'UTC';

-- Rank squares with measured internet activity.
SELECT c.cell_id, sum(f.internet_activity) AS recorded_internet_activity,
       sum(f.internet_activity_coverage) AS contributing_observations
FROM warehouse.fact_network_activity f
JOIN warehouse.dim_cell c USING (cell_key)
JOIN warehouse.dim_date d USING (date_key)
WHERE d.calendar_date = :'day'
GROUP BY c.cell_id HAVING sum(f.internet_activity_coverage) > 0
ORDER BY recorded_internet_activity DESC, c.cell_id LIMIT 10;

-- All 24 Milan hours, including hours with no observed traffic.
WITH hours AS (SELECT generate_series(0,23) AS hour_of_day),
observed AS (
    SELECT t.hour_of_day, sum(f.sms_in) AS sms_in, sum(f.sms_out) AS sms_out,
           sum(f.call_in) AS call_in, sum(f.call_out) AS call_out
    FROM warehouse.fact_network_activity f
    JOIN warehouse.dim_date d USING (date_key) JOIN warehouse.dim_time t USING (time_key)
    WHERE d.calendar_date = :'day' GROUP BY t.hour_of_day
)
SELECT * FROM hours LEFT JOIN observed USING (hour_of_day) ORDER BY hour_of_day;

-- Daily incoming and outgoing call activity; keep directions in separate units/columns.
SELECT d.calendar_date, sum(f.call_in) AS call_in, sum(f.call_out) AS call_out
FROM warehouse.fact_network_activity f JOIN warehouse.dim_date d USING (date_key)
GROUP BY d.calendar_date ORDER BY call_in DESC NULLS LAST, d.calendar_date LIMIT 10;

-- Largest increase per square between adjacent measured ten-minute intervals.
WITH changes AS (
    SELECT c.cell_id, event_time_utc, internet_activity,
           lag(event_time_utc) OVER w AS prior_time,
           lag(internet_activity) OVER w AS prior_activity,
           lead(internet_activity) OVER w AS next_observed_activity
    FROM warehouse.fact_network_activity f JOIN warehouse.dim_cell c USING (cell_key)
    JOIN warehouse.dim_date d USING (date_key) WHERE d.calendar_date = :'day'
    WINDOW w AS (PARTITION BY f.cell_key ORDER BY event_time_utc)
), ranked AS (
    SELECT *, internet_activity - prior_activity AS increase,
           row_number() OVER (PARTITION BY cell_id
                              ORDER BY internet_activity - prior_activity DESC, event_time_utc) AS rank_in_square
    FROM changes WHERE event_time_utc - prior_time = interval '10 minutes'
      AND internet_activity > prior_activity
)
SELECT cell_id, event_time_utc, increase, next_observed_activity FROM ranked
WHERE rank_in_square = 1 ORDER BY increase DESC, cell_id LIMIT 10;

-- The fact primary key starts with cell_key and then event time.
EXPLAIN (ANALYZE, BUFFERS)
SELECT f.event_time_utc, f.internet_activity
FROM warehouse.fact_network_activity f JOIN warehouse.dim_cell c USING (cell_key)
WHERE c.cell_id = 1
  AND f.event_time_utc >= (:'day'::date::timestamp AT TIME ZONE 'Europe/Rome')
  AND f.event_time_utc < ((:'day'::date + 1)::timestamp AT TIME ZONE 'Europe/Rome')
ORDER BY f.event_time_utc;
