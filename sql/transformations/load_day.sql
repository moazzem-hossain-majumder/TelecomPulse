-- The caller binds one date and runs these statements in the same transaction as COPY.
INSERT INTO warehouse.dim_date (calendar_date) VALUES (%(day)s)
ON CONFLICT (calendar_date) DO NOTHING;

INSERT INTO warehouse.dim_time (minute_of_day)
SELECT slot FROM generate_series(0, 1430, 10) AS slot
WHERE NOT EXISTS (SELECT FROM warehouse.dim_time t WHERE t.minute_of_day = slot)
ON CONFLICT (minute_of_day) DO NOTHING;

INSERT INTO warehouse.dim_cell (cell_id)
SELECT DISTINCT s.cell_id FROM stage_gold s
WHERE NOT EXISTS (SELECT FROM warehouse.dim_cell c WHERE c.cell_id = s.cell_id)
ORDER BY s.cell_id
ON CONFLICT (cell_id) DO NOTHING;

CREATE TEMP TABLE resolved_gold ON COMMIT DROP AS
SELECT c.cell_key, d.date_key, t.time_key, s.event_time_utc, s.observation_count,
       s.sms_in, s.sms_in_coverage,
       s.sms_out, s.sms_out_coverage,
       s.call_in, s.call_in_coverage,
       s.call_out, s.call_out_coverage,
       s.internet_activity, s.internet_activity_coverage
FROM stage_gold s
JOIN warehouse.dim_cell c USING (cell_id)
JOIN warehouse.dim_date d ON d.calendar_date = s.activity_date
JOIN warehouse.dim_time t ON t.minute_of_day =
    extract(hour FROM s.event_time_utc AT TIME ZONE 'Europe/Rome')::integer * 60
    + extract(minute FROM s.event_time_utc AT TIME ZONE 'Europe/Rome')::integer;

ANALYZE resolved_gold;

-- Remove facts absent from a corrected snapshot, scoped to this date only.
DELETE FROM warehouse.fact_network_activity f
USING warehouse.dim_date d
WHERE f.date_key = d.date_key AND d.calendar_date = %(day)s
  AND NOT EXISTS (SELECT FROM resolved_gold s
                  WHERE (s.cell_key, s.event_time_utc) = (f.cell_key, f.event_time_utc));

INSERT INTO warehouse.fact_network_activity AS f
    (cell_key, date_key, time_key, event_time_utc, observation_count,
     sms_in, sms_in_coverage,
     sms_out, sms_out_coverage,
     call_in, call_in_coverage,
     call_out, call_out_coverage,
     internet_activity, internet_activity_coverage)
SELECT * FROM resolved_gold
ON CONFLICT (cell_key, event_time_utc) DO UPDATE SET
    date_key = excluded.date_key, time_key = excluded.time_key,
    observation_count = excluded.observation_count,
    sms_in = excluded.sms_in, sms_in_coverage = excluded.sms_in_coverage,
    sms_out = excluded.sms_out, sms_out_coverage = excluded.sms_out_coverage,
    call_in = excluded.call_in, call_in_coverage = excluded.call_in_coverage,
    call_out = excluded.call_out, call_out_coverage = excluded.call_out_coverage,
    internet_activity = excluded.internet_activity, internet_activity_coverage = excluded.internet_activity_coverage
WHERE f IS DISTINCT FROM excluded;
