CREATE TEMP TABLE stage_gold (
    activity_date date NOT NULL,
    cell_id integer NOT NULL,
    event_time_utc timestamptz NOT NULL,
    observation_count bigint NOT NULL,
    sms_in double precision,
    sms_in_coverage bigint NOT NULL,
    sms_out double precision,
    sms_out_coverage bigint NOT NULL,
    call_in double precision,
    call_in_coverage bigint NOT NULL,
    call_out double precision,
    call_out_coverage bigint NOT NULL,
    internet_activity double precision,
    internet_activity_coverage bigint NOT NULL,
    PRIMARY KEY (cell_id, event_time_utc),
    CHECK (activity_date = (event_time_utc AT TIME ZONE 'Europe/Rome')::date),
    CHECK (mod(extract(epoch FROM event_time_utc), 600) = 0)
) ON COMMIT DROP;
