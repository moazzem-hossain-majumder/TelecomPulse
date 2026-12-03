CREATE TABLE IF NOT EXISTS warehouse.dim_cell (
    cell_key integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    cell_id integer NOT NULL UNIQUE CHECK (cell_id BETWEEN 1 AND 10000)
);

CREATE TABLE IF NOT EXISTS warehouse.dim_date (
    date_key integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    calendar_date date NOT NULL UNIQUE,
    calendar_year integer GENERATED ALWAYS AS (extract(year FROM calendar_date)::integer) STORED,
    calendar_month integer GENERATED ALWAYS AS (extract(month FROM calendar_date)::integer) STORED,
    iso_weekday integer GENERATED ALWAYS AS (extract(isodow FROM calendar_date)::integer) STORED
);

CREATE TABLE IF NOT EXISTS warehouse.dim_time (
    time_key integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    minute_of_day integer NOT NULL UNIQUE CHECK (minute_of_day BETWEEN 0 AND 1430 AND minute_of_day % 10 = 0),
    hour_of_day integer GENERATED ALWAYS AS (minute_of_day / 60) STORED,
    minute_of_hour integer GENERATED ALWAYS AS (minute_of_day % 60) STORED
);

CREATE TABLE IF NOT EXISTS warehouse.fact_network_activity (
    cell_key integer NOT NULL REFERENCES warehouse.dim_cell,
    date_key integer NOT NULL REFERENCES warehouse.dim_date,
    time_key integer NOT NULL REFERENCES warehouse.dim_time,
    event_time_utc timestamptz NOT NULL,
    observation_count bigint NOT NULL CHECK (observation_count > 0),
    sms_in double precision,
    sms_in_coverage bigint NOT NULL CHECK (sms_in_coverage BETWEEN 0 AND observation_count),
    CHECK ((sms_in IS NULL) = (sms_in_coverage = 0) AND sms_in >= 0 AND sms_in < 'Infinity'::float8),
    sms_out double precision,
    sms_out_coverage bigint NOT NULL CHECK (sms_out_coverage BETWEEN 0 AND observation_count),
    CHECK ((sms_out IS NULL) = (sms_out_coverage = 0) AND sms_out >= 0 AND sms_out < 'Infinity'::float8),
    call_in double precision,
    call_in_coverage bigint NOT NULL CHECK (call_in_coverage BETWEEN 0 AND observation_count),
    CHECK ((call_in IS NULL) = (call_in_coverage = 0) AND call_in >= 0 AND call_in < 'Infinity'::float8),
    call_out double precision,
    call_out_coverage bigint NOT NULL CHECK (call_out_coverage BETWEEN 0 AND observation_count),
    CHECK ((call_out IS NULL) = (call_out_coverage = 0) AND call_out >= 0 AND call_out < 'Infinity'::float8),
    internet_activity double precision,
    internet_activity_coverage bigint NOT NULL CHECK (internet_activity_coverage BETWEEN 0 AND observation_count),
    CHECK ((internet_activity IS NULL) = (internet_activity_coverage = 0) AND internet_activity >= 0 AND internet_activity < 'Infinity'::float8),
    PRIMARY KEY (cell_key, event_time_utc)
);
CREATE INDEX IF NOT EXISTS fact_network_activity_date_time
    ON warehouse.fact_network_activity (date_key, time_key);

CREATE TABLE IF NOT EXISTS warehouse.load_receipt (
    calendar_date date PRIMARY KEY REFERENCES warehouse.dim_date(calendar_date),
    gold_target text NOT NULL,
    delta_version bigint NOT NULL,
    receipt_sha256 char(64) NOT NULL,
    fact_rows bigint NOT NULL,
    observations bigint NOT NULL,
    reconciliation jsonb NOT NULL,
    loaded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
