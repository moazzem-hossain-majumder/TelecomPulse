-- Invented teaching example. All objects and rows are temporary.
BEGIN;
CREATE TEMP TABLE area_history (
    area_key integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    area_code text NOT NULL,
    planning_region text NOT NULL,
    valid_from date NOT NULL,
    valid_to date,
    CHECK (valid_to IS NULL OR valid_to > valid_from),
    UNIQUE (area_code, valid_from)
);
CREATE UNIQUE INDEX one_current_area ON area_history (area_code) WHERE valid_to IS NULL;

-- Apply ordered changes for one code. Repeating the current value is a no-op.
CREATE PROCEDURE pg_temp.record_region(code text, region text, since date)
LANGUAGE plpgsql AS $$
DECLARE current_row area_history%ROWTYPE;
BEGIN
    SELECT * INTO current_row FROM area_history WHERE area_code = code AND valid_to IS NULL;
    IF FOUND THEN
        IF since < current_row.valid_from THEN RAISE EXCEPTION 'out-of-order change'; END IF;
        IF region = current_row.planning_region THEN RETURN; END IF;
        UPDATE area_history SET valid_to = since WHERE area_key = current_row.area_key;
    END IF;
    INSERT INTO area_history (area_code, planning_region, valid_from) VALUES (code, region, since);
END;
$$;
CALL pg_temp.record_region('DEMO-A', 'North', DATE '2020-01-01');
CALL pg_temp.record_region('DEMO-A', 'Central', DATE '2020-03-01');
CALL pg_temp.record_region('DEMO-A', 'Central', DATE '2020-03-01');

DO $$
BEGIN
    IF (SELECT count(*) FROM area_history) <> 2 OR
       (SELECT count(*) FROM area_history WHERE valid_to IS NULL) <> 1 OR
       (SELECT planning_region FROM area_history
        WHERE DATE '2020-02-15' <@ daterange(valid_from, valid_to, '[)')) IS DISTINCT FROM 'North' THEN
        RAISE EXCEPTION 'SCD2 history check failed';
    END IF;
END;
$$;
SELECT * FROM area_history ORDER BY valid_from;
ROLLBACK;
