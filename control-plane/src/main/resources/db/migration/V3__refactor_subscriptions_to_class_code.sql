ALTER TABLE subscriptions RENAME COLUMN exchange TO class_code;
ALTER TABLE subscriptions RENAME COLUMN symbol TO instrument_uid;
ALTER TABLE subscriptions ADD COLUMN ticker VARCHAR(64) NOT NULL DEFAULT '';

UPDATE subscriptions s
SET class_code = i.class_code,
    ticker = i.ticker
FROM instruments i
WHERE s.instrument_uid = i.instrument_uid;
