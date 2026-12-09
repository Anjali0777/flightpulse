CREATE TABLE IF NOT EXISTS processed_events (
 event_id TEXT PRIMARY KEY,
 flight_id TEXT NOT NULL,
 sequence BIGINT NOT NULL,
 processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS flights (
 flight_id TEXT PRIMARY KEY,
 sequence BIGINT NOT NULL CHECK(sequence > 0),
 origin CHAR(3) NOT NULL,
 destination CHAR(3) NOT NULL,
 gate TEXT NOT NULL,
 status TEXT NOT NULL,
 delay_minutes INTEGER NOT NULL,
 inbound_delay_minutes INTEGER NOT NULL,
 weather_severity DOUBLE PRECISION NOT NULL,
 turnaround_minutes INTEGER NOT NULL,
 occurred_at TIMESTAMPTZ NOT NULL,
 delay_risk DOUBLE PRECISION NOT NULL CHECK(delay_risk BETWEEN 0 AND 1),
 updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS alerts (
 event_id TEXT PRIMARY KEY REFERENCES processed_events(event_id),
 flight_id TEXT NOT NULL REFERENCES flights(flight_id),
 kind TEXT NOT NULL,
 message TEXT NOT NULL,
 risk DOUBLE PRECISION NOT NULL,
 created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS alerts_created_idx ON alerts(created_at DESC);
