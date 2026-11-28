ALTER TABLE assignments ADD COLUMN measurements_lost boolean NOT NULL DEFAULT false;
CREATE TABLE pending_finalizations (
    run_id uuid PRIMARY KEY REFERENCES runs(id),
    payload jsonb NOT NULL,
    retry_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX pending_finalizations_retry ON pending_finalizations (retry_at);
