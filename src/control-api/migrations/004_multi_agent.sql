ALTER TABLE runs ADD COLUMN scheduled_start_at timestamptz;
ALTER TABLE runs ADD COLUMN failure_reason text;
ALTER TABLE assignments ADD COLUMN actual_start_at timestamptz;
ALTER TABLE assignments ADD COLUMN generation_stopped_at timestamptz;
ALTER TABLE assignments ADD COLUMN finished_at timestamptz;
CREATE UNIQUE INDEX assignments_run_agent ON assignments (run_id, agent_id);
