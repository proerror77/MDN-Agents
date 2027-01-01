-- A creator controls visibility. Do not infer delegation for existing rows.
ALTER TABLE sessions ADD COLUMN acts_for TEXT;
ALTER TABLE workflow_runs ADD COLUMN started_by TEXT;
