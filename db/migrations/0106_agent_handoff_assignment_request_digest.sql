ALTER TABLE agent_handoff_assignments
    ADD COLUMN request_digest text,
    ADD COLUMN initial_message text;
