ALTER TABLE agent_handoff_events
    ADD COLUMN result_schema jsonb,
    ADD COLUMN completion jsonb;
