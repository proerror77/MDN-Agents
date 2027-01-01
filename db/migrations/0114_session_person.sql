-- A creator controls visibility. Do not infer delegation for existing rows.
ALTER TABLE sessions
    ADD COLUMN acts_for TEXT,
    ADD COLUMN acts_for_session_id UUID,
    ADD CONSTRAINT session_person_root CHECK (
        acts_for_session_id IS NULL OR (acts_for IS NULL AND acts_for_session_id <> id)
    );
