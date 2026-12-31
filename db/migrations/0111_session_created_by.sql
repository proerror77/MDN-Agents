-- The person who created a session directly. A subject such as operator@example is no UUID.
-- No version before this migration reads or writes the column.
ALTER TABLE sessions ALTER COLUMN created_by TYPE TEXT USING created_by::text;
