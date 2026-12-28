BEGIN;
ALTER TABLE logs ADD COLUMN IF NOT EXISTS context jsonb NOT NULL DEFAULT '{}'::jsonb;
ALTER TABLE logs ADD COLUMN IF NOT EXISTS request_key text;
CREATE UNIQUE INDEX IF NOT EXISTS logs_request_key ON logs(room,username,request_key)
    WHERE request_key IS NOT NULL;
COMMIT;
