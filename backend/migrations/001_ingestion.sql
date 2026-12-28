-- Stop old writers first. Run with psql -v ON_ERROR_STOP=1 as the application owner.
BEGIN;
CREATE TABLE IF NOT EXISTS api_keys (
    id text PRIMARY KEY,
    username text NOT NULL REFERENCES users(username) ON DELETE CASCADE,
    label text NOT NULL,
    key_hash text UNIQUE NOT NULL,
    key_preview text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    last_used_at timestamptz
);
CREATE INDEX IF NOT EXISTS api_keys_username ON api_keys(username);
INSERT INTO api_keys(id,username,label,key_hash,key_preview,created_at,last_used_at)
SELECT k->>'id', username, coalesce(k->>'label','Default key'), k->>'key_hash',
       coalesce(k->>'key_preview',''), coalesce((k->>'created_at')::timestamptz,now()),
       (k->>'last_used_at')::timestamptz
FROM users CROSS JOIN LATERAL jsonb_array_elements(data->'api_keys') AS k;
UPDATE users SET data = data - 'api_keys' WHERE data ? 'api_keys';

-- Preserve the application's existing retention for new rows.
ALTER TABLE logs ALTER COLUMN expires_at SET DEFAULT (now() + interval '365 days');
CREATE INDEX IF NOT EXISTS idx_logs_expiry ON logs(expires_at);

CREATE OR REPLACE FUNCTION update_room_timestamp()
RETURNS TRIGGER AS $$
BEGIN
    UPDATE rooms SET updated_at = NOW()
    WHERE room = NEW.room AND updated_at < NOW() - interval '1 second';
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trigger_update_room_ts ON logs;
CREATE TRIGGER trigger_update_room_ts AFTER INSERT ON logs
FOR EACH ROW EXECUTE FUNCTION update_room_timestamp();

CREATE OR REPLACE FUNCTION cleanup_expired_logs()
RETURNS void AS $$
BEGIN
    DELETE FROM logs WHERE id IN (
        SELECT id FROM logs WHERE expires_at < now()
        ORDER BY expires_at LIMIT 10000 FOR UPDATE SKIP LOCKED
    );
END;
$$ LANGUAGE plpgsql;
DO $$ BEGIN
    IF EXISTS (SELECT FROM pg_extension WHERE extname = 'pg_cron') THEN
        PERFORM cron.schedule('daily-retention', '* * * * *', 'SELECT cleanup_expired_logs();');
    END IF;
END $$;
COMMIT;
