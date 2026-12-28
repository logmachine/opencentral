-- Observe plans at a non-trivial cardinality without changing benchmark data.
BEGIN;
INSERT INTO api_keys(id,username,key_hash,key_preview,label)
SELECT i::text,'legacy',md5(i::text),'dummy','dummy' FROM generate_series(1,10000) i;
INSERT INTO logs(room,username,level,module,message,timestamp)
SELECT 'legacy','legacy','INFO','test',i::text,now()-i*interval '1 second'
FROM generate_series(1,10000) i;
ANALYZE api_keys, logs;
EXPLAIN (ANALYZE,BUFFERS) SELECT username FROM api_keys WHERE key_hash=md5('501');
EXPLAIN (ANALYZE,BUFFERS) SELECT id,level,message,timestamp::text FROM logs
WHERE room='legacy' AND expires_at>now() ORDER BY logs.timestamp DESC,id DESC LIMIT 100;
EXPLAIN (ANALYZE,BUFFERS) SELECT id FROM logs WHERE expires_at<now() ORDER BY expires_at LIMIT 10000;
ROLLBACK;
