"""Exercise key migration and expiry in a disposable database."""
import hashlib
import json
import os
import sys

import psycopg

db = psycopg.connect(os.environ["DATABASE_URL"], autocommit=True)
digest = hashlib.sha256(b"test-key").hexdigest()
if sys.argv[1] == "seed":
    data = {"type": "user", "api_keys": [{"id": "old", "key_hash": digest}]}
    db.execute("INSERT INTO users(username,data) VALUES ('legacy',%s)", (json.dumps(data),))
    db.execute("INSERT INTO rooms(room,owner_type,owner_id) VALUES ('legacy','user','legacy')")
    db.execute("""
        INSERT INTO logs(room,username,level,module,message,expires_at)
        SELECT 'legacy','legacy','INFO','test',i::text,now()-interval '1 day'
        FROM generate_series(1,10001) i
    """)
else:
    assert db.execute("SELECT key_hash FROM api_keys WHERE username='legacy'").fetchone() == (digest,)
    assert db.execute("SELECT data FROM users WHERE username='legacy'").fetchone() == ({"type": "user"},)
    db.execute("SELECT cleanup_expired_logs()")
    assert db.execute("SELECT count(*) FROM logs").fetchone() == (1,)
    db.execute("SELECT cleanup_expired_logs()")
    assert db.execute("SELECT count(*) FROM logs").fetchone() == (0,)
    print("Migration, reapplication and bounded cleanup passed")
db.close()
