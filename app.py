from flask import Flask, request, jsonify, session, send_file, render_template, Response
from flask_cors import CORS
import os
import base64
import hmac
import hashlib
import secrets
import sys
import json
import shutil
import socket
import subprocess
import time
import threading
import sqlite3
import mimetypes
import datetime
import getpass
from pathlib import Path
from werkzeug.utils import secure_filename
from werkzeug.middleware.proxy_fix import ProxyFix
import psycopg2
import psycopg2.extras
from psycopg2 import IntegrityError
from psycopg2.pool import ThreadedConnectionPool
# pyrefly: ignore [missing-import]
from dotenv import load_dotenv

if getattr(sys, 'frozen', False) and hasattr(sys, '_MEIPASS'):
    load_dotenv(os.path.join(sys._MEIPASS, '.env'))
load_dotenv('.env.local')
load_dotenv('.env')

# Force UTF-8 encoding for stdout and stderr on Windows consoles
try:
    if sys.stdout and hasattr(sys.stdout, 'reconfigure'):
        sys.stdout.reconfigure(encoding='utf-8')
    if sys.stderr and hasattr(sys.stderr, 'reconfigure'):
        sys.stderr.reconfigure(encoding='utf-8')
except Exception:
    pass

from collections import OrderedDict
import urllib.parse

DB_POOL = None
IS_FROZEN = getattr(sys, 'frozen', False)
IS_VERCEL = bool(os.getenv("VERCEL") or os.getenv("VERCEL_ENV"))
IS_RENDER = bool(os.getenv("RENDER") or os.getenv("RENDER_EXTERNAL_URL"))
IS_CLOUD_HOST = IS_VERCEL or IS_RENDER
NODE_HEARTBEAT_TTL = 35.0
RELAY_CHUNK_SIZE = 1024 * 1024 if IS_VERCEL else 3 * 1024 * 1024  # 3 MB on Render/Desktop, 1 MB on Vercel
LOCAL_CHUNK_SIZE = 16 * 1024 * 1024  # 16 MB direct-to-disk streaming chunks on local/desktop
JOB_EXPIRE_SECONDS = 900.0      # Purge transient relay chunks after 15 minutes
USE_DISK_RELAY = not IS_VERCEL  # Render & Local share /tmp NVMe disk; avoids Neon 512MB BYTEA limits
_RELAY_TMP_DIR = os.path.join('/tmp', 'mycloud_relay')

# Fast in-memory transfer buffer & event signals (cuts relay latency and DB reads)
_FAST_CHUNK_LOCK = threading.Lock()
_FAST_CHUNK_BUFFER = OrderedDict()  # (job_id, chunk_index) -> (bytes, timestamp)
_FAST_BUFFER_BYTES = 0
_FAST_BUFFER_MAX_BYTES = 64 * 1024 * 1024
_LOCAL_WORKER_WAKE = threading.Event()
_NODE_POLL_EVENT = threading.Event()
_STATUS_WAKE_EVENT = threading.Event()
_LAST_CLEANUP_TS = 0.0
_PART_FILE_LOCKS = {}
_PART_LOCK_GUARD = threading.Lock()


def _get_part_lock(path):
    with _PART_LOCK_GUARD:
        lock = _PART_FILE_LOCKS.get(path)
        if lock is None:
            lock = threading.Lock()
            _PART_FILE_LOCKS[path] = lock
        return lock


def _disk_relay_dir(job_id):
    safe_id = ''.join(ch for ch in str(job_id) if ch.isalnum() or ch in '-_')
    return os.path.join(_RELAY_TMP_DIR, safe_id)


def _disk_relay_chunk_path(job_id, chunk_index):
    return os.path.join(_disk_relay_dir(job_id), f"{int(chunk_index)}.chk")


def _write_relay_chunk(conn, job_id, chunk_index, data, update_job_count=True):
    chunk_index = int(chunk_index)
    is_new = False
    if USE_DISK_RELAY:
        rdir = _disk_relay_dir(job_id)
        os.makedirs(rdir, exist_ok=True)
        cpath = _disk_relay_chunk_path(job_id, chunk_index)
        is_new = not os.path.exists(cpath)
        with open(cpath, 'wb') as f:
            f.write(data)
        if is_new and update_job_count and conn is not None:
            conn.execute(
                "UPDATE transfer_jobs SET uploaded_chunks = uploaded_chunks + 1, updated_at_ts=? WHERE job_id=?",
                (time.time(), job_id)
            )
    else:
        existing = conn.execute(
            "SELECT id FROM transfer_chunks WHERE job_id=? AND chunk_index=?",
            (job_id, chunk_index)
        ).fetchone()
        if existing:
            conn.execute("UPDATE transfer_chunks SET chunk_data=? WHERE id=?", (psycopg2.Binary(data) if not USE_SQLITE else data, existing['id']))
        else:
            is_new = True
            conn.execute(
                "INSERT INTO transfer_chunks (job_id, chunk_index, chunk_data) VALUES (?, ?, ?)",
                (job_id, chunk_index, psycopg2.Binary(data) if not USE_SQLITE else data)
            )
            if update_job_count:
                conn.execute(
                    "UPDATE transfer_jobs SET uploaded_chunks = uploaded_chunks + 1, updated_at_ts=? WHERE job_id=?",
                    (time.time(), job_id)
                )
    _cache_chunk_put(job_id, chunk_index, data)
    return is_new


def _read_relay_chunk(conn, job_id, chunk_index, delete=False):
    chunk_index = int(chunk_index)
    cached = _cache_chunk_pop(job_id, chunk_index) if delete else None
    if cached is not None:
        if USE_DISK_RELAY:
            cpath = _disk_relay_chunk_path(job_id, chunk_index)
            if os.path.exists(cpath):
                try:
                    os.remove(cpath)
                except Exception:
                    pass
        elif conn is not None:
            conn.execute("DELETE FROM transfer_chunks WHERE job_id=? AND chunk_index=?", (job_id, chunk_index))
        return cached

    if USE_DISK_RELAY:
        cpath = _disk_relay_chunk_path(job_id, chunk_index)
        if os.path.exists(cpath):
            with open(cpath, 'rb') as f:
                data = f.read()
            if delete:
                try:
                    os.remove(cpath)
                except Exception:
                    pass
            return data

    if conn is not None:
        row = conn.execute(
            "SELECT chunk_data FROM transfer_chunks WHERE job_id=? AND chunk_index=?",
            (job_id, chunk_index)
        ).fetchone()
        if row:
            data = bytes(row['chunk_data'])
            if delete:
                conn.execute("DELETE FROM transfer_chunks WHERE job_id=? AND chunk_index=?", (job_id, chunk_index))
            return data
    return None


def _list_relay_chunk_indices(conn, job_id):
    if USE_DISK_RELAY:
        rdir = _disk_relay_dir(job_id)
        if os.path.exists(rdir):
            indices = []
            for fname in os.listdir(rdir):
                if fname.endswith('.chk'):
                    try:
                        indices.append(int(fname[:-4]))
                    except ValueError:
                        pass
            return sorted(indices)
    rows = conn.execute(
        "SELECT chunk_index FROM transfer_chunks WHERE job_id=? ORDER BY chunk_index ASC",
        (job_id,)
    ).fetchall()
    return [r['chunk_index'] for r in rows]


def _purge_relay_job(conn, job_id):
    _cache_job_purge(job_id)
    rdir = _disk_relay_dir(job_id)
    if os.path.exists(rdir):
        try:
            shutil.rmtree(rdir, ignore_errors=True)
        except Exception:
            pass
    if conn is not None:
        try:
            conn.execute("DELETE FROM transfer_chunks WHERE job_id=?", (job_id,))
        except Exception:
            pass


def _stream_file_sha256(path):
    sha = hashlib.sha256()
    with open(path, 'rb') as f:
        while True:
            blk = f.read(1024 * 1024)
            if not blk:
                break
            sha.update(blk)
    return sha.hexdigest()


def _cache_chunk_put(job_id, chunk_index, data):
    global _FAST_BUFFER_BYTES
    if not data or len(data) > 16 * 1024 * 1024:
        return
    key = (job_id, int(chunk_index))
    with _FAST_CHUNK_LOCK:
        old = _FAST_CHUNK_BUFFER.pop(key, None)
        if old:
            _FAST_BUFFER_BYTES -= len(old[0])
        _FAST_CHUNK_BUFFER[key] = (data, time.time())
        _FAST_BUFFER_BYTES += len(data)
        while _FAST_BUFFER_BYTES > _FAST_BUFFER_MAX_BYTES and _FAST_CHUNK_BUFFER:
            _, evicted = _FAST_CHUNK_BUFFER.popitem(last=False)
            _FAST_BUFFER_BYTES -= len(evicted[0])


def _cache_chunk_pop(job_id, chunk_index):
    global _FAST_BUFFER_BYTES
    key = (job_id, int(chunk_index))
    with _FAST_CHUNK_LOCK:
        item = _FAST_CHUNK_BUFFER.pop(key, None)
        if item:
            _FAST_BUFFER_BYTES -= len(item[0])
            return item[0]
    return None


def _cache_job_purge(job_id):
    global _FAST_BUFFER_BYTES
    with _FAST_CHUNK_LOCK:
        keys = [k for k in _FAST_CHUNK_BUFFER if k[0] == job_id]
        for k in keys:
            item = _FAST_CHUNK_BUFFER.pop(k, None)
            if item:
                _FAST_BUFFER_BYTES -= len(item[0])


def _signal_transfer_wake(local_only=False):
    _LOCAL_WORKER_WAKE.set()
    _NODE_POLL_EVENT.set()
    if not local_only:
        _STATUS_WAKE_EVENT.set()


def get_database_url():
    """Pooled connection string for application runtime queries."""
    return os.getenv("DATABASE_URL")


def get_direct_database_url():
    """Direct (non-pooled) connection string for schema creation & migrations."""
    return os.getenv("DATABASE_URL_UNPOOLED") or os.getenv("DATABASE_URL")


def get_app_dir():
    if IS_CLOUD_HOST:
        app_dir = Path('/tmp/mycloud')
    elif sys.platform == 'win32':
        app_dir = Path(os.environ.get('APPDATA', '~')).expanduser() / 'MyCloud'
    elif sys.platform == 'darwin':
        app_dir = Path('~/Library/Application Support/MyCloud').expanduser()
    else:
        app_dir = Path('~/.config/mycloud').expanduser()
    try:
        app_dir.mkdir(parents=True, exist_ok=True)
    except Exception:
        pass
    return str(app_dir)


APP_DIR = get_app_dir()
DB_PATH = os.path.join(APP_DIR, 'mycloud.db')
CONFIG_PATH = os.path.join(APP_DIR, 'config.json')
NODE_ID_PATH = os.path.join(APP_DIR, 'local_node_id.txt')


def load_config():
    if os.path.exists(CONFIG_PATH):
        try:
            with open(CONFIG_PATH, 'r', encoding='utf-8') as f:
                return json.load(f)
        except Exception:
            pass
    return None


def save_config(config_data):
    try:
        os.makedirs(APP_DIR, exist_ok=True)
        with open(CONFIG_PATH, 'w', encoding='utf-8') as f:
            json.dump(config_data, f, indent=4)
    except Exception as e:
        print(f"Error saving config: {e}")


def get_or_create_local_node_id():
    if os.path.exists(NODE_ID_PATH):
        try:
            val = open(NODE_ID_PATH, 'r', encoding='utf-8').read().strip()
            if val:
                return val
        except Exception:
            pass
    node_id = f"NODE-{socket.gethostname()[:12].upper()}-{secrets.token_hex(3).upper()}"
    node_id = ''.join(ch if ch.isalnum() or ch == '-' else '-' for ch in node_id)
    try:
        os.makedirs(APP_DIR, exist_ok=True)
        with open(NODE_ID_PATH, 'w', encoding='utf-8') as f:
            f.write(node_id)
    except Exception:
        pass
    return node_id


if IS_FROZEN:
    template_folder = os.path.join(sys._MEIPASS, 'templates')
    static_folder = os.path.join(sys._MEIPASS, 'static')
    app = Flask(__name__, template_folder=template_folder, static_folder=static_folder)
else:
    app = Flask(__name__)

app.wsgi_app = ProxyFix(app.wsgi_app, x_for=1, x_proto=1, x_host=1, x_prefix=1)

# Deterministic secret key across serverless / cloud worker restarts
_secret_seed = os.getenv("SECRET_KEY") or get_database_url() or os.getenv("NEON_BRANCH_ID") or "mycloud-local-secret"
app.secret_key = os.getenv("SECRET_KEY") or hashlib.sha256(_secret_seed.encode('utf-8')).hexdigest()
app.config['SESSION_COOKIE_SAMESITE'] = 'Lax'
app.config['SESSION_COOKIE_HTTPONLY'] = True
app.config['PERMANENT_SESSION_LIFETIME'] = datetime.timedelta(days=365)
app.config['SESSION_REFRESH_EACH_REQUEST'] = True
if IS_CLOUD_HOST:
    app.config['SESSION_COOKIE_SECURE'] = True


def _sign_web_session_token(admin_name=None, user_name=None):
    if not admin_name and not user_name:
        return ''
    payload = json.dumps({
        'admin': admin_name,
        'user': user_name,
        'exp': int(time.time()) + 365 * 86400
    }, separators=(',', ':'), sort_keys=True).encode('utf-8')
    b64 = base64.urlsafe_b64encode(payload).decode('ascii').rstrip('=')
    sig = hmac.new(app.secret_key.encode('utf-8'), b64.encode('ascii'), hashlib.sha256).hexdigest()
    return f"{b64}.{sig}"


def _verify_web_session_token(token):
    if not token or '.' not in token:
        return None
    try:
        b64, sig = token.split('.', 1)
        expected = hmac.new(app.secret_key.encode('utf-8'), b64.encode('ascii'), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(sig, expected):
            return None
        padded = b64 + '=' * (-len(b64) % 4)
        data = json.loads(base64.urlsafe_b64decode(padded.encode('ascii')).decode('utf-8'))
        if int(data.get('exp', 0)) < int(time.time()):
            return None
        return {
            'admin': data.get('admin') or None,
            'user': data.get('user') or None
        }
    except Exception:
        return None


@app.before_request
def _keep_session_permanent():
    hdr = request.headers.get('X-MyCloud-Session', '').strip()
    if hdr:
        tok = _verify_web_session_token(hdr)
        if tok:
            if tok.get('admin') and 'admin' not in session:
                session['admin'] = tok['admin']
            if tok.get('user') and 'user' not in session:
                session['user'] = tok['user']
    if 'admin' in session or 'user' in session:
        session.permanent = True

CORS(app, supports_credentials=True)


# ─────────────────────────────────────────
# DATABASE SETUP (METADATA ONLY + TRANSIENT RELAY)
# ─────────────────────────────────────────
class PostgresWrapper:
    def __init__(self, conn, pooled=True):
        self.conn = conn
        self.pooled = pooled

    def execute(self, query, params=()):
        query = query.replace('?', '%s')
        cur = self.conn.cursor()
        cur.execute(query, params)
        return cur

    def cursor(self):
        return self

    def commit(self):
        if self.conn:
            self.conn.commit()

    def close(self):
        global DB_POOL
        if self.conn:
            if self.pooled and DB_POOL:
                DB_POOL.putconn(self.conn)
            else:
                self.conn.close()
            self.conn = None

    def rollback(self):
        if self.conn:
            self.conn.rollback()


def _dict_row_factory(cursor, row):
    return {col[0]: row[idx] for idx, col in enumerate(cursor.description)}


class SQLiteWrapper:
    def __init__(self, conn):
        self.conn = conn

    def execute(self, query, params=()):
        query = query.replace('SERIAL PRIMARY KEY', 'INTEGER PRIMARY KEY AUTOINCREMENT')
        query = query.replace('ADD COLUMN IF NOT EXISTS', 'ADD COLUMN')
        query = query.replace('DOUBLE PRECISION', 'REAL')
        query = query.replace('BYTEA', 'BLOB')
        cur = self.conn.cursor()
        cur.execute(query, params)
        return cur

    def cursor(self):
        return self

    def commit(self):
        self.conn.commit()

    def close(self):
        self.conn.close()

    def rollback(self):
        try:
            self.conn.rollback()
        except Exception:
            pass


last_reconnect_attempt = 0
USE_SQLITE = False
is_syncing = False
_db_initialized = False
_db_init_lock = threading.Lock()


def trigger_db_sync():
    global is_syncing
    if is_syncing or IS_CLOUD_HOST:
        return
    t = threading.Thread(target=sync_databases, daemon=True)
    t.start()


def sync_databases():
    global is_syncing
    if is_syncing or IS_CLOUD_HOST:
        return
    is_syncing = True
    print("Database sync started: Neon <-> Local SQLite")

    pg_conn = None
    sl_conn = None
    try:
        db_url = get_database_url()
        if not db_url:
            raise RuntimeError("DATABASE_URL is not configured")
        pg_conn = psycopg2.connect(db_url)
        pg_conn.autocommit = False
        pg_cur = pg_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)

        sl_conn = sqlite3.connect(DB_PATH)
        sl_conn.row_factory = _dict_row_factory
        sl_cur = sl_conn.cursor()

        pg_cur.execute('''CREATE TABLE IF NOT EXISTS admins (
            id SERIAL PRIMARY KEY,
            username TEXT UNIQUE NOT NULL,
            password TEXT NOT NULL
        )''')
        pg_cur.execute('''CREATE TABLE IF NOT EXISTS clouds (
            id SERIAL PRIMARY KEY,
            name TEXT UNIQUE NOT NULL,
            password TEXT NOT NULL,
            storage_path TEXT NOT NULL,
            limit_gb INTEGER DEFAULT 100,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            admin_owner TEXT DEFAULT 'admin',
            node_id TEXT DEFAULT NULL,
            status TEXT DEFAULT 'OFFLINE',
            last_seen_ts DOUBLE PRECISION DEFAULT 0,
            tunnel_url TEXT DEFAULT NULL
        )''')
        pg_cur.execute('''CREATE TABLE IF NOT EXISTS users (
            id SERIAL PRIMARY KEY,
            username TEXT UNIQUE NOT NULL,
            email TEXT DEFAULT NULL,
            password TEXT NOT NULL,
            connected_cloud TEXT DEFAULT NULL,
            joined_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            last_login TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )''')
        pg_cur.execute('''CREATE TABLE IF NOT EXISTS devices (
            id SERIAL PRIMARY KEY,
            user_id INTEGER DEFAULT NULL,
            username TEXT NOT NULL,
            device_name TEXT NOT NULL,
            device_type TEXT DEFAULT 'Desktop',
            device_identifier TEXT UNIQUE NOT NULL,
            storage_root TEXT NOT NULL,
            ip_address TEXT DEFAULT '127.0.0.1',
            port INTEGER DEFAULT 5001,
            status TEXT DEFAULT 'OFFLINE',
            last_seen TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            last_seen_ts DOUBLE PRECISION DEFAULT 0,
            reported_drives TEXT DEFAULT '[]',
            public_key TEXT DEFAULT NULL,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )''')
        pg_cur.execute('''CREATE TABLE IF NOT EXISTS files (
            id SERIAL PRIMARY KEY,
            cloud_name TEXT DEFAULT 'MyCloud',
            owner_id INTEGER DEFAULT NULL,
            uploaded_by TEXT NOT NULL,
            device_id TEXT DEFAULT NULL,
            parent_id INTEGER DEFAULT NULL,
            filename TEXT NOT NULL,
            original_name TEXT NOT NULL,
            relative_path TEXT DEFAULT '',
            size INTEGER NOT NULL,
            file_type TEXT NOT NULL,
            hash TEXT DEFAULT '',
            uploaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            modified_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )''')
        pg_conn.commit()

        # 1. SYNC ADMINS
        pg_cur.execute("SELECT username, password FROM admins")
        pg_admins = {row['username']: row['password'] for row in pg_cur.fetchall()}
        sl_cur.execute("SELECT username, password FROM admins")
        sl_admins = {row['username']: row['password'] for row in sl_cur.fetchall()}

        for username, password in sl_admins.items():
            if username not in pg_admins:
                pg_cur.execute("INSERT INTO admins (username, password) VALUES (%s, %s)", (username, password))
        for username, password in pg_admins.items():
            if username not in sl_admins:
                sl_cur.execute("INSERT INTO admins (username, password) VALUES (?, ?)", (username, password))

        # 2. SYNC CLOUDS
        pg_cur.execute("SELECT name, password, storage_path, limit_gb, created_at, admin_owner FROM clouds")
        pg_clouds = {row['name']: row for row in pg_cur.fetchall()}
        sl_cur.execute("SELECT name, password, storage_path, limit_gb, created_at, admin_owner FROM clouds")
        sl_clouds = {row['name']: row for row in sl_cur.fetchall()}

        for name, row in sl_clouds.items():
            if name not in pg_clouds:
                pg_cur.execute(
                    "INSERT INTO clouds (name, password, storage_path, limit_gb, created_at, admin_owner) VALUES (%s, %s, %s, %s, %s, %s)",
                    (name, row['password'], row['storage_path'], row['limit_gb'], row['created_at'], row['admin_owner'])
                )
        for name, row in pg_clouds.items():
            if name not in sl_clouds:
                sl_cur.execute(
                    "INSERT INTO clouds (name, password, storage_path, limit_gb, created_at, admin_owner) VALUES (?, ?, ?, ?, ?, ?)",
                    (row['name'], row['password'], row['storage_path'], row['limit_gb'], row['created_at'], row['admin_owner'])
                )

        # 3. SYNC USERS
        pg_cur.execute("SELECT username, password, email, connected_cloud, joined_at FROM users")
        pg_users = {row['username']: row for row in pg_cur.fetchall()}
        sl_cur.execute("SELECT username, password, email, connected_cloud, joined_at FROM users")
        sl_users = {row['username']: row for row in sl_cur.fetchall()}

        for username, row in sl_users.items():
            if username not in pg_users:
                pg_cur.execute(
                    "INSERT INTO users (username, password, email, connected_cloud, joined_at) VALUES (%s, %s, %s, %s, %s)",
                    (username, row['password'], row['email'], row['connected_cloud'], row['joined_at'])
                )
        for username, row in pg_users.items():
            if username not in sl_users:
                sl_cur.execute(
                    "INSERT INTO users (username, password, email, connected_cloud, joined_at) VALUES (?, ?, ?, ?, ?)",
                    (row['username'], row['password'], row.get('email'), row['connected_cloud'], row['joined_at'])
                )

        pg_conn.commit()
        sl_conn.commit()
        print("Database sync completed successfully: Neon <-> Local SQLite.")
    except Exception as e:
        print(f"Database sync failed: {e}")
        if pg_conn:
            pg_conn.rollback()
        if sl_conn:
            sl_conn.rollback()
    finally:
        is_syncing = False
        if pg_conn:
            pg_conn.close()
        if sl_conn:
            sl_conn.close()


def get_db():
    global DB_POOL, USE_SQLITE, last_reconnect_attempt
    now = time.time()

    if os.getenv("MYCLOUD_TEST_SQLITE") == "1":
        conn = sqlite3.connect(DB_PATH)
        conn.row_factory = _dict_row_factory
        return SQLiteWrapper(conn)

    if USE_SQLITE and not IS_CLOUD_HOST:
        if now - last_reconnect_attempt > 30:
            last_reconnect_attempt = now
            print("Attempting to reconnect to PostgreSQL (Neon) database...")
            try:
                db_url = get_database_url()
                if not db_url:
                    raise RuntimeError("DATABASE_URL is not configured")
                test_conn = psycopg2.connect(db_url, connect_timeout=3)
                test_conn.close()
                print("Reconnection successful! Switching back to PostgreSQL.")
                USE_SQLITE = False
                trigger_db_sync()
            except Exception as e:
                print(f"Reconnection failed: {e}. Remaining in SQLite fallback mode.")

    if USE_SQLITE and not IS_CLOUD_HOST:
        conn = sqlite3.connect(DB_PATH)
        conn.row_factory = _dict_row_factory
        return SQLiteWrapper(conn)

    try:
        db_url = get_database_url()
        if not db_url:
            raise RuntimeError("DATABASE_URL is not configured")
        if DB_POOL is None:
            DB_POOL = ThreadedConnectionPool(
                minconn=1,
                maxconn=5 if IS_CLOUD_HOST else 10,
                dsn=db_url,
                cursor_factory=psycopg2.extras.RealDictCursor,
                connect_timeout=5
            )

        conn = None
        for _ in range(3):
            try:
                conn = DB_POOL.getconn()
                conn.autocommit = True
                with conn.cursor() as cur:
                    cur.execute("SELECT 1")
                return PostgresWrapper(conn)
            except psycopg2.OperationalError:
                if conn:
                    DB_POOL.putconn(conn, close=True)
                    conn = None

        raise Exception("OperationalError: failed to connect to PG pool")
    except Exception as e:
        if IS_CLOUD_HOST:
            raise RuntimeError(f"PostgreSQL database connection failed in cloud runtime: {e}")
        if not USE_SQLITE:
            print(f"Warning: PG Database connection failed: {e}. Falling back to local SQLite database at {DB_PATH}")
            USE_SQLITE = True
            last_reconnect_attempt = now
        conn = sqlite3.connect(DB_PATH)
        conn.row_factory = _dict_row_factory
        return SQLiteWrapper(conn)


def get_migration_db():
    """Uses direct DATABASE_URL_UNPOOLED for DDL/migrations per Neon best practices."""
    if os.getenv("MYCLOUD_TEST_SQLITE") == "1" or USE_SQLITE:
        return get_db()
    direct_url = get_direct_database_url()
    if direct_url:
        try:
            conn = psycopg2.connect(
                direct_url,
                cursor_factory=psycopg2.extras.RealDictCursor,
                connect_timeout=5
            )
            conn.autocommit = True
            return PostgresWrapper(conn, pooled=False)
        except Exception as e:
            if IS_CLOUD_HOST:
                raise RuntimeError(f"Direct migration DB connection failed: {e}")
    return get_db()


def init_db():
    conn = get_migration_db()
    c = conn.cursor()

    c.execute('''CREATE TABLE IF NOT EXISTS admins (
        id SERIAL PRIMARY KEY,
        username TEXT UNIQUE NOT NULL,
        password TEXT NOT NULL
    )''')

    c.execute('''CREATE TABLE IF NOT EXISTS clouds (
        id SERIAL PRIMARY KEY,
        name TEXT UNIQUE NOT NULL,
        password TEXT NOT NULL,
        storage_path TEXT NOT NULL,
        limit_gb INTEGER DEFAULT 100,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        admin_owner TEXT DEFAULT 'admin',
        node_id TEXT DEFAULT NULL,
        status TEXT DEFAULT 'OFFLINE',
        last_seen_ts DOUBLE PRECISION DEFAULT 0,
        tunnel_url TEXT DEFAULT NULL
    )''')

    c.execute('''CREATE TABLE IF NOT EXISTS users (
        id SERIAL PRIMARY KEY,
        username TEXT UNIQUE NOT NULL,
        email TEXT DEFAULT NULL,
        password TEXT NOT NULL,
        connected_cloud TEXT DEFAULT NULL,
        joined_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        last_login TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    )''')

    c.execute('''CREATE TABLE IF NOT EXISTS devices (
        id SERIAL PRIMARY KEY,
        user_id INTEGER DEFAULT NULL,
        username TEXT NOT NULL,
        device_name TEXT NOT NULL,
        device_type TEXT DEFAULT 'Desktop',
        device_identifier TEXT UNIQUE NOT NULL,
        storage_root TEXT NOT NULL,
        ip_address TEXT DEFAULT '127.0.0.1',
        port INTEGER DEFAULT 5001,
        status TEXT DEFAULT 'OFFLINE',
        last_seen TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        last_seen_ts DOUBLE PRECISION DEFAULT 0,
        reported_drives TEXT DEFAULT '[]',
        public_key TEXT DEFAULT NULL,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    )''')

    c.execute('''CREATE TABLE IF NOT EXISTS nodes (
        id SERIAL PRIMARY KEY,
        node_id TEXT UNIQUE NOT NULL,
        owner_type TEXT DEFAULT 'admin',
        owner_username TEXT NOT NULL,
        node_name TEXT NOT NULL,
        platform TEXT DEFAULT '',
        reported_drives TEXT DEFAULT '[]',
        active_clouds TEXT DEFAULT '[]',
        status TEXT DEFAULT 'OFFLINE',
        last_seen_ts DOUBLE PRECISION DEFAULT 0,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    )''')

    c.execute('''CREATE TABLE IF NOT EXISTS files (
        id SERIAL PRIMARY KEY,
        cloud_name TEXT DEFAULT 'MyCloud',
        owner_id INTEGER DEFAULT NULL,
        uploaded_by TEXT NOT NULL,
        device_id TEXT DEFAULT NULL,
        parent_id INTEGER DEFAULT NULL,
        filename TEXT NOT NULL,
        original_name TEXT NOT NULL,
        relative_path TEXT DEFAULT '',
        size INTEGER NOT NULL,
        file_type TEXT NOT NULL,
        hash TEXT DEFAULT '',
        uploaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        modified_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    )''')

    c.execute('''CREATE TABLE IF NOT EXISTS shares (
        id SERIAL PRIMARY KEY,
        file_id INTEGER NOT NULL,
        owner_username TEXT NOT NULL,
        shared_with_username TEXT NOT NULL,
        permission TEXT DEFAULT 'READ',
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        expires_at TIMESTAMP DEFAULT NULL
    )''')

    c.execute('''CREATE TABLE IF NOT EXISTS transfer_jobs (
        job_id TEXT PRIMARY KEY,
        job_type TEXT NOT NULL,
        target_node_id TEXT DEFAULT NULL,
        cloud_name TEXT DEFAULT NULL,
        device_id TEXT DEFAULT NULL,
        username TEXT NOT NULL,
        file_id INTEGER DEFAULT NULL,
        storage_root TEXT DEFAULT '',
        relative_path TEXT DEFAULT '',
        original_name TEXT DEFAULT '',
        total_size INTEGER DEFAULT 0,
        total_chunks INTEGER DEFAULT 0,
        uploaded_chunks INTEGER DEFAULT 0,
        file_hash TEXT DEFAULT '',
        status TEXT DEFAULT 'PENDING',
        error_message TEXT DEFAULT NULL,
        created_at_ts DOUBLE PRECISION DEFAULT 0,
        updated_at_ts DOUBLE PRECISION DEFAULT 0
    )''')

    c.execute('''CREATE TABLE IF NOT EXISTS transfer_chunks (
        id SERIAL PRIMARY KEY,
        job_id TEXT NOT NULL,
        chunk_index INTEGER NOT NULL,
        chunk_data BYTEA NOT NULL
    )''')

    try:
        c.execute("CREATE UNIQUE INDEX IF NOT EXISTS idx_transfer_chunks_job_idx ON transfer_chunks(job_id, chunk_index)")
        conn.commit()
    except Exception:
        conn.rollback()

    migrations = [
        ("users", "email TEXT DEFAULT NULL"),
        ("users", "last_login TIMESTAMP DEFAULT CURRENT_TIMESTAMP"),
        ("clouds", "admin_owner TEXT DEFAULT 'admin'"),
        ("clouds", "node_id TEXT DEFAULT NULL"),
        ("clouds", "status TEXT DEFAULT 'OFFLINE'"),
        ("clouds", "last_seen_ts DOUBLE PRECISION DEFAULT 0"),
        ("clouds", "tunnel_url TEXT DEFAULT NULL"),
        ("devices", "last_seen_ts DOUBLE PRECISION DEFAULT 0"),
        ("devices", "reported_drives TEXT DEFAULT '[]'"),
        ("files", "device_id TEXT DEFAULT NULL"),
        ("files", "hash TEXT DEFAULT ''"),
        ("files", "relative_path TEXT DEFAULT ''"),
        ("files", "modified_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP"),
    ]
    for table, col_sql in migrations:
        try:
            c.execute(f"ALTER TABLE {table} ADD COLUMN {col_sql}")
            conn.commit()
        except Exception:
            conn.rollback()

    conn.commit()
    conn.close()


def ensure_db_initialized():
    global _db_initialized
    if _db_initialized:
        return
    with _db_init_lock:
        if not _db_initialized:
            init_db()
            _db_initialized = True


@app.before_request
def before_request_init():
    if request.endpoint == 'static':
        return
    ensure_db_initialized()


# ─────────────────────────────────────────
# AUTH / NODE TOKEN & PATH HELPERS
# ─────────────────────────────────────────
p2p_signals_store = {}


def hash_pass(password):
    return hashlib.sha256(password.encode('utf-8')).hexdigest()


def get_file_type(filename):
    ext = filename.rsplit('.', 1)[-1].lower() if '.' in filename else ''
    if ext in ['jpg', 'jpeg', 'png', 'gif', 'webp', 'svg', 'bmp']:
        return 'image'
    if ext in ['mp4', 'mov', 'webm', 'mkv', 'avi', 'm4v', '3gp']:
        return 'video'
    if ext in ['pdf', 'doc', 'docx', 'txt', 'ppt', 'pptx', 'xls', 'xlsx', 'csv']:
        return 'doc'
    return 'other'


def sign_node_token(owner_type, username, node_id):
    exp = int(time.time()) + 30 * 86400  # 30 days
    payload = f"{owner_type}:{username}:{node_id}:{exp}"
    sig = hmac.new(app.secret_key.encode('utf-8'), payload.encode('utf-8'), hashlib.sha256).hexdigest()
    return f"{payload}:{sig}"


def verify_node_token(token):
    if not token:
        return None
    parts = token.split(':')
    if len(parts) != 5:
        return None
    owner_type, username, node_id, exp_str, sig = parts
    try:
        if int(exp_str) < int(time.time()):
            return None
    except ValueError:
        return None
    payload = f"{owner_type}:{username}:{node_id}:{exp_str}"
    expected = hmac.new(app.secret_key.encode('utf-8'), payload.encode('utf-8'), hashlib.sha256).hexdigest()
    if not hmac.compare_digest(sig, expected):
        return None
    return {
        'owner_type': owner_type,
        'username': username,
        'node_id': node_id
    }


def get_node_auth():
    auth_header = request.headers.get('Authorization', '')
    if auth_header.startswith('Bearer '):
        token = auth_header[7:].strip()
        return verify_node_token(token)
    return None


def resolve_safe_node_path(storage_root, relative_path):
    """
    Strict path traversal protection: resolves relative_path under storage_root.
    """
    if not storage_root or relative_path is None:
        return None
    abs_root = os.path.abspath(os.path.expanduser(storage_root))
    clean_rel = str(relative_path).lstrip('/\\')
    target = os.path.abspath(os.path.join(abs_root, clean_rel))
    try:
        if os.path.commonpath([abs_root, target]) == abs_root:
            return target
    except Exception:
        pass
    return None


def _format_free_space(path):
    try:
        probe = path if os.path.exists(path) else os.path.dirname(path)
        if probe and os.path.exists(probe):
            free_gb = shutil.disk_usage(probe).free / (1024 ** 3)
            return f"{free_gb:.1f} GB free"
    except Exception:
        pass
    return ""


def list_usb_drives():
    if IS_CLOUD_HOST:
        return []
    drives = []
    seen = set()

    def _add_drive(path, label):
        norm = os.path.abspath(os.path.expanduser(path))
        if norm in seen:
            return
        seen.add(norm)
        free_txt = _format_free_space(norm)
        full_label = f"{label} · {free_txt}" if free_txt else label
        drives.append({'path': norm, 'name': full_label})

    system = sys.platform
    if system == 'win32':
        import string
        from ctypes import windll
        bitmask = windll.kernel32.GetLogicalDrives()
        for letter in string.ascii_uppercase:
            if bitmask & 1:
                drive_path = f"{letter}:\\"
                drive_type = windll.kernel32.GetDriveTypeW(drive_path)
                if drive_type in [2, 3]:
                    if letter == 'C':
                        c_folder = os.path.join(drive_path, 'MyCloudStorage')
                        try:
                            os.makedirs(c_folder, exist_ok=True)
                        except Exception:
                            pass
                        _add_drive(c_folder, "Internal Disk (C:\\MyCloudStorage)")
                    else:
                        try:
                            label_buf = bytearray(260)
                            windll.kernel32.GetVolumeInformationW(
                                drive_path, label_buf, len(label_buf), None, None, None, None, 0
                            )
                            label = label_buf.decode('utf-16').strip('\x00')
                            kind = "Internal/Fixed" if drive_type == 3 else "USB/Removable"
                            name = f"{label} ({drive_path} · {kind})" if label else f"Drive ({drive_path} · {kind})"
                        except Exception:
                            name = f"Drive ({drive_path})"
                        _add_drive(drive_path, name)
            bitmask >>= 1
    elif system == 'darwin':
        if os.path.exists('/Volumes'):
            for item in os.listdir('/Volumes'):
                path = os.path.join('/Volumes', item)
                if os.path.isdir(path) and not os.path.islink(path) and not item.startswith('.'):
                    if item.lower() not in ['macintosh hd', 'preboot', 'recovery', 'vm']:
                        _add_drive(path, f"{item} (USB/External)")
    else:
        try:
            username = getpass.getuser()
        except Exception:
            username = 'root'
        paths_to_check = [f'/media/{username}', '/media', f'/run/media/{username}']
        for base_path in paths_to_check:
            if os.path.exists(base_path):
                try:
                    for item in os.listdir(base_path):
                        path = os.path.join(base_path, item)
                        if os.path.isdir(path) and not item.startswith('.'):
                            _add_drive(path, f"{item} (USB/Removable)")
                except Exception:
                    pass

    # Always offer Internal Disk storage folders on every OS
    internal_home = os.path.expanduser('~/MyCloudClouds')
    try:
        os.makedirs(internal_home, exist_ok=True)
    except Exception:
        pass
    if is_local_path_writable(internal_home):
        _add_drive(internal_home, f"Internal Disk ({internal_home})")

    internal_docs = os.path.expanduser('~/Documents/MyCloud')
    if os.path.exists(os.path.expanduser('~/Documents')) and is_local_path_writable(internal_docs):
        _add_drive(internal_docs, f"Internal Disk — Documents ({internal_docs})")

    return drives


def is_local_path_writable(storage_path):
    if IS_CLOUD_HOST or not storage_path:
        return False
    if os.path.exists(storage_path):
        return os.access(storage_path, os.W_OK)
    parent = os.path.dirname(storage_path)
    if parent and os.path.exists(parent):
        return os.access(parent, os.W_OK)
    return False


def is_cloud_online_record(cloud_row):
    """
    A cloud is ONLINE if:
    1. Its pendrive storage_path is physically mounted & writable on this host (local mode), OR
    2. An active pendrive agent has heartbeated for this cloud within NODE_HEARTBEAT_TTL seconds.
    """
    if not cloud_row:
        return False
    cloud = dict(cloud_row)
    storage_path = cloud.get('storage_path')
    if not IS_CLOUD_HOST and storage_path and os.path.exists(storage_path) and os.access(storage_path, os.W_OK):
        return True
    last_seen_ts = float(cloud.get('last_seen_ts') or 0)
    if cloud.get('status') == 'ONLINE' and (time.time() - last_seen_ts) < NODE_HEARTBEAT_TTL:
        return True
    return False


def check_and_get_device_status(conn, device_id_or_name, username=None):
    dev = None
    if device_id_or_name:
        dev = conn.execute(
            "SELECT * FROM devices WHERE device_identifier=? OR (username=? AND device_name=?)",
            (device_id_or_name, username, device_id_or_name)
        ).fetchone()

    if not dev and username:
        dev = conn.execute(
            "SELECT * FROM devices WHERE username=? ORDER BY last_seen_ts DESC, last_seen DESC LIMIT 1",
            (username,)
        ).fetchone()

    if not dev:
        if not IS_CLOUD_HOST:
            config = load_config() or {}
            default_path = config.get('storage_path') or os.path.expanduser('~/MyCloudStorage')
            if os.path.exists(default_path):
                return {
                    'device_name': 'Local PC Node',
                    'device_type': 'Desktop',
                    'device_identifier': 'DEV-LOCAL',
                    'storage_root': default_path,
                    'status': 'ONLINE'
                }, True
        return None, False

    dev_dict = dict(dev)
    is_online = False

    if not IS_CLOUD_HOST and dev_dict.get('storage_root') and os.path.exists(dev_dict['storage_root']) and os.access(dev_dict['storage_root'], os.R_OK):
        is_online = True
    else:
        last_seen_ts = float(dev_dict.get('last_seen_ts') or 0)
        if last_seen_ts > 0 and (time.time() - last_seen_ts) < NODE_HEARTBEAT_TTL:
            is_online = True

    status_str = 'ONLINE' if is_online else 'OFFLINE'
    dev_dict['status'] = status_str

    if dev_dict.get('id') and dev['status'] != status_str:
        try:
            conn.execute("UPDATE devices SET status=? WHERE id=?", (status_str, dev['id']))
            conn.commit()
        except Exception:
            pass

    return dev_dict, is_online


class StorageNodeAbstraction:
    @staticmethod
    def register(username, device_name, device_type, storage_root, ip_address='127.0.0.1', port=5001, public_key=None):
        conn = get_db()
        device_identifier = f"DEV-{secrets.token_hex(4).upper()}"
        user = conn.execute("SELECT id FROM users WHERE username=?", (username,)).fetchone()
        user_id = user['id'] if user else None
        now_ts = time.time()

        existing = conn.execute(
            "SELECT device_identifier FROM devices WHERE username=? AND device_name=?",
            (username, device_name)
        ).fetchone()
        if existing:
            device_identifier = existing['device_identifier']
            conn.execute('''
                UPDATE devices SET storage_root=?, ip_address=?, port=?, status='ONLINE', last_seen=CURRENT_TIMESTAMP, last_seen_ts=?, device_type=?
                WHERE device_identifier=?
            ''', (storage_root, ip_address, port, now_ts, device_type, device_identifier))
        else:
            conn.execute('''
                INSERT INTO devices (user_id, username, device_name, device_type, device_identifier, storage_root, ip_address, port, status, last_seen, last_seen_ts, public_key)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'ONLINE', CURRENT_TIMESTAMP, ?, ?)
            ''', (user_id, username, device_name, device_type or 'Desktop', device_identifier, storage_root, ip_address, port, now_ts, public_key))
        conn.commit()
        conn.close()
        return device_identifier

    @staticmethod
    def heartbeat(device_identifier, ip_address=None, port=None, reported_drives=None):
        conn = get_db()
        dev = conn.execute("SELECT * FROM devices WHERE device_identifier=?", (device_identifier,)).fetchone()
        if not dev:
            conn.close()
            return False
        now_ts = time.time()
        drives_json = json.dumps(reported_drives) if reported_drives is not None else dev.get('reported_drives', '[]')
        if ip_address and port:
            conn.execute(
                "UPDATE devices SET status='ONLINE', last_seen=CURRENT_TIMESTAMP, last_seen_ts=?, ip_address=?, port=?, reported_drives=? WHERE device_identifier=?",
                (now_ts, ip_address, port, drives_json, device_identifier)
            )
        else:
            conn.execute(
                "UPDATE devices SET status='ONLINE', last_seen=CURRENT_TIMESTAMP, last_seen_ts=?, reported_drives=? WHERE device_identifier=?",
                (now_ts, drives_json, device_identifier)
            )
        conn.commit()
        conn.close()
        return True

    @staticmethod
    def sync_metadata(device_identifier, username, files_list, cloud_name='MyCloud'):
        conn = get_db()
        synced_count = 0
        for fitem in files_list:
            rel_path = fitem.get('relative_path') or fitem.get('name')
            name = fitem.get('name') or os.path.basename(rel_path)
            size = int(fitem.get('size', 0))
            fhash = fitem.get('hash', '')
            ftype = fitem.get('mime_type') or get_file_type(name)

            existing = conn.execute(
                "SELECT id FROM files WHERE uploaded_by=? AND device_id=? AND relative_path=?",
                (username, device_identifier, rel_path)
            ).fetchone()

            if existing:
                conn.execute(
                    "UPDATE files SET size=?, hash=?, file_type=?, modified_at=CURRENT_TIMESTAMP WHERE id=?",
                    (size, fhash, ftype, existing['id'])
                )
            else:
                conn.execute('''
                    INSERT INTO files (cloud_name, uploaded_by, device_id, filename, original_name, relative_path, size, file_type, hash)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ''', (cloud_name, username, device_identifier, rel_path, name, rel_path, size, ftype, fhash))
            synced_count += 1
        conn.commit()
        conn.close()
        return synced_count


def cleanup_expired_transfers(conn):
    cutoff = time.time() - JOB_EXPIRE_SECONDS
    try:
        stale = conn.execute("SELECT job_id FROM transfer_jobs WHERE updated_at_ts < ?", (cutoff,)).fetchall()
        for row in stale:
            _purge_relay_job(conn, row['job_id'])
        conn.execute("DELETE FROM transfer_jobs WHERE updated_at_ts < ?", (cutoff,))
        conn.commit()
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass


def get_cloud_storage_path(conn, cloud_name):
    cloud = conn.execute("SELECT storage_path FROM clouds WHERE name=?", (cloud_name,)).fetchone()
    return cloud['storage_path'] if cloud else None


def resolve_file_target(conn, file_row):
    """
    Returns (target_type, target_info, is_online, storage_root, node_id).
    target_type is 'cloud' or 'device'.
    """
    f = dict(file_row)
    cloud_name = f.get('cloud_name')
    if cloud_name and cloud_name != 'MyCloud':
        cloud = conn.execute("SELECT * FROM clouds WHERE name=?", (cloud_name,)).fetchone()
        if cloud:
            online = is_cloud_online_record(cloud)
            return 'cloud', dict(cloud), online, cloud['storage_path'], cloud.get('node_id')

    dev_info, is_online = check_and_get_device_status(conn, f.get('device_id'), f.get('uploaded_by'))
    if dev_info:
        return 'device', dev_info, is_online, dev_info.get('storage_root', ''), dev_info.get('device_identifier')
    return 'none', None, False, '', None


def resolve_file_local_disk_path(file_row, storage_root):
    if IS_CLOUD_HOST or not storage_root:
        return None
    f = dict(file_row)
    rel_path = f.get('relative_path') or f.get('filename')
    candidates = []
    if rel_path:
        candidates.append(resolve_safe_node_path(storage_root, rel_path))
    if f.get('uploaded_by') and f.get('filename'):
        candidates.append(resolve_safe_node_path(storage_root, os.path.join(secure_filename(f['uploaded_by']), f['filename'])))
    if f.get('filename'):
        candidates.append(resolve_safe_node_path(storage_root, f['filename']))
    for p in candidates:
        if p and os.path.exists(p):
            return p
    return None


def wait_for_download_job(job_id, timeout=22.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        conn = get_db()
        job = conn.execute("SELECT status, total_chunks, error_message FROM transfer_jobs WHERE job_id=?", (job_id,)).fetchone()
        if not job:
            conn.close()
            return None, "Transfer job disappeared"
        if job['status'] == 'READY':
            total_chunks = max(1, int(job.get('total_chunks') or 1))
            buf = bytearray()
            for idx in range(total_chunks):
                chunk = _read_relay_chunk(conn, job_id, idx, delete=True)
                if chunk is not None:
                    buf.extend(chunk)
            _purge_relay_job(conn, job_id)
            conn.execute("UPDATE transfer_jobs SET status='COMPLETED', updated_at_ts=? WHERE job_id=?", (time.time(), job_id))
            conn.commit()
            conn.close()
            return bytes(buf), None
        if job['status'] == 'FAILED':
            err = job.get('error_message') or 'Node failed to read file'
            _purge_relay_job(conn, job_id)
            conn.commit()
            conn.close()
            return None, err
        conn.close()
        _STATUS_WAKE_EVENT.wait(timeout=0.15)
        _STATUS_WAKE_EVENT.clear()
    return None, "Timed out waiting for pendrive agent to stream file"


# ─────────────────────────────────────────
# HEALTH & FRONTEND ROUTES
# ─────────────────────────────────────────
@app.route('/api/ping')
def ping():
    return jsonify({'status': 'ok', 'cloud_host': IS_CLOUD_HOST, 'vercel': IS_VERCEL, 'render': IS_RENDER, 'mode': 'central-hub' if IS_CLOUD_HOST else 'local-or-hub'})


@app.route('/')
@app.route('/landingpage')
@app.route('/landing')
def landing_page():
    return render_template('landingpage.html')


@app.route('/dashboard')
def index():
    return render_template('index.html')


@app.route('/download')
def download_portal():
    return render_template('download.html')


@app.route('/setup')
def setup_wizard():
    return render_template('setup.html')


# ─────────────────────────────────────────
# ADMIN ROUTES
# ─────────────────────────────────────────
@app.route('/api/auth/session', methods=['GET'])
def auth_session_status():
    admin_name = session.get('admin')
    user_name = session.get('user')
    valid_admin = None
    valid_user = None
    connected_cloud = None
    try:
        conn = get_db()
        if admin_name:
            row = conn.execute("SELECT username FROM admins WHERE username=?", (admin_name,)).fetchone()
            if row:
                valid_admin = row['username']
                session.permanent = True
            else:
                session.pop('admin', None)
        if user_name:
            row = conn.execute("SELECT username, connected_cloud FROM users WHERE username=?", (user_name,)).fetchone()
            if row:
                valid_user = row['username']
                connected_cloud = row['connected_cloud']
                session.permanent = True
            else:
                session.pop('user', None)
                session.pop('cloud', None)
        conn.close()
    except Exception:
        valid_admin = admin_name
        valid_user = user_name
    return jsonify({
        'authenticated': bool(valid_admin or valid_user),
        'admin': valid_admin,
        'user': valid_user,
        'connected_cloud': connected_cloud,
        'auth_token': _sign_web_session_token(valid_admin, valid_user),
    })


@app.route('/api/admin/login', methods=['POST'])
def admin_login():
    data = request.json or {}
    conn = get_db()
    admin = conn.execute(
        "SELECT * FROM admins WHERE username=? AND password=?",
        (data.get('username', '').strip(), hash_pass(data.get('password', '')))
    ).fetchone()
    conn.close()
    if admin:
        session.permanent = True
        session['admin'] = admin['username']
        return jsonify({
            'success': True,
            'username': admin['username'],
            'auth_token': _sign_web_session_token(session.get('admin'), session.get('user'))
        })
    return jsonify({'success': False, 'message': 'Wrong credentials'}), 401


@app.route('/api/admin/register', methods=['POST'])
def admin_register():
    data = request.json or {}
    username = data.get('username', '').strip()
    password = data.get('password', '')
    if not username or not password:
        return jsonify({'success': False, 'message': 'All fields required'}), 400
    conn = get_db()
    try:
        conn.execute(
            "INSERT INTO admins (username, password) VALUES (?, ?)",
            (username, hash_pass(password))
        )
        conn.commit()
    except (IntegrityError, sqlite3.IntegrityError):
        conn.rollback()
        conn.close()
        return jsonify({'success': False, 'message': 'Admin username already taken'}), 400
    conn.close()
    session.permanent = True
    session['admin'] = username
    return jsonify({
        'success': True,
        'username': username,
        'auth_token': _sign_web_session_token(session.get('admin'), session.get('user'))
    })


@app.route('/api/admin/logout', methods=['POST'])
def admin_logout():
    session.pop('admin', None)
    return jsonify({
        'success': True,
        'auth_token': _sign_web_session_token(session.get('admin'), session.get('user'))
    })


@app.route('/api/admin/usb-drives', methods=['GET'])
def get_usb_drives():
    if 'admin' not in session:
        return jsonify({'error': 'Unauthorized'}), 401
    try:
        drives = list_usb_drives()
        seen_paths = {d['path'] for d in drives}

        # Also merge USB drives reported by active online pendrive agents for this admin
        conn = get_db()
        cutoff = time.time() - NODE_HEARTBEAT_TTL
        nodes = conn.execute(
            "SELECT node_name, reported_drives, last_seen_ts FROM nodes WHERE owner_type='admin' AND owner_username=? AND last_seen_ts > ?",
            (session['admin'], cutoff)
        ).fetchall()
        conn.close()
        for n in nodes:
            try:
                reported = json.loads(n['reported_drives'] or '[]')
                for rd in reported:
                    p = rd.get('path')
                    if p and p not in seen_paths:
                        seen_paths.add(p)
                        drives.append({
                            'path': p,
                            'name': f"{rd.get('name', p)} [via {n['node_name']}]"
                        })
            except Exception:
                pass

        return jsonify(drives)
    except Exception as e:
        return jsonify({'error': str(e)}), 500


@app.route('/api/admin/nodes', methods=['GET'])
def get_admin_nodes():
    if 'admin' not in session:
        return jsonify({'error': 'Unauthorized'}), 401
    conn = get_db()
    rows = conn.execute(
        "SELECT node_id, node_name, platform, reported_drives, active_clouds, status, last_seen_ts FROM nodes WHERE owner_type='admin' AND owner_username=? ORDER BY last_seen_ts DESC",
        (session['admin'],)
    ).fetchall()
    conn.close()
    now = time.time()
    result = []
    for r in rows:
        d = dict(r)
        is_online = (now - float(d.get('last_seen_ts') or 0)) < NODE_HEARTBEAT_TTL
        d['status'] = 'ONLINE' if is_online else 'OFFLINE'
        try:
            d['active_clouds'] = json.loads(d.get('active_clouds') or '[]')
        except Exception:
            d['active_clouds'] = []
        try:
            d['reported_drives'] = json.loads(d.get('reported_drives') or '[]')
        except Exception:
            d['reported_drives'] = []
        result.append(d)
    return jsonify(result)


@app.route('/api/admin/clouds', methods=['GET'])
def get_clouds():
    if 'admin' not in session:
        return jsonify({'error': 'Unauthorized'}), 401
    conn = get_db()
    clouds = conn.execute("SELECT * FROM clouds WHERE admin_owner=? ORDER BY created_at DESC", (session['admin'],)).fetchall()
    result = []
    for c in clouds:
        files = conn.execute("SELECT COUNT(*) AS count, SUM(size) AS sum FROM files WHERE cloud_name=?", (c['name'],)).fetchone()
        online = is_cloud_online_record(c)
        result.append({
            'name': c['name'],
            'storage_path': c['storage_path'],
            'limit_gb': c['limit_gb'],
            'created_at': c['created_at'],
            'node_id': c.get('node_id') if isinstance(c, dict) else c['node_id'],
            'file_count': files['count'] or 0,
            'total_size': files['sum'] or 0,
            'is_online': online
        })
    conn.close()
    return jsonify(result)


@app.route('/api/admin/clouds', methods=['POST'])
def create_cloud():
    if 'admin' not in session:
        return jsonify({'error': 'Unauthorized'}), 401
    data = request.json or {}
    name = data.get('name', '').strip()
    password = data.get('password', '')
    raw_path = data.get('storage_path', '').strip()
    limit = int(data.get('limit_gb', 100))

    if not name or not password or not raw_path or raw_path == 'Distributed Pendrive Nodes':
        return jsonify({'success': False, 'message': 'All fields required'}), 400

    path = os.path.expanduser(raw_path) if not IS_CLOUD_HOST else raw_path
    folder_name = name.replace(' ', '_')
    full_path = os.path.join(path, folder_name) if '\\' not in path else path.rstrip('\\') + '\\' + folder_name
    local_ok = not IS_CLOUD_HOST and is_local_path_writable(path)

    conn = get_db()
    node_id = None
    now_ts = time.time()

    if local_ok:
        try:
            os.makedirs(full_path, exist_ok=True)
            node_id = get_or_create_local_node_id()
        except Exception as e:
            conn.close()
            return jsonify({'success': False, 'message': f'Cannot create folder at path: {str(e)}'}), 400
    else:
        # Remote creation via admin's active pendrive node
        cutoff = now_ts - NODE_HEARTBEAT_TTL
        active_node = conn.execute(
            "SELECT node_id FROM nodes WHERE owner_type='admin' AND owner_username=? AND last_seen_ts > ? ORDER BY last_seen_ts DESC LIMIT 1",
            (session['admin'], cutoff)
        ).fetchone()
        if not active_node:
            conn.close()
            return jsonify({
                'success': False,
                'message': 'No active pendrive agent found for your admin account. Start MyCloud Desktop or mycloud_node.py with your pendrive plugged in first.'
            }), 400
        node_id = active_node['node_id']

    try:
        conn.execute(
            "INSERT INTO clouds (name, password, storage_path, limit_gb, admin_owner, node_id, status, last_seen_ts) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (name, hash_pass(password), full_path, limit, session['admin'], node_id, 'ONLINE', now_ts)
        )
        conn.commit()
    except (IntegrityError, sqlite3.IntegrityError):
        conn.rollback()
        conn.close()
        return jsonify({'success': False, 'message': 'Cloud name already exists'}), 400

    # If created remotely (e.g. from Vercel browser), ask the active pendrive node to create the folder on the pendrive
    if not local_ok and node_id:
        job_id = f"JOB-{secrets.token_hex(8).upper()}"
        conn.execute('''
            INSERT INTO transfer_jobs (job_id, job_type, target_node_id, cloud_name, username, storage_root, relative_path, status, created_at_ts, updated_at_ts)
            VALUES (?, 'CREATE_CLOUD_DIR', ?, ?, ?, ?, '', 'PENDING', ?, ?)
        ''', (job_id, node_id, name, session['admin'], full_path, now_ts, now_ts))
        conn.commit()

        # Wait briefly for node confirmation (up to 8s)
        deadline = time.time() + 8.0
        confirmed = False
        while time.time() < deadline:
            j = conn.execute("SELECT status, error_message FROM transfer_jobs WHERE job_id=?", (job_id,)).fetchone()
            if j and j['status'] == 'COMPLETED':
                confirmed = True
                break
            if j and j['status'] == 'FAILED':
                err = j['error_message'] or 'Path does not exist on pendrive host'
                conn.execute("DELETE FROM clouds WHERE name=?", (name,))
                conn.commit()
                conn.close()
                return jsonify({'success': False, 'message': err}), 400
            time.sleep(0.3)
        if not confirmed:
            conn.execute("DELETE FROM clouds WHERE name=?", (name,))
            conn.commit()
            conn.close()
            return jsonify({'success': False, 'message': 'Pendrive agent did not confirm folder creation in time.'}), 504

    conn.close()
    return jsonify({'success': True, 'message': f'Cloud "{name}" created at {full_path}'})


@app.route('/api/admin/clouds/<path:name>', methods=['DELETE'])
def delete_cloud(name):
    if 'admin' not in session:
        return jsonify({'success': False, 'error': 'Unauthorized'}), 401
    conn = get_db()
    try:
        cloud = conn.execute("SELECT * FROM clouds WHERE name=? AND admin_owner=?", (name, session['admin'])).fetchone()
        if not cloud:
            conn.close()
            return jsonify({'success': False, 'error': 'Cloud not found or unauthorized'}), 404
        conn.execute("DELETE FROM shares WHERE file_id IN (SELECT id FROM files WHERE cloud_name=?)", (name,))
        conn.execute("UPDATE users SET connected_cloud=NULL WHERE connected_cloud=?", (name,))
        conn.execute("DELETE FROM files WHERE cloud_name=?", (name,))
        conn.execute("DELETE FROM clouds WHERE name=?", (name,))
        conn.commit()
        conn.close()
        return jsonify({'success': True})
    except Exception as e:
        try:
            conn.rollback()
        except Exception:
            pass
        conn.close()
        return jsonify({'success': False, 'error': str(e)}), 500


@app.route('/api/admin/users', methods=['GET'])
def get_users():
    if 'admin' not in session:
        return jsonify({'error': 'Unauthorized'}), 401
    conn = get_db()
    users = conn.execute(
        "SELECT id, username, connected_cloud, joined_at FROM users WHERE connected_cloud IS NULL OR connected_cloud IN (SELECT name FROM clouds WHERE admin_owner=?)",
        (session['admin'],)
    ).fetchall()
    conn.close()
    return jsonify([dict(u) for u in users])


@app.route('/api/admin/users/<path:username>', methods=['DELETE'])
def delete_user(username):
    if 'admin' not in session:
        return jsonify({'success': False, 'error': 'Unauthorized'}), 401
    conn = get_db()
    try:
        user = conn.execute("SELECT connected_cloud FROM users WHERE username=?", (username,)).fetchone()
        if not user:
            conn.close()
            return jsonify({'success': False, 'error': 'User not found'}), 404
        if user['connected_cloud']:
            cloud = conn.execute("SELECT admin_owner FROM clouds WHERE name=?", (user['connected_cloud'],)).fetchone()
            if cloud and cloud['admin_owner'] != session['admin']:
                conn.close()
                return jsonify({'success': False, 'error': 'Unauthorized to delete user of another admin'}), 403
        conn.execute("DELETE FROM shares WHERE owner_username=? OR shared_with_username=?", (username, username))
        conn.execute("DELETE FROM devices WHERE username=?", (username,))
        conn.execute("DELETE FROM files WHERE uploaded_by=?", (username,))
        conn.execute("DELETE FROM users WHERE username=?", (username,))
        conn.commit()
        conn.close()
        return jsonify({'success': True})
    except Exception as e:
        try:
            conn.rollback()
        except Exception:
            pass
        conn.close()
        return jsonify({'success': False, 'error': str(e)}), 500


@app.route('/api/admin/files', methods=['GET'])
def admin_get_files():
    if 'admin' not in session:
        return jsonify({'error': 'Unauthorized'}), 401
    cloud = request.args.get('cloud', '')
    conn = get_db()
    cloud_info = conn.execute("SELECT admin_owner FROM clouds WHERE name=?", (cloud,)).fetchone()
    if not cloud_info or cloud_info['admin_owner'] != session['admin']:
        conn.close()
        return jsonify({'error': 'Unauthorized'}), 401

    files = conn.execute(
        "SELECT * FROM files WHERE cloud_name=? ORDER BY uploaded_at DESC", (cloud,)
    ).fetchall()
    conn.close()
    return jsonify([dict(f) for f in files])


@app.route('/api/admin/files/<int:file_id>', methods=['DELETE'])
def admin_delete_file(file_id):
    if 'admin' not in session:
        return jsonify({'error': 'Unauthorized'}), 401
    conn = get_db()
    f = conn.execute("SELECT * FROM files WHERE id=?", (file_id,)).fetchone()
    if f:
        cloud_info = conn.execute("SELECT * FROM clouds WHERE name=?", (f['cloud_name'],)).fetchone()
        if not cloud_info or cloud_info['admin_owner'] != session['admin']:
            conn.close()
            return jsonify({'error': 'Unauthorized'}), 401

        local_path = resolve_file_local_disk_path(f, cloud_info['storage_path'])
        if local_path and os.path.exists(local_path):
            try:
                os.remove(local_path)
            except Exception:
                pass
        elif cloud_info.get('node_id'):
            now_ts = time.time()
            rel_path = f.get('relative_path') or f.get('filename')
            conn.execute('''
                INSERT INTO transfer_jobs (job_id, job_type, target_node_id, cloud_name, username, storage_root, relative_path, status, created_at_ts, updated_at_ts)
                VALUES (?, 'DELETE', ?, ?, ?, ?, ?, 'PENDING', ?, ?)
            ''', (f"JOB-{secrets.token_hex(8).upper()}", cloud_info['node_id'], f['cloud_name'], f['uploaded_by'], cloud_info['storage_path'], rel_path, now_ts, now_ts))

        conn.execute("DELETE FROM files WHERE id=?", (file_id,))
        conn.execute("DELETE FROM shares WHERE file_id=?", (file_id,))
        conn.commit()
    conn.close()
    return jsonify({'success': True})


# ─────────────────────────────────────────
# CLOUD DISCOVERY & CONNECTION ROUTES
# ─────────────────────────────────────────
@app.route('/api/clouds/search', methods=['GET'])
def search_clouds():
    q = request.args.get('q', '').strip().lower()
    conn = get_db()
    if q:
        clouds = conn.execute(
            "SELECT name, limit_gb, created_at, storage_path, status, last_seen_ts, admin_owner FROM clouds WHERE LOWER(name) LIKE ? ORDER BY last_seen_ts DESC, name ASC",
            (f'%{q}%',)
        ).fetchall()
    else:
        clouds = conn.execute(
            "SELECT name, limit_gb, created_at, storage_path, status, last_seen_ts, admin_owner FROM clouds ORDER BY last_seen_ts DESC, name ASC LIMIT 25"
        ).fetchall()

    result = []
    for c in clouds:
        files = conn.execute("SELECT COUNT(*) AS count, SUM(size) AS sum FROM files WHERE cloud_name=?", (c['name'],)).fetchone()
        online = is_cloud_online_record(c)
        result.append({
            'name': c['name'],
            'limit_gb': c['limit_gb'],
            'created_at': c['created_at'],
            'admin_owner': c.get('admin_owner', 'admin'),
            'file_count': files['count'] or 0,
            'total_size': files['sum'] or 0,
            'is_online': online
        })
    conn.close()
    return jsonify(result)


@app.route('/api/user/connect', methods=['POST'])
def connect_cloud():
    if 'user' not in session:
        return jsonify({'error': 'Unauthorized'}), 401
    data = request.json or {}
    cloud_name = data.get('cloud_name', '').strip()
    password = data.get('password', '')
    conn = get_db()
    cloud = conn.execute(
        "SELECT * FROM clouds WHERE name=? AND password=?",
        (cloud_name, hash_pass(password))
    ).fetchone()
    if not cloud:
        conn.close()
        return jsonify({'success': False, 'message': 'Wrong cloud name or password'}), 401
    conn.execute("UPDATE users SET connected_cloud=? WHERE username=?", (cloud_name, session['user']))
    conn.commit()
    conn.close()
    session['cloud'] = cloud_name
    return jsonify({'success': True, 'cloud_name': cloud_name})


@app.route('/api/user/disconnect', methods=['POST'])
def disconnect_cloud():
    if 'user' not in session:
        return jsonify({'error': 'Unauthorized'}), 401
    conn = get_db()
    conn.execute("UPDATE users SET connected_cloud=NULL WHERE username=?", (session['user'],))
    conn.commit()
    conn.close()
    session.pop('cloud', None)
    return jsonify({'success': True})


# ─────────────────────────────────────────
# USER AUTHENTICATION & PROFILE ROUTES
# ─────────────────────────────────────────
@app.route('/api/user/register', methods=['POST'])
def user_register():
    data = request.json or {}
    username = data.get('username', '').strip()
    password = data.get('password', '')
    email = data.get('email', '').strip()
    if not username or not password:
        return jsonify({'success': False, 'message': 'Username and password required'}), 400
    conn = get_db()
    try:
        conn.execute(
            "INSERT INTO users (username, password, email) VALUES (?, ?, ?)",
            (username, hash_pass(password), email or None)
        )
        conn.commit()
    except (IntegrityError, sqlite3.IntegrityError):
        conn.rollback()
        conn.close()
        return jsonify({'success': False, 'message': 'Username already taken'}), 400

    if not IS_CLOUD_HOST:
        default_storage = os.path.expanduser(f'~/MyCloudStorage/{username}')
        StorageNodeAbstraction.register(username, f"{username}'s Laptop", "MacBook" if sys.platform == "darwin" else "Desktop", default_storage)

    conn.close()
    session.permanent = True
    session['user'] = username
    return jsonify({
        'success': True,
        'username': username,
        'auth_token': _sign_web_session_token(session.get('admin'), session.get('user'))
    })


@app.route('/api/user/login', methods=['POST'])
def user_login():
    data = request.json or {}
    username = data.get('username', '').strip()
    password = data.get('password', '')
    conn = get_db()
    user = conn.execute(
        "SELECT * FROM users WHERE username=? AND password=?",
        (username, hash_pass(password))
    ).fetchone()

    if user:
        session.permanent = True
        session['user'] = username
        conn.execute("UPDATE users SET last_login=CURRENT_TIMESTAMP WHERE username=?", (username,))
        devs = conn.execute("SELECT * FROM devices WHERE username=?", (username,)).fetchall()
        if not devs and not IS_CLOUD_HOST:
            default_storage = os.path.expanduser(f'~/MyCloudStorage/{username}')
            StorageNodeAbstraction.register(username, f"{username}'s Storage Node", "Desktop", default_storage)
            devs = conn.execute("SELECT * FROM devices WHERE username=?", (username,)).fetchall()

        conn.commit()
        conn.close()
        return jsonify({
            'success': True,
            'username': username,
            'connected_cloud': user['connected_cloud'],
            'devices': [dict(d) for d in devs],
            'auth_token': _sign_web_session_token(session.get('admin'), session.get('user'))
        })
    conn.close()
    return jsonify({'success': False, 'message': 'Wrong credentials'}), 401


@app.route('/api/user/logout', methods=['POST'])
def user_logout():
    session.pop('user', None)
    session.pop('cloud', None)
    return jsonify({
        'success': True,
        'auth_token': _sign_web_session_token(session.get('admin'), session.get('user'))
    })


@app.route('/api/user/profile', methods=['GET'])
def user_profile():
    if 'user' not in session:
        return jsonify({'error': 'Unauthorized'}), 401
    conn = get_db()
    row = conn.execute("SELECT username, email, joined_at, connected_cloud FROM users WHERE username=?", (session['user'],)).fetchone()
    conn.close()
    if row:
        return jsonify({
            'ok': True,
            'username': row['username'],
            'email': row.get('email'),
            'joined_at': row['joined_at'],
            'connected_cloud': row['connected_cloud']
        })
    return jsonify({'error': 'Not found'}), 404


@app.route('/api/user/change_password', methods=['POST'])
def user_change_password():
    if 'user' not in session:
        return jsonify({'error': 'Unauthorized'}), 401
    data = request.json or {}
    new_pass = data.get('password')
    if not new_pass:
        return jsonify({'error': 'Password is required'}), 400

    conn = get_db()
    conn.execute("UPDATE users SET password=? WHERE username=?", (hash_pass(new_pass), session['user']))
    conn.commit()
    conn.close()
    return jsonify({'ok': True})


# ─────────────────────────────────────────
# USER STORAGE NODE DEVICES
# ─────────────────────────────────────────
@app.route('/api/devices', methods=['GET'])
def list_user_devices():
    username = session.get('user')
    if not username:
        return jsonify({'error': 'Unauthorized'}), 401

    conn = get_db()
    devs = conn.execute("SELECT * FROM devices WHERE username=? ORDER BY last_seen_ts DESC, last_seen DESC", (username,)).fetchall()
    result = []
    for d in devs:
        dev_dict, is_online = check_and_get_device_status(conn, d['device_identifier'], username)
        files_stat = conn.execute("SELECT COUNT(*) AS count, SUM(size) AS sum FROM files WHERE device_id=?", (d['device_identifier'],)).fetchone()
        dev_dict['file_count'] = files_stat['count'] or 0
        dev_dict['storage_used'] = files_stat['sum'] or 0
        result.append(dev_dict)
    conn.close()
    return jsonify(result)


@app.route('/api/devices', methods=['POST'])
def register_device_api():
    data = request.json or {}
    username = session.get('user') or data.get('username')
    if not username:
        return jsonify({'error': 'Unauthorized'}), 401
    device_name = data.get('device_name', '').strip() or f"{username}'s Device"
    device_type = data.get('device_type', 'Desktop')
    storage_root = data.get('storage_root', '').strip() or os.path.expanduser(f'~/MyCloudStorage/{username}')
    ip_address = data.get('ip_address', request.remote_addr or '127.0.0.1')
    port = int(data.get('port', 5001))

    device_id = StorageNodeAbstraction.register(username, device_name, device_type, storage_root, ip_address, port)
    return jsonify({'success': True, 'device_identifier': device_id, 'device_name': device_name, 'storage_root': storage_root})


@app.route('/api/devices/heartbeat', methods=['POST'])
def device_heartbeat():
    data = request.json or {}
    dev_id = data.get('device_identifier')
    if not dev_id:
        return jsonify({'error': 'Missing device_identifier'}), 400
    ip_address = data.get('ip_address', request.remote_addr)
    port = data.get('port')
    reported_drives = data.get('drives')
    success = StorageNodeAbstraction.heartbeat(dev_id, ip_address, port, reported_drives)
    if success:
        return jsonify({'status': 'ok', 'device_identifier': dev_id})
    return jsonify({'error': 'Device not registered'}), 404


@app.route('/api/devices/<int:device_id>/rename', methods=['PUT', 'POST'])
def rename_device(device_id):
    if 'user' not in session:
        return jsonify({'error': 'Unauthorized'}), 401
    data = request.json or {}
    new_name = data.get('device_name', '').strip()
    if not new_name:
        return jsonify({'error': 'Device name required'}), 400
    conn = get_db()
    conn.execute("UPDATE devices SET device_name=? WHERE id=? AND username=?", (new_name, device_id, session['user']))
    conn.commit()
    conn.close()
    return jsonify({'success': True})


@app.route('/api/devices/<int:device_id>', methods=['DELETE'])
def remove_device(device_id):
    if 'user' not in session:
        return jsonify({'error': 'Unauthorized'}), 401
    conn = get_db()
    conn.execute("DELETE FROM devices WHERE id=? AND username=?", (device_id, session['user']))
    conn.commit()
    conn.close()
    return jsonify({'success': True})


@app.route('/api/devices/download-node-script')
def download_node_script():
    script_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'mycloud_node.py')
    if not os.path.exists(script_path):
        return jsonify({'error': 'Node script file missing'}), 404
    return send_file(script_path, as_attachment=True, download_name='mycloud_node.py')


# ─────────────────────────────────────────
# ZERO-TUNNEL RELAY TRANSFER APIs (BROWSER <-> VERCEL <-> PENDRIVE)
# ─────────────────────────────────────────
def _resolve_upload_destination(conn, username, requested_cloud=None, requested_device_id=None):
    user = conn.execute("SELECT connected_cloud FROM users WHERE username=?", (username,)).fetchone()
    cloud_name = requested_cloud or (user['connected_cloud'] if user else None)

    if cloud_name:
        cloud = conn.execute("SELECT * FROM clouds WHERE name=?", (cloud_name,)).fetchone()
        if not cloud:
            return None, "Connected cloud not found"
        if not is_cloud_online_record(cloud):
            return None, f'Cloud "{cloud_name}" pendrive is offline. Plug in the pendrive and start the MyCloud node.'
        user_folder = secure_filename(username or 'user')
        return {
            'target_type': 'cloud',
            'cloud_name': cloud_name,
            'device_id': cloud.get('node_id') or f"CLOUD:{cloud_name}",
            'target_node_id': cloud.get('node_id'),
            'storage_root': cloud['storage_path'],
            'user_subfolder': user_folder,
            'is_local': not IS_CLOUD_HOST and is_local_path_writable(cloud['storage_path'])
        }, None

    dev_dict, is_online = check_and_get_device_status(conn, requested_device_id, username)
    if not dev_dict:
        return None, "No active cloud or storage node device found. Connect to a cloud or start mycloud_node.py."
    if not is_online:
        return None, f'Device "{dev_dict["device_name"]}" is offline. Please bring it online.'

    return {
        'target_type': 'device',
        'cloud_name': 'MyCloud',
        'device_id': dev_dict['device_identifier'],
        'target_node_id': dev_dict['device_identifier'],
        'storage_root': dev_dict['storage_root'],
        'user_subfolder': '',
        'is_local': not IS_CLOUD_HOST and is_local_path_writable(dev_dict['storage_root'])
    }, None


@app.route('/api/transfers/upload/fast', methods=['POST'])
def fast_single_upload():
    username = session.get('user')
    if not username:
        return jsonify({'error': 'Unauthorized'}), 401

    raw_hdr = request.headers.get('X-Filename', '')
    original_name = urllib.parse.unquote(raw_hdr) if raw_hdr else (request.args.get('filename') or 'file')
    requested_cloud = request.args.get('cloud_name') or request.headers.get('X-Cloud-Name') or None
    requested_device_id = request.args.get('device_id') or None
    payload = request.get_data()
    if payload is None:
        return jsonify({'success': False, 'message': 'Empty upload payload'}), 400

    conn = get_db()
    dest, err = _resolve_upload_destination(conn, username, requested_cloud, requested_device_id)
    if err:
        conn.close()
        return jsonify({'success': False, 'message': err}), 400

    safe_name = secure_filename(original_name) or f"file_{secrets.token_hex(4)}"
    unique_prefix = secrets.token_hex(4)
    stored_name = f"{unique_prefix}_{safe_name}"
    rel_path = f"{dest['user_subfolder']}/{stored_name}" if dest['user_subfolder'] else stored_name

    # Fast local/desktop bypass: write straight to disk/USB with zero relay chunks table overhead
    if dest['is_local']:
        target_path = resolve_safe_node_path(dest['storage_root'], rel_path)
        if not target_path:
            conn.close()
            return jsonify({'success': False, 'message': 'Invalid storage path'}), 400
        os.makedirs(os.path.dirname(target_path), exist_ok=True)
        with open(target_path, 'wb') as out_f:
            out_f.write(payload)
        fhash = hashlib.sha256(payload).hexdigest()
        total_written = len(payload)
        ftype = get_file_type(original_name)
        conn.execute('''
            INSERT INTO files (cloud_name, uploaded_by, device_id, filename, original_name, relative_path, size, file_type, hash)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        ''', (
            dest['cloud_name'], username, dest['device_id'],
            stored_name, original_name, rel_path, total_written, ftype, fhash
        ))
        conn.commit()
        conn.close()
        return jsonify({'success': True, 'status': 'COMPLETED', 'original_name': original_name, 'direct_local': True})

    # Remote cloud relay: single atomic job + chunk 0 -> stored on Render /tmp or Vercel DB
    job_id = f"JOB-{secrets.token_hex(8).upper()}"
    now_ts = time.time()
    conn.execute('''
        INSERT INTO transfer_jobs (
            job_id, job_type, target_node_id, cloud_name, device_id, username,
            storage_root, relative_path, original_name, total_size, total_chunks,
            uploaded_chunks, status, created_at_ts, updated_at_ts
        ) VALUES (?, 'UPLOAD', ?, ?, ?, ?, ?, ?, ?, ?, 1, 0, 'PENDING', ?, ?)
    ''', (
        job_id, dest['target_node_id'], dest['cloud_name'], dest['device_id'], username,
        dest['storage_root'], rel_path, original_name, len(payload), now_ts, now_ts
    ))
    _write_relay_chunk(conn, job_id, 0, payload, update_job_count=True)
    conn.commit()
    conn.close()
    _signal_transfer_wake(local_only=True)
    return jsonify({'success': True, 'status': 'PENDING', 'job_id': job_id, 'is_local': False})


@app.route('/api/transfers/upload/init', methods=['POST'])
def init_chunked_upload():
    username = session.get('user')
    if not username:
        return jsonify({'error': 'Unauthorized'}), 401

    data = request.json or {}
    original_name = data.get('filename', 'file')
    total_size = int(data.get('total_size', 0))
    requested_cloud = data.get('cloud_name')
    requested_device_id = data.get('device_id')

    conn = get_db()
    dest, err = _resolve_upload_destination(conn, username, requested_cloud, requested_device_id)
    if err:
        conn.close()
        return jsonify({'success': False, 'message': err}), 400

    chunk_size = LOCAL_CHUNK_SIZE if dest['is_local'] else RELAY_CHUNK_SIZE
    total_chunks = max(1, (total_size + chunk_size - 1) // chunk_size)

    safe_name = secure_filename(original_name) or f"file_{secrets.token_hex(4)}"
    unique_prefix = secrets.token_hex(4)
    stored_name = f"{unique_prefix}_{safe_name}"
    rel_path = f"{dest['user_subfolder']}/{stored_name}" if dest['user_subfolder'] else stored_name

    # Pre-create clean .part file if local/desktop for zero-DB streaming chunk writes
    if dest['is_local']:
        target_path = resolve_safe_node_path(dest['storage_root'], rel_path)
        if not target_path:
            conn.close()
            return jsonify({'success': False, 'message': 'Invalid storage path'}), 400
        os.makedirs(os.path.dirname(target_path), exist_ok=True)
        part_path = target_path + '.part'
        with open(part_path, 'wb') as pf:
            if total_size > 0:
                pf.seek(total_size - 1)
                pf.write(b'\x00')

    job_id = f"JOB-{secrets.token_hex(8).upper()}"
    now_ts = time.time()
    conn.execute('''
        INSERT INTO transfer_jobs (
            job_id, job_type, target_node_id, cloud_name, device_id, username,
            storage_root, relative_path, original_name, total_size, total_chunks,
            uploaded_chunks, status, created_at_ts, updated_at_ts
        ) VALUES (?, 'UPLOAD', ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 'UPLOADING', ?, ?)
    ''', (
        job_id, dest['target_node_id'], dest['cloud_name'], dest['device_id'], username,
        dest['storage_root'], rel_path, original_name, total_size, total_chunks, now_ts, now_ts
    ))
    conn.commit()
    conn.close()
    return jsonify({
        'success': True,
        'job_id': job_id,
        'chunk_size': chunk_size,
        'total_chunks': total_chunks,
        'is_local': dest['is_local']
    })


@app.route('/api/transfers/<job_id>/chunk', methods=['POST'])
def upload_transfer_chunk(job_id):
    username = session.get('user')
    if not username:
        return jsonify({'error': 'Unauthorized'}), 401

    chunk_index = int(request.args.get('index', 0))
    chunk_stride = int(request.args.get('cs', 0) or 0)
    chunk_bytes = request.get_data()
    if chunk_bytes is None:
        return jsonify({'error': 'Empty chunk'}), 400

    conn = get_db()
    job = conn.execute("SELECT * FROM transfer_jobs WHERE job_id=? AND username=?", (job_id, username)).fetchone()
    if not job:
        conn.close()
        return jsonify({'error': 'Upload job not found'}), 404

    storage_root = job['storage_root']
    if not IS_CLOUD_HOST and is_local_path_writable(storage_root):
        target_path = resolve_safe_node_path(storage_root, job['relative_path'])
        if target_path:
            part_path = target_path + '.part'
            os.makedirs(os.path.dirname(target_path), exist_ok=True)
            stride = chunk_stride if chunk_stride > 0 else LOCAL_CHUNK_SIZE
            with _get_part_lock(part_path):
                mode = 'r+b' if os.path.exists(part_path) else 'wb'
                with open(part_path, mode) as pf:
                    pf.seek(chunk_index * stride)
                    pf.write(chunk_bytes)
            conn.execute(
                "UPDATE transfer_jobs SET uploaded_chunks = uploaded_chunks + 1, updated_at_ts=? WHERE job_id=?",
                (time.time(), job_id)
            )
            conn.commit()
            conn.close()
            return jsonify({'success': True, 'chunk_index': chunk_index, 'direct_part': True})

    _write_relay_chunk(conn, job_id, chunk_index, chunk_bytes, update_job_count=True)
    conn.commit()
    conn.close()
    return jsonify({'success': True, 'chunk_index': chunk_index})


@app.route('/api/transfers/<job_id>/finalize', methods=['POST'])
def finalize_chunked_upload(job_id):
    username = session.get('user')
    if not username:
        return jsonify({'error': 'Unauthorized'}), 401

    conn = get_db()
    job = conn.execute("SELECT * FROM transfer_jobs WHERE job_id=? AND username=?", (job_id, username)).fetchone()
    if not job:
        conn.close()
        return jsonify({'error': 'Job not found'}), 404

    # If the target storage is directly writable on THIS machine, finalize straight from .part / relay chunks without loading whole file into RAM
    storage_root = job['storage_root']
    if not IS_CLOUD_HOST and is_local_path_writable(storage_root):
        target_path = resolve_safe_node_path(storage_root, job['relative_path'])
        if not target_path:
            conn.close()
            return jsonify({'success': False, 'message': 'Invalid storage path'}), 400
        os.makedirs(os.path.dirname(target_path), exist_ok=True)
        part_path = target_path + '.part'
        total_chunks = max(1, int(job.get('total_chunks') or 1))
        if os.path.exists(part_path):
            expected_size = int(job.get('total_size') or os.path.getsize(part_path))
            if os.path.getsize(part_path) != expected_size and expected_size >= 0:
                with open(part_path, 'r+b') as pf:
                    pf.truncate(expected_size)
            fhash = _stream_file_sha256(part_path)
            total_written = os.path.getsize(part_path)
            os.replace(part_path, target_path)
        else:
            sha256 = hashlib.sha256()
            total_written = 0
            with open(target_path, 'wb') as out_f:
                for i in range(total_chunks):
                    data = _read_relay_chunk(conn, job_id, i, delete=True)
                    if data is not None:
                        out_f.write(data)
                        sha256.update(data)
                        total_written += len(data)
            fhash = sha256.hexdigest()

        ftype = get_file_type(job['original_name'])
        conn.execute('''
            INSERT INTO files (cloud_name, uploaded_by, device_id, filename, original_name, relative_path, size, file_type, hash)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        ''', (
            job['cloud_name'], username, job['device_id'],
            os.path.basename(job['relative_path']), job['original_name'],
            job['relative_path'], total_written, ftype, fhash
        ))
        _purge_relay_job(conn, job_id)
        conn.execute("UPDATE transfer_jobs SET status='COMPLETED', updated_at_ts=? WHERE job_id=?", (time.time(), job_id))
        conn.commit()
        conn.close()
        return jsonify({'success': True, 'status': 'COMPLETED', 'original_name': job['original_name']})

    # Remote storage node: mark job PENDING so the laptop node pulls chunks onto disk
    conn.execute("UPDATE transfer_jobs SET status='PENDING', updated_at_ts=? WHERE job_id=?", (time.time(), job_id))
    conn.commit()
    conn.close()
    _signal_transfer_wake(local_only=True)
    return jsonify({'success': True, 'status': 'PENDING', 'job_id': job_id})


@app.route('/api/transfers/<job_id>/status', methods=['GET'])
def get_transfer_status(job_id):
    username = session.get('user')
    admin = session.get('admin')
    if not username and not admin:
        return jsonify({'error': 'Unauthorized'}), 401

    wait_sec = min(3.0, max(0.0, float(request.args.get('wait', 0) or 0)))
    deadline = time.time() + wait_sec

    while True:
        conn = get_db()
        job = conn.execute("SELECT * FROM transfer_jobs WHERE job_id=?", (job_id,)).fetchone()
        if not job:
            conn.close()
            return jsonify({'error': 'Job not found'}), 404

        if username and job['username'] != username:
            has_share = False
            if job.get('file_id'):
                s = conn.execute("SELECT id FROM shares WHERE file_id=? AND shared_with_username=?", (job['file_id'], username)).fetchone()
                has_share = bool(s)
            if not has_share:
                conn.close()
                return jsonify({'error': 'Forbidden'}), 403

        available_chunks = _list_relay_chunk_indices(conn, job_id)
        conn.close()

        done_or_ready = (
            job['status'] in ('COMPLETED', 'FAILED')
            or (job['job_type'] == 'DOWNLOAD' and len(available_chunks) > 0)
        )
        if done_or_ready or time.time() >= deadline:
            return jsonify({
                'job_id': job['job_id'],
                'job_type': job['job_type'],
                'status': job['status'],
                'total_chunks': job['total_chunks'],
                'uploaded_chunks': job['uploaded_chunks'],
                'total_size': job['total_size'],
                'original_name': job['original_name'],
                'available_chunks': available_chunks,
                'error_message': job.get('error_message')
            })
        _STATUS_WAKE_EVENT.wait(timeout=0.14)
        _STATUS_WAKE_EVENT.clear()


@app.route('/api/transfers/<job_id>/chunk/<int:chunk_index>', methods=['GET'])
def download_transfer_chunk(job_id, chunk_index):
    username = session.get('user')
    if not username:
        return jsonify({'error': 'Unauthorized'}), 401

    conn = get_db()
    job = conn.execute("SELECT username, file_id FROM transfer_jobs WHERE job_id=?", (job_id,)).fetchone()
    if not job:
        conn.close()
        return jsonify({'error': 'Job not found'}), 404

    if job['username'] != username:
        s = None
        if job.get('file_id'):
            s = conn.execute("SELECT id FROM shares WHERE file_id=? AND shared_with_username=?", (job['file_id'], username)).fetchone()
        if not s:
            conn.close()
            return jsonify({'error': 'Forbidden'}), 403

    data = _read_relay_chunk(conn, job_id, chunk_index, delete=True)
    if data is None:
        conn.close()
        return jsonify({'error': 'Chunk not ready'}), 404

    conn.commit()
    conn.close()
    return Response(data, mimetype='application/octet-stream')


@app.route('/api/transfers/<job_id>/ack', methods=['POST'])
def ack_transfer_complete(job_id):
    username = session.get('user')
    if not username:
        return jsonify({'error': 'Unauthorized'}), 401
    conn = get_db()
    _purge_relay_job(conn, job_id)
    conn.execute("UPDATE transfer_jobs SET status='COMPLETED', updated_at_ts=? WHERE job_id=?", (time.time(), job_id))
    conn.commit()
    conn.close()
    _cache_job_purge(job_id)
    return jsonify({'success': True})


# ─────────────────────────────────────────
# METADATA SYNC & FILE MANAGEMENT
# ─────────────────────────────────────────
@app.route('/api/files/sync', methods=['POST'])
def sync_file_metadata():
    data = request.json or {}
    dev_id = data.get('device_identifier')
    files_list = data.get('files', [])
    if not dev_id:
        return jsonify({'error': 'device_identifier required'}), 400

    conn = get_db()
    dev = conn.execute("SELECT username FROM devices WHERE device_identifier=?", (dev_id,)).fetchone()
    conn.close()
    if not dev:
        return jsonify({'error': 'Unknown device identifier'}), 404

    synced_count = StorageNodeAbstraction.sync_metadata(dev_id, dev['username'], files_list)
    return jsonify({'success': True, 'synced_files': synced_count})


@app.route('/api/user/upload', methods=['POST'])
def upload_file():
    """
    Legacy/direct upload endpoint:
    - Writes directly to pendrive if running locally on the same machine as the pendrive.
    - Relays via transient chunks if running on Vercel (or remote pendrive).
    """
    if 'user' not in session:
        return jsonify({'error': 'Unauthorized'}), 401
    username = session['user']
    conn = get_db()

    dest, err = _resolve_upload_destination(conn, username)
    if err:
        conn.close()
        return jsonify({'success': False, 'message': err}), 400

    files = request.files.getlist('files')
    uploaded = []

    if dest['is_local']:
        storage_root = dest['storage_root']
        for f in files:
            original_name = f.filename or 'file'
            safe_name = secure_filename(original_name) or f"file_{secrets.token_hex(4)}"
            stored_name = f"{secrets.token_hex(4)}_{safe_name}"
            rel_path = f"{dest['user_subfolder']}/{stored_name}" if dest['user_subfolder'] else stored_name
            save_path = resolve_safe_node_path(storage_root, rel_path)
            if not save_path:
                continue
            os.makedirs(os.path.dirname(save_path), exist_ok=True)
            f.save(save_path)
            size = os.path.getsize(save_path)
            ftype = get_file_type(original_name)
            sha256 = hashlib.sha256()
            with open(save_path, 'rb') as sf:
                for chunk in iter(lambda: sf.read(65536), b''):
                    sha256.update(chunk)
            fhash = sha256.hexdigest()

            conn.execute('''
                INSERT INTO files (cloud_name, uploaded_by, device_id, filename, original_name, relative_path, size, file_type, hash)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ''', (dest['cloud_name'], username, dest['device_id'], stored_name, original_name, rel_path, size, ftype, fhash))
            uploaded.append(original_name)
        conn.commit()
        conn.close()
        return jsonify({'success': True, 'uploaded': uploaded})

    # Remote relay fallback for direct POST (<= ~4MB on Vercel)
    job_ids = []
    for f in files:
        original_name = f.filename or 'file'
        raw = f.read()
        total_size = len(raw)
        safe_name = secure_filename(original_name) or f"file_{secrets.token_hex(4)}"
        stored_name = f"{secrets.token_hex(4)}_{safe_name}"
        rel_path = f"{dest['user_subfolder']}/{stored_name}" if dest['user_subfolder'] else stored_name

        chunks = [raw[i:i + RELAY_CHUNK_SIZE] for i in range(0, max(1, total_size), RELAY_CHUNK_SIZE)]
        if total_size == 0:
            chunks = [b'']
        job_id = f"JOB-{secrets.token_hex(8).upper()}"
        now_ts = time.time()
        conn.execute('''
            INSERT INTO transfer_jobs (
                job_id, job_type, target_node_id, cloud_name, device_id, username,
                storage_root, relative_path, original_name, total_size, total_chunks,
                uploaded_chunks, status, created_at_ts, updated_at_ts
            ) VALUES (?, 'UPLOAD', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'PENDING', ?, ?)
        ''', (
            job_id, dest['target_node_id'], dest['cloud_name'], dest['device_id'], username,
            dest['storage_root'], rel_path, original_name, total_size, len(chunks), len(chunks), now_ts, now_ts
        ))
        for idx, ch in enumerate(chunks):
            conn.execute(
                "INSERT INTO transfer_chunks (job_id, chunk_index, chunk_data) VALUES (?, ?, ?)",
                (job_id, idx, psycopg2.Binary(ch) if not USE_SQLITE else ch)
            )
        conn.commit()
        job_ids.append((job_id, original_name))

    # Wait briefly for active node to flush to pendrive
    deadline = time.time() + 18.0
    pending = set(j[0] for j in job_ids)
    while pending and time.time() < deadline:
        for jid, orig in list(job_ids):
            if jid not in pending:
                continue
            row = conn.execute("SELECT status, error_message FROM transfer_jobs WHERE job_id=?", (jid,)).fetchone()
            if row and row['status'] == 'COMPLETED':
                uploaded.append(orig)
                pending.remove(jid)
            elif row and row['status'] == 'FAILED':
                conn.close()
                return jsonify({'success': False, 'message': row.get('error_message') or 'Upload to pendrive failed'}), 500
        if pending:
            time.sleep(0.4)

    conn.close()
    if pending:
        return jsonify({'success': False, 'message': 'Pendrive node did not confirm write in time. Please check that your node is running.'}), 504
    return jsonify({'success': True, 'uploaded': uploaded})


@app.route('/api/user/files', methods=['GET'])
def get_user_files():
    username = session.get('user')
    if not username:
        return jsonify({'error': 'Unauthorized'}), 401
    conn = get_db()
    user = conn.execute("SELECT connected_cloud FROM users WHERE username=?", (username,)).fetchone()
    connected_cloud = user['connected_cloud'] if user else None

    if connected_cloud:
        files = conn.execute(
            "SELECT * FROM files WHERE uploaded_by=? AND cloud_name=? ORDER BY uploaded_at DESC",
            (username, connected_cloud)
        ).fetchall()
    else:
        files = conn.execute(
            "SELECT * FROM files WHERE uploaded_by=? ORDER BY uploaded_at DESC",
            (username,)
        ).fetchall()

    result = []
    for f in files:
        fdict = dict(f)
        target_type, info, is_online, _, _ = resolve_file_target(conn, fdict)
        if target_type == 'cloud' and info:
            fdict['device_name'] = f"{info['name']} (Pendrive)"
            fdict['device_status'] = 'ONLINE' if is_online else 'OFFLINE'
        elif info:
            fdict['device_name'] = info.get('device_name', 'Storage Node')
            fdict['device_status'] = 'ONLINE' if is_online else 'OFFLINE'
        else:
            fdict['device_name'] = 'Unknown Node'
            fdict['device_status'] = 'OFFLINE'
        result.append(fdict)
    conn.close()
    return jsonify(result)


@app.route('/api/user/storage-stats', methods=['GET'])
def user_storage_stats():
    username = session.get('user')
    if not username:
        return jsonify({'error': 'Unauthorized'}), 401
    conn = get_db()
    user = conn.execute("SELECT connected_cloud FROM users WHERE username=?", (username,)).fetchone()
    connected_cloud = user['connected_cloud'] if user else None

    if connected_cloud:
        cloud = conn.execute("SELECT * FROM clouds WHERE name=?", (connected_cloud,)).fetchone()
        is_online = is_cloud_online_record(cloud) if cloud else False
        cloud_used = conn.execute("SELECT SUM(size) AS sum FROM files WHERE cloud_name=?", (connected_cloud,)).fetchone()['sum'] or 0
        cloud_file_count = conn.execute("SELECT COUNT(*) AS count FROM files WHERE cloud_name=?", (connected_cloud,)).fetchone()['count'] or 0
        user_used = conn.execute("SELECT SUM(size) AS sum FROM files WHERE uploaded_by=? AND cloud_name=?", (username, connected_cloud)).fetchone()['sum'] or 0
        user_file_count = conn.execute("SELECT COUNT(*) AS count FROM files WHERE uploaded_by=? AND cloud_name=?", (username, connected_cloud)).fetchone()['count'] or 0
        cloud_limit = (int(cloud['limit_gb']) * 1024 * 1024 * 1024) if cloud else (100 * 1024 * 1024 * 1024)
        dev_count = conn.execute("SELECT COUNT(*) AS count FROM devices WHERE username=?", (username,)).fetchone()['count'] or 0
        conn.close()
        return jsonify({
            'username': username,
            'connected_cloud': connected_cloud,
            'storage_node_name': f"{connected_cloud} (Pendrive)",
            'cloud_used': cloud_used,
            'cloud_limit': cloud_limit,
            'cloud_file_count': cloud_file_count,
            'user_used': user_used,
            'user_file_count': user_file_count,
            'device_count': dev_count,
            'is_online': is_online
        })

    dev_info, is_online = check_and_get_device_status(conn, None, username)
    user_used = conn.execute("SELECT SUM(size) AS sum FROM files WHERE uploaded_by=?", (username,)).fetchone()['sum'] or 0
    user_file_count = conn.execute("SELECT COUNT(*) AS count FROM files WHERE uploaded_by=?", (username,)).fetchone()['count'] or 0
    dev_count = conn.execute("SELECT COUNT(*) AS count FROM devices WHERE username=?", (username,)).fetchone()['count'] or 0
    conn.close()

    return jsonify({
        'username': username,
        'connected_cloud': None,
        'storage_node_name': dev_info['device_name'] if dev_info else 'Primary Node',
        'cloud_used': user_used,
        'cloud_limit': 100 * 1024 * 1024 * 1024,
        'cloud_file_count': user_file_count,
        'user_used': user_used,
        'user_file_count': user_file_count,
        'device_count': dev_count,
        'is_online': is_online
    })


@app.route('/api/user/files/<int:file_id>', methods=['DELETE'])
def delete_file(file_id):
    username = session.get('user')
    if not username:
        return jsonify({'error': 'Unauthorized'}), 401
    conn = get_db()
    f = conn.execute("SELECT * FROM files WHERE id=? AND uploaded_by=?", (file_id, username)).fetchone()
    if f:
        target_type, info, is_online, storage_root, node_id = resolve_file_target(conn, f)
        local_path = resolve_file_local_disk_path(f, storage_root)
        if local_path and os.path.exists(local_path):
            try:
                os.remove(local_path)
            except Exception:
                pass
        elif node_id:
            now_ts = time.time()
            rel_path = f.get('relative_path') or f.get('filename')
            conn.execute('''
                INSERT INTO transfer_jobs (job_id, job_type, target_node_id, cloud_name, device_id, username, storage_root, relative_path, status, created_at_ts, updated_at_ts)
                VALUES (?, 'DELETE', ?, ?, ?, ?, ?, ?, 'PENDING', ?, ?)
            ''', (
                f"JOB-{secrets.token_hex(8).upper()}", node_id, f.get('cloud_name'), f.get('device_id'),
                username, storage_root, rel_path, now_ts, now_ts
            ))

        conn.execute("DELETE FROM files WHERE id=?", (file_id,))
        conn.execute("DELETE FROM shares WHERE file_id=?", (file_id,))
        conn.commit()
    conn.close()
    return jsonify({'success': True})


def _authorize_file_access(conn, file_id, username):
    f = conn.execute("SELECT * FROM files WHERE id=?", (file_id,)).fetchone()
    if not f:
        return None, ('File not found', 404)
    if f['uploaded_by'] == username:
        return f, None
    share = conn.execute(
        "SELECT * FROM shares WHERE file_id=? AND shared_with_username=? AND permission IN ('READ', 'DOWNLOAD', 'WRITE')",
        (file_id, username)
    ).fetchone()
    if share:
        return f, None
    return None, ('Forbidden: You do not have permission to access this file', 403)


@app.route('/api/user/files/<int:file_id>/download/init', methods=['POST'])
def init_download_file(file_id):
    username = session.get('user')
    if not username:
        return jsonify({'error': 'Unauthorized'}), 401

    conn = get_db()
    f, err = _authorize_file_access(conn, file_id, username)
    if err:
        conn.close()
        return jsonify({'error': err[0]}), err[1]

    target_type, info, is_online, storage_root, node_id = resolve_file_target(conn, f)
    if not is_online:
        label = info.get('name') or info.get('device_name') if info else 'Storage Node'
        conn.close()
        return jsonify({
            'error': f'"{label}" is currently offline. Plug in the pendrive and start the node.',
            'is_offline': True
        }), 400

    local_path = resolve_file_local_disk_path(f, storage_root)
    if local_path and os.path.exists(local_path):
        conn.close()
        return jsonify({
            'success': True,
            'mode': 'direct',
            'url': f'/api/user/files/{file_id}/download',
            'original_name': f['original_name'],
            'total_size': f['size']
        })

    if not node_id:
        conn.close()
        return jsonify({'error': 'No active pendrive node linked to this cloud/device.'}), 400

    job_id = f"JOB-{secrets.token_hex(8).upper()}"
    now_ts = time.time()
    rel_path = f.get('relative_path') or f.get('filename')
    total_chunks = max(1, (int(f['size']) + RELAY_CHUNK_SIZE - 1) // RELAY_CHUNK_SIZE)
    conn.execute('''
        INSERT INTO transfer_jobs (
            job_id, job_type, target_node_id, cloud_name, device_id, username, file_id,
            storage_root, relative_path, original_name, total_size, total_chunks,
            uploaded_chunks, status, created_at_ts, updated_at_ts
        ) VALUES (?, 'DOWNLOAD', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 'PENDING', ?, ?)
    ''', (
        job_id, node_id, f.get('cloud_name'), f.get('device_id'), f['uploaded_by'], file_id,
        storage_root, rel_path, f['original_name'], int(f['size']), total_chunks, now_ts, now_ts
    ))
    conn.commit()
    conn.close()
    _signal_transfer_wake(local_only=True)

    return jsonify({
        'success': True,
        'mode': 'relay',
        'job_id': job_id,
        'original_name': f['original_name'],
        'total_size': int(f['size']),
        'total_chunks': total_chunks,
        'chunk_size': RELAY_CHUNK_SIZE
    })


@app.route('/api/user/files/<int:file_id>/download')
def download_file(file_id):
    username = session.get('user')
    if not username:
        return jsonify({'error': 'Unauthorized'}), 401

    conn = get_db()
    f, err = _authorize_file_access(conn, file_id, username)
    if err:
        conn.close()
        return jsonify({'error': err[0]}), err[1]

    target_type, info, is_online, storage_root, node_id = resolve_file_target(conn, f)
    if not is_online:
        label = info.get('name') or info.get('device_name') if info else 'Storage Node'
        conn.close()
        return jsonify({
            'error': f'"{label}" containing this file is currently offline.',
            'is_offline': True
        }), 400

    local_path = resolve_file_local_disk_path(f, storage_root)
    if local_path and os.path.exists(local_path):
        conn.close()
        return send_file(local_path, as_attachment=True, download_name=f['original_name'])

    # Relay small direct downloads (<= 3.5 MB) synchronously for direct browser URLs
    if int(f['size']) <= int(3.5 * 1024 * 1024) and node_id:
        job_id = f"JOB-{secrets.token_hex(8).upper()}"
        now_ts = time.time()
        rel_path = f.get('relative_path') or f.get('filename')
        total_chunks = max(1, (int(f['size']) + RELAY_CHUNK_SIZE - 1) // RELAY_CHUNK_SIZE)
        conn.execute('''
            INSERT INTO transfer_jobs (
                job_id, job_type, target_node_id, cloud_name, device_id, username, file_id,
                storage_root, relative_path, original_name, total_size, total_chunks,
                uploaded_chunks, status, created_at_ts, updated_at_ts
            ) VALUES (?, 'DOWNLOAD', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 'PENDING', ?, ?)
        ''', (
            job_id, node_id, f.get('cloud_name'), f.get('device_id'), f['uploaded_by'], file_id,
            storage_root, rel_path, f['original_name'], int(f['size']), total_chunks, now_ts, now_ts
        ))
        conn.commit()
        conn.close()
        data, dl_err = wait_for_download_job(job_id)
        if data is not None:
            return Response(
                data,
                headers={
                    'Content-Disposition': f'attachment; filename="{f["original_name"]}"',
                    'Content-Type': 'application/octet-stream',
                    'Content-Length': str(len(data))
                }
            )
        return jsonify({'error': dl_err}), 504

    conn.close()
    return jsonify({'error': 'Use chunked relay download for files larger than 3.5 MB on Vercel.'}), 400


@app.route('/api/user/files/<int:file_id>/preview-meta')
def preview_meta(file_id):
    username = session.get('user')
    if not username:
        return jsonify({'error': 'Unauthorized'}), 401
    conn = get_db()
    f, err = _authorize_file_access(conn, file_id, username)
    if err:
        conn.close()
        return jsonify({'error': err[0]}), err[1]

    _, _, is_online, storage_root, _ = resolve_file_target(conn, f)
    local_path = resolve_file_local_disk_path(f, storage_root)
    is_local = bool(local_path and os.path.exists(local_path))
    conn.close()
    return jsonify({
        'id': f['id'],
        'original_name': f['original_name'],
        'file_type': f['file_type'],
        'size': f['size'],
        'uploaded_at': f['uploaded_at'],
        'is_online': is_online,
        'is_local': is_local
    })


@app.route('/api/user/files/<int:file_id>/preview')
def preview_file(file_id):
    username = session.get('user')
    if not username:
        return jsonify({'error': 'Unauthorized'}), 401

    conn = get_db()
    f, err = _authorize_file_access(conn, file_id, username)
    if err:
        conn.close()
        return jsonify({'error': err[0]}), err[1]

    target_type, info, is_online, storage_root, node_id = resolve_file_target(conn, f)
    if not is_online:
        label = info.get('name') or info.get('device_name') if info else 'Storage Node'
        conn.close()
        return jsonify({'error': f'"{label}" is currently offline.', 'is_offline': True}), 400

    local_path = resolve_file_local_disk_path(f, storage_root)
    if local_path and os.path.exists(local_path):
        conn.close()
        mime_type, _ = mimetypes.guess_type(f['original_name'])
        return send_file(
            local_path,
            mimetype=mime_type or 'application/octet-stream',
            as_attachment=False,
            download_name=f['original_name'],
            conditional=True,
            max_age=0
        )

    if int(f['size']) <= int(3.5 * 1024 * 1024) and node_id:
        job_id = f"JOB-{secrets.token_hex(8).upper()}"
        now_ts = time.time()
        rel_path = f.get('relative_path') or f.get('filename')
        total_chunks = max(1, (int(f['size']) + RELAY_CHUNK_SIZE - 1) // RELAY_CHUNK_SIZE)
        conn.execute('''
            INSERT INTO transfer_jobs (
                job_id, job_type, target_node_id, cloud_name, device_id, username, file_id,
                storage_root, relative_path, original_name, total_size, total_chunks,
                uploaded_chunks, status, created_at_ts, updated_at_ts
            ) VALUES (?, 'DOWNLOAD', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 'PENDING', ?, ?)
        ''', (
            job_id, node_id, f.get('cloud_name'), f.get('device_id'), f['uploaded_by'], file_id,
            storage_root, rel_path, f['original_name'], int(f['size']), total_chunks, now_ts, now_ts
        ))
        conn.commit()
        conn.close()
        data, dl_err = wait_for_download_job(job_id)
        if data is not None:
            mime_type, _ = mimetypes.guess_type(f['original_name'])
            return Response(
                data,
                mimetype=mime_type or 'application/octet-stream',
                headers={'Content-Length': str(len(data))}
            )
        return jsonify({'error': dl_err}), 504

    conn.close()
    return jsonify({'error': 'File payload too large for direct preview; use chunked relay.'}), 400


# ─────────────────────────────────────────
# FILE SHARING SYSTEM
# ─────────────────────────────────────────
@app.route('/api/shares', methods=['POST'])
def share_file():
    username = session.get('user')
    if not username:
        return jsonify({'error': 'Unauthorized'}), 401
    data = request.json or {}
    file_id = data.get('file_id')
    target_user = data.get('shared_with', '').strip()
    permission = data.get('permission', 'READ').upper()

    if not file_id or not target_user:
        return jsonify({'error': 'file_id and target username required'}), 400

    conn = get_db()
    f = conn.execute("SELECT * FROM files WHERE id=? AND uploaded_by=?", (file_id, username)).fetchone()
    if not f:
        conn.close()
        return jsonify({'error': 'File not found or unauthorized'}), 404

    target = conn.execute("SELECT username FROM users WHERE username=?", (target_user,)).fetchone()
    if not target:
        conn.close()
        return jsonify({'error': f'User "{target_user}" does not exist'}), 404

    conn.execute('''
        INSERT INTO shares (file_id, owner_username, shared_with_username, permission)
        VALUES (?, ?, ?, ?)
    ''', (file_id, username, target_user, permission))
    conn.commit()
    conn.close()
    return jsonify({'success': True, 'message': f'File shared with {target_user}'})


@app.route('/api/shares/me', methods=['GET'])
def get_shared_with_me():
    username = session.get('user')
    if not username:
        return jsonify({'error': 'Unauthorized'}), 401

    conn = get_db()
    shares = conn.execute("SELECT * FROM shares WHERE shared_with_username=?", (username,)).fetchall()
    result = []
    for s in shares:
        f = conn.execute("SELECT * FROM files WHERE id=?", (s['file_id'],)).fetchone()
        if f:
            fdict = dict(f)
            target_type, info, is_online, _, _ = resolve_file_target(conn, fdict)
            fdict['share_id'] = s['id']
            fdict['permission'] = s['permission']
            fdict['owner_username'] = s['owner_username']
            if target_type == 'cloud' and info:
                fdict['device_name'] = f"{info['name']} (Pendrive)"
            else:
                fdict['device_name'] = info.get('device_name', 'Node') if info else 'Node'
            fdict['device_status'] = 'ONLINE' if is_online else 'OFFLINE'
            result.append(fdict)
    conn.close()
    return jsonify(result)


@app.route('/api/shares/<int:share_id>', methods=['DELETE'])
def revoke_share(share_id):
    username = session.get('user')
    if not username:
        return jsonify({'error': 'Unauthorized'}), 401

    conn = get_db()
    conn.execute("DELETE FROM shares WHERE id=? AND (owner_username=? OR shared_with_username=?)", (share_id, username, username))
    conn.commit()
    conn.close()
    return jsonify({'success': True})


# ─────────────────────────────────────────
# PENDRIVE NODE AGENT APIs (ZERO-TUNNEL OUTBOUND)
# ─────────────────────────────────────────
@app.route('/api/node/auth', methods=['POST'])
def node_auth():
    data = request.json or {}
    mode = data.get('mode', 'admin')  # 'admin' or 'user'
    username = data.get('username', '').strip()
    password = data.get('password', '')
    node_name = data.get('node_name', '').strip() or f"{username}-Node"
    node_id = data.get('node_id', '').strip() or f"NODE-{secrets.token_hex(4).upper()}"
    platform_name = data.get('platform', '')
    drives = data.get('drives', [])

    if not username or not password:
        return jsonify({'success': False, 'message': 'Username and password required'}), 400

    conn = get_db()
    if mode == 'admin':
        row = conn.execute("SELECT username FROM admins WHERE username=? AND password=?", (username, hash_pass(password))).fetchone()
    else:
        row = conn.execute("SELECT username FROM users WHERE username=? AND password=?", (username, hash_pass(password))).fetchone()

    if not row:
        conn.close()
        return jsonify({'success': False, 'message': 'Invalid credentials'}), 401

    now_ts = time.time()
    drives_json = json.dumps(drives)
    existing = conn.execute("SELECT node_id FROM nodes WHERE node_id=?", (node_id,)).fetchone()
    if existing:
        conn.execute(
            "UPDATE nodes SET owner_type=?, owner_username=?, node_name=?, platform=?, reported_drives=?, status='ONLINE', last_seen_ts=? WHERE node_id=?",
            (mode, username, node_name, platform_name, drives_json, now_ts, node_id)
        )
    else:
        conn.execute(
            "INSERT INTO nodes (node_id, owner_type, owner_username, node_name, platform, reported_drives, active_clouds, status, last_seen_ts) VALUES (?, ?, ?, ?, ?, ?, '[]', 'ONLINE', ?)",
            (node_id, mode, username, node_name, platform_name, drives_json, now_ts)
        )
    conn.commit()

    clouds = []
    if mode == 'admin':
        c_rows = conn.execute("SELECT name, storage_path, limit_gb FROM clouds WHERE admin_owner=?", (username,)).fetchall()
        clouds = [dict(c) for c in c_rows]

    conn.close()
    token = sign_node_token(mode, username, node_id)
    return jsonify({
        'success': True,
        'node_id': node_id,
        'token': token,
        'clouds': clouds,
        'chunk_size': RELAY_CHUNK_SIZE
    })


@app.route('/api/node/heartbeat', methods=['POST'])
def node_heartbeat():
    auth = get_node_auth()
    if not auth:
        return jsonify({'error': 'Unauthorized node token'}), 401

    data = request.json or {}
    node_id = auth['node_id']
    username = auth['username']
    mode = auth['owner_type']
    drives = data.get('drives', [])
    active_clouds = data.get('active_clouds', [])
    device_identifiers = data.get('device_identifiers', [])
    now_ts = time.time()

    conn = get_db()
    conn.execute(
        "UPDATE nodes SET reported_drives=?, active_clouds=?, status='ONLINE', last_seen_ts=? WHERE node_id=?",
        (json.dumps(drives), json.dumps(active_clouds), now_ts, node_id)
    )

    clouds_list = []
    if mode == 'admin':
        admin_clouds = conn.execute("SELECT name, storage_path, node_id, status FROM clouds WHERE admin_owner=?", (username,)).fetchall()
        active_set = set(active_clouds)
        for c in admin_clouds:
            if c['name'] in active_set:
                conn.execute(
                    "UPDATE clouds SET status='ONLINE', node_id=?, last_seen_ts=? WHERE name=?",
                    (node_id, now_ts, c['name'])
                )
            elif c.get('node_id') == node_id and c.get('status') != 'OFFLINE':
                conn.execute("UPDATE clouds SET status='OFFLINE' WHERE name=?", (c['name'],))
            clouds_list.append({'name': c['name'], 'storage_path': c['storage_path']})

    for dev_id in device_identifiers:
        conn.execute(
            "UPDATE devices SET status='ONLINE', last_seen=CURRENT_TIMESTAMP, last_seen_ts=?, reported_drives=? WHERE device_identifier=? AND username=?",
            (now_ts, json.dumps(drives), dev_id, username)
        )

    conn.commit()
    conn.close()
    return jsonify({'status': 'ok', 'node_id': node_id, 'clouds': clouds_list})


@app.route('/api/node/poll', methods=['GET'])
def node_poll_jobs():
    global _LAST_CLEANUP_TS
    auth = get_node_auth()
    if not auth:
        return jsonify({'error': 'Unauthorized node token'}), 401

    node_id = auth['node_id']
    username = auth['username']
    mode = auth['owner_type']
    wait_sec = min(4.0, max(0.0, float(request.args.get('wait', 0) or 0)))
    deadline = time.time() + wait_sec

    while True:
        conn = get_db()
        now_t = time.time()
        if now_t - _LAST_CLEANUP_TS > 60.0:
            _LAST_CLEANUP_TS = now_t
            cleanup_expired_transfers(conn)

        node_row = conn.execute("SELECT active_clouds FROM nodes WHERE node_id=?", (node_id,)).fetchone()
        active_clouds = []
        if node_row:
            try:
                active_clouds = json.loads(node_row['active_clouds'] or '[]')
            except Exception:
                active_clouds = []

        pending_jobs = conn.execute(
            "SELECT * FROM transfer_jobs WHERE status='PENDING' ORDER BY created_at_ts ASC LIMIT 10"
        ).fetchall()

        chosen = None
        for j in pending_jobs:
            if j.get('target_node_id') == node_id:
                chosen = j
                break
            if mode == 'admin' and j.get('cloud_name') in active_clouds:
                chosen = j
                break
            if mode == 'user' and j.get('username') == username and (not j.get('target_node_id') or j.get('target_node_id') == node_id) and j.get('device_id') == node_id:
                chosen = j
                break

        if chosen:
            conn.execute(
                "UPDATE transfer_jobs SET status='IN_PROGRESS', target_node_id=?, updated_at_ts=? WHERE job_id=? AND status='PENDING'",
                (node_id, time.time(), chosen['job_id'])
            )
            conn.commit()
            job_dict = dict(chosen)
            job_dict['status'] = 'IN_PROGRESS'
            job_dict['chunk_size'] = RELAY_CHUNK_SIZE
            conn.close()
            return jsonify({'job': job_dict})

        conn.close()
        if time.time() >= deadline:
            return jsonify({'job': None})
        _NODE_POLL_EVENT.wait(timeout=0.2)
        _NODE_POLL_EVENT.clear()


@app.route('/api/node/job/<job_id>/chunk/<int:chunk_index>', methods=['GET'])
def node_fetch_upload_chunk(job_id, chunk_index):
    auth = get_node_auth()
    if not auth:
        return jsonify({'error': 'Unauthorized'}), 401

    conn = get_db()
    job = conn.execute("SELECT target_node_id FROM transfer_jobs WHERE job_id=?", (job_id,)).fetchone()
    if not job or (job.get('target_node_id') and job['target_node_id'] != auth['node_id']):
        conn.close()
        return jsonify({'error': 'Forbidden'}), 403

    data = _read_relay_chunk(conn, job_id, chunk_index, delete=False)
    conn.close()
    if data is None:
        return jsonify({'error': 'Chunk not found'}), 404
    return Response(data, mimetype='application/octet-stream')


@app.route('/api/node/job/<job_id>/chunk', methods=['POST'])
def node_push_download_chunk(job_id):
    auth = get_node_auth()
    if not auth:
        return jsonify({'error': 'Unauthorized'}), 401

    chunk_index = int(request.args.get('index', 0))
    chunk_bytes = request.get_data() or b''

    conn = get_db()
    job = conn.execute("SELECT target_node_id FROM transfer_jobs WHERE job_id=?", (job_id,)).fetchone()
    if not job or (job.get('target_node_id') and job['target_node_id'] != auth['node_id']):
        conn.close()
        return jsonify({'error': 'Forbidden'}), 403

    _write_relay_chunk(conn, job_id, chunk_index, chunk_bytes, update_job_count=True)
    conn.commit()
    conn.close()
    _STATUS_WAKE_EVENT.set()
    return jsonify({'success': True, 'chunk_index': chunk_index})


@app.route('/api/node/job/<job_id>/complete', methods=['POST'])
def node_complete_job(job_id):
    auth = get_node_auth()
    if not auth:
        return jsonify({'error': 'Unauthorized'}), 401

    data = request.json or {}
    conn = get_db()
    job = conn.execute("SELECT * FROM transfer_jobs WHERE job_id=?", (job_id,)).fetchone()
    if not job:
        conn.close()
        return jsonify({'error': 'Job not found'}), 404

    now_ts = time.time()
    if job['job_type'] == 'UPLOAD':
        size = int(data.get('size', job['total_size']))
        fhash = data.get('hash', '')
        rel_path = data.get('relative_path') or job['relative_path']
        ftype = get_file_type(job['original_name'])
        conn.execute('''
            INSERT INTO files (cloud_name, uploaded_by, device_id, filename, original_name, relative_path, size, file_type, hash)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        ''', (
            job['cloud_name'], job['username'], job['device_id'],
            os.path.basename(rel_path), job['original_name'], rel_path, size, ftype, fhash
        ))
        _purge_relay_job(conn, job_id)
        conn.execute("UPDATE transfer_jobs SET status='COMPLETED', updated_at_ts=? WHERE job_id=?", (now_ts, job_id))
    elif job['job_type'] == 'DOWNLOAD':
        total_chunks = int(data.get('total_chunks', job['total_chunks']))
        total_size = int(data.get('total_size', job['total_size']))
        conn.execute(
            "UPDATE transfer_jobs SET status='READY', total_chunks=?, total_size=?, updated_at_ts=? WHERE job_id=?",
            (total_chunks, total_size, now_ts, job_id)
        )
    elif job['job_type'] in ('DELETE', 'CREATE_CLOUD_DIR'):
        if job['job_type'] == 'CREATE_CLOUD_DIR' and job.get('cloud_name'):
            conn.execute(
                "UPDATE clouds SET status='ONLINE', node_id=?, last_seen_ts=? WHERE name=?",
                (auth['node_id'], now_ts, job['cloud_name'])
            )
        conn.execute("UPDATE transfer_jobs SET status='COMPLETED', updated_at_ts=? WHERE job_id=?", (now_ts, job_id))

    conn.commit()
    conn.close()
    _STATUS_WAKE_EVENT.set()
    return jsonify({'success': True})


@app.route('/api/node/job/<job_id>/fail', methods=['POST'])
def node_fail_job(job_id):
    auth = get_node_auth()
    if not auth:
        return jsonify({'error': 'Unauthorized'}), 401
    data = request.json or {}
    err_msg = data.get('error', 'Job failed on storage node')
    conn = get_db()
    _purge_relay_job(conn, job_id)
    conn.execute("UPDATE transfer_jobs SET status='FAILED', error_message=?, updated_at_ts=? WHERE job_id=?", (err_msg, time.time(), job_id))
    conn.commit()
    conn.close()
    _STATUS_WAKE_EVENT.set()
    return jsonify({'success': True})


@app.route('/api/node/sync-cloud-files', methods=['POST'])
def node_sync_cloud_files():
    auth = get_node_auth()
    if not auth or auth['owner_type'] != 'admin':
        return jsonify({'error': 'Unauthorized'}), 401
    data = request.json or {}
    cloud_name = data.get('cloud_name', '')
    files_list = data.get('files', [])
    conn = get_db()
    cloud = conn.execute("SELECT * FROM clouds WHERE name=? AND admin_owner=?", (cloud_name, auth['username'])).fetchone()
    if not cloud:
        conn.close()
        return jsonify({'error': 'Cloud not found'}), 404

    synced = 0
    for fitem in files_list:
        rel_path = fitem.get('relative_path') or fitem.get('name')
        orig_name = fitem.get('original_name') or os.path.basename(rel_path)
        uploaded_by = fitem.get('uploaded_by') or auth['username']
        size = int(fitem.get('size', 0))
        fhash = fitem.get('hash', '')
        ftype = get_file_type(orig_name)

        existing = conn.execute(
            "SELECT id FROM files WHERE cloud_name=? AND relative_path=?",
            (cloud_name, rel_path)
        ).fetchone()
        if not existing:
            conn.execute('''
                INSERT INTO files (cloud_name, uploaded_by, device_id, filename, original_name, relative_path, size, file_type, hash)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ''', (cloud_name, uploaded_by, auth['node_id'], os.path.basename(rel_path), orig_name, rel_path, size, ftype, fhash))
            synced += 1
    conn.commit()
    conn.close()
    return jsonify({'success': True, 'synced': synced})


# ─────────────────────────────────────────
# P2P WEBRTC SIGNALING API
# ─────────────────────────────────────────
@app.route('/api/p2p/signal', methods=['POST'])
def p2p_signal():
    username = session.get('user')
    if not username:
        return jsonify({'error': 'Unauthorized'}), 401
    data = request.json or {}
    target = data.get('target')
    signal_type = data.get('type')
    signal_data = data.get('data')

    if not target or not signal_data:
        return jsonify({'error': 'Invalid signal format'}), 400

    p2p_signals_store.setdefault(target, []).append({
        'from': username,
        'type': signal_type,
        'data': signal_data,
        'timestamp': datetime.datetime.now(datetime.timezone.utc).isoformat()
    })
    return jsonify({'success': True})


@app.route('/api/p2p/signals', methods=['GET'])
def get_p2p_signals():
    username = session.get('user')
    if not username:
        return jsonify({'error': 'Unauthorized'}), 401
    signals = p2p_signals_store.pop(username, [])
    return jsonify(signals)


# ─────────────────────────────────────────
# SERVER STATUS & CONFIG ROUTES (NO TUNNELING)
# ─────────────────────────────────────────
@app.route('/api/server/sync', methods=['POST'])
def force_sync():
    if IS_CLOUD_HOST:
        return jsonify({'success': True, 'message': 'Cloud hub runs directly on the shared PostgreSQL metadata database.'})
    global USE_SQLITE
    if USE_SQLITE:
        try:
            db_url = get_database_url()
            if not db_url:
                raise RuntimeError("DATABASE_URL is not configured")
            test_conn = psycopg2.connect(db_url, connect_timeout=3)
            test_conn.close()
            USE_SQLITE = False
            print("Reconnected to Neon via manual sync route!")
        except Exception as e:
            return jsonify({'success': False, 'message': f'PostgreSQL database is unreachable: {e}. Sync disabled.'}), 503

    trigger_db_sync()
    return jsonify({'success': True, 'message': 'Sync started in background.'})


@app.route('/api/server/status')
def server_status():
    config = load_config() or {}
    central_url = os.getenv('CENTRAL_HUB_URL') or config.get('central_url') or 'https://my-cloud-portal.onrender.com'
    if IS_CLOUD_HOST:
        host_url = (os.getenv('RENDER_EXTERNAL_URL') or request.host_url).rstrip('/')
    else:
        host_url = central_url
    return jsonify({
        'is_cloud_host': IS_CLOUD_HOST,
        'is_vercel': IS_VERCEL,
        'is_render': IS_RENDER,
        'neon_branch': os.getenv('NEON_BRANCH'),
        'hub_url': host_url,
        'local_ip': f"http://{get_local_ip()}:5001" if not IS_CLOUD_HOST else host_url,
        'storage_path': config.get('storage_path', os.path.abspath('.')) if not IS_CLOUD_HOST else 'Distributed Pendrive Nodes',
        'node_id': get_or_create_local_node_id() if not IS_CLOUD_HOST else None
    })


@app.route('/api/server/config', methods=['GET', 'POST'])
def server_config():
    if request.method == 'POST':
        if 'admin' not in session:
            return jsonify({'error': 'Unauthorized'}), 401
        data = request.json or {}
        config = load_config() or {}
        if 'central_url' in data:
            config['central_url'] = data['central_url'].strip().rstrip('/')
        if 'storage_path' in data:
            config['storage_path'] = data['storage_path'].strip()
        save_config(config)
        return jsonify({'success': True, 'config': config})
    config = load_config() or {}
    return jsonify(config)


def get_local_ip():
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "127.0.0.1"


# ─────────────────────────────────────────
# BUILT-IN LOCAL PENDRIVE AGENT (FOR DESKTOP APP)
# ─────────────────────────────────────────
def _execute_local_transfer_job(conn, job, local_node_id):
    job_id = job['job_id']
    job_type = job['job_type']
    storage_root = job['storage_root']
    rel_path = job['relative_path']
    now_ts = time.time()

    try:
        if job_type == 'CREATE_CLOUD_DIR':
            if not storage_root:
                raise RuntimeError("Missing storage path")
            storage_root = os.path.expanduser(storage_root)
            parent = os.path.dirname(storage_root)
            is_unmounted_usb = (
                parent.startswith('/Volumes/') or parent.startswith('/media/') or parent.startswith('/run/media/')
            ) and not os.path.exists(parent)
            if is_unmounted_usb:
                raise RuntimeError(f"External drive not mounted on this machine: {parent}")
            os.makedirs(storage_root, exist_ok=True)
            conn.execute("UPDATE clouds SET status='ONLINE', node_id=?, last_seen_ts=? WHERE name=?", (local_node_id, now_ts, job['cloud_name']))
            conn.execute("UPDATE transfer_jobs SET status='COMPLETED', updated_at_ts=? WHERE job_id=?", (now_ts, job_id))
            conn.commit()
            return

        if job_type == 'DELETE':
            target = resolve_safe_node_path(storage_root, rel_path)
            if target and os.path.exists(target):
                os.remove(target)
            conn.execute("UPDATE transfer_jobs SET status='COMPLETED', updated_at_ts=? WHERE job_id=?", (now_ts, job_id))
            conn.commit()
            return

        if job_type == 'UPLOAD':
            target = resolve_safe_node_path(storage_root, rel_path)
            if not target:
                raise RuntimeError("Illegal upload path")
            os.makedirs(os.path.dirname(target), exist_ok=True)
            total_chunks = max(1, int(job.get('total_chunks') or 1))
            sha256 = hashlib.sha256()
            written = 0
            with open(target, 'wb') as out_f:
                for idx in range(total_chunks):
                    data = _read_relay_chunk(conn, job_id, idx, delete=True)
                    if data is not None:
                        out_f.write(data)
                        sha256.update(data)
                        written += len(data)
            fhash = sha256.hexdigest()
            ftype = get_file_type(job['original_name'])
            conn.execute('''
                INSERT INTO files (cloud_name, uploaded_by, device_id, filename, original_name, relative_path, size, file_type, hash)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ''', (
                job['cloud_name'], job['username'], job['device_id'],
                os.path.basename(rel_path), job['original_name'], rel_path, written, ftype, fhash
            ))
            _purge_relay_job(conn, job_id)
            conn.execute("UPDATE transfer_jobs SET status='COMPLETED', updated_at_ts=? WHERE job_id=?", (now_ts, job_id))
            conn.commit()
            _STATUS_WAKE_EVENT.set()
            return

        if job_type == 'DOWNLOAD':
            target = resolve_safe_node_path(storage_root, rel_path)
            if not target or not os.path.exists(target):
                raise RuntimeError("File not found on storage")
            total_size = os.path.getsize(target)
            idx = 0
            with open(target, 'rb') as in_f:
                while True:
                    chunk = in_f.read(RELAY_CHUNK_SIZE)
                    if not chunk and idx > 0:
                        break
                    _write_relay_chunk(conn, job_id, idx, chunk, update_job_count=False)
                    idx += 1
                    if total_size == 0:
                        break
            conn.execute(
                "UPDATE transfer_jobs SET status='READY', total_chunks=?, total_size=?, uploaded_chunks=?, updated_at_ts=? WHERE job_id=?",
                (idx, total_size, idx, time.time(), job_id)
            )
            conn.commit()
            _STATUS_WAKE_EVENT.set()
            return
    except Exception as e:
        conn.rollback()
        _purge_relay_job(conn, job_id)
        conn.execute("UPDATE transfer_jobs SET status='FAILED', error_message=?, updated_at_ts=? WHERE job_id=?", (str(e), time.time(), job_id))
        conn.commit()
        _STATUS_WAKE_EVENT.set()


def start_local_pendrive_worker():
    """
    Runs inside the local Desktop/Server process (never on Vercel/Render).
    Keeps all locally-mounted pendrive clouds ONLINE in the shared Neon database
    and executes relay transfer jobs coming from the single hub link.
    """
    if IS_CLOUD_HOST:
        return
    local_node_id = get_or_create_local_node_id()
    node_name = socket.gethostname() or "Desktop-Node"

    def worker_loop():
        last_heartbeat = 0.0
        while True:
            try:
                now = time.time()
                conn = get_db()

                # Every 8 seconds: report mounted USB drives & mark local pendrive clouds ONLINE
                if now - last_heartbeat >= 8.0:
                    last_heartbeat = now
                    drives = list_usb_drives()
                    clouds = conn.execute("SELECT name, storage_path, admin_owner, node_id, status FROM clouds").fetchall()
                    active_clouds_by_admin = {}
                    active_cloud_names = []

                    for c in clouds:
                        spath = c['storage_path']
                        if spath and os.path.exists(spath) and os.access(spath, os.W_OK):
                            conn.execute(
                                "UPDATE clouds SET status='ONLINE', node_id=?, last_seen_ts=? WHERE name=?",
                                (local_node_id, now, c['name'])
                            )
                            active_cloud_names.append(c['name'])
                            active_clouds_by_admin.setdefault(c['admin_owner'], []).append(c['name'])
                        elif c.get('node_id') == local_node_id and c.get('status') != 'OFFLINE':
                            conn.execute("UPDATE clouds SET status='OFFLINE' WHERE name=?", (c['name'],))

                    # Ensure a node row exists for every admin so Render Scan Drives sees internal disk & USBs
                    all_admins = conn.execute("SELECT username FROM admins").fetchall()
                    admin_names = {a['username'] for a in all_admins} | set(active_clouds_by_admin.keys())
                    for admin_user in admin_names:
                        c_names = active_clouds_by_admin.get(admin_user, [])
                        nid = f"{local_node_id}-{admin_user}"
                        existing = conn.execute("SELECT node_id FROM nodes WHERE node_id=?", (nid,)).fetchone()
                        if existing:
                            conn.execute(
                                "UPDATE nodes SET reported_drives=?, active_clouds=?, status='ONLINE', last_seen_ts=? WHERE node_id=?",
                                (json.dumps(drives), json.dumps(c_names), now, nid)
                            )
                        else:
                            conn.execute(
                                "INSERT INTO nodes (node_id, owner_type, owner_username, node_name, platform, reported_drives, active_clouds, status, last_seen_ts) VALUES (?, 'admin', ?, ?, ?, ?, ?, 'ONLINE', ?)",
                                (nid, admin_user, node_name, sys.platform, json.dumps(drives), json.dumps(c_names), now)
                            )
                    conn.commit()

                # Poll for pending relay jobs targeting local pendrives
                pending = conn.execute(
                    "SELECT * FROM transfer_jobs WHERE status='PENDING' ORDER BY created_at_ts ASC LIMIT 5"
                ).fetchall()
                for job in pending:
                    sroot = job.get('storage_root') or ''
                    is_mine = (job.get('target_node_id') == local_node_id) or (
                        sroot and (os.path.exists(sroot) or os.path.exists(os.path.dirname(sroot)))
                    )
                    if is_mine:
                        conn.execute(
                            "UPDATE transfer_jobs SET status='IN_PROGRESS', target_node_id=?, updated_at_ts=? WHERE job_id=? AND status='PENDING'",
                            (local_node_id, time.time(), job['job_id'])
                        )
                        conn.commit()
                        _execute_local_transfer_job(conn, job, local_node_id)

                conn.close()
            except Exception as e:
                print(f"[LocalPendriveWorker] {e}")
            _LOCAL_WORKER_WAKE.wait(timeout=1.5)
            _LOCAL_WORKER_WAKE.clear()

    t = threading.Thread(target=worker_loop, daemon=True)
    t.start()


def free_port(port=5001):
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        s.bind(("127.0.0.1", port))
        s.close()
        return True
    except OSError:
        pass

    print(f"Port {port} in use, attempting to release...")
    if sys.platform == 'win32':
        try:
            out = subprocess.check_output(f"netstat -ano | findstr LISTENING | findstr :{port}", shell=True, text=True)
            for line in out.strip().split('\n'):
                parts = line.strip().split()
                if parts and parts[1].endswith(f":{port}"):
                    pid = parts[-1]
                    subprocess.run(f"taskkill /F /PID {pid}", shell=True, capture_output=True)
        except Exception as e:
            print(f"Failed to free port on Windows: {e}")
    else:
        try:
            out = subprocess.check_output(["lsof", "-t", "-i", f"tcp:{port}"], text=True)
            for pid in out.strip().split():
                if pid:
                    subprocess.run(["kill", "-9", pid], capture_output=True)
        except Exception as e:
            print(f"Failed to free port: {e}")


class DesktopApi:
    def save_file(self, file_id):
        try:
            import webview
            conn = get_db()
            f = conn.execute("SELECT * FROM files WHERE id=?", (file_id,)).fetchone()
            if not f:
                conn.close()
                return {"success": False, "message": "File record not found in database"}

            _, info, is_online, storage_root, _ = resolve_file_target(conn, f)
            conn.close()

            if not is_online:
                label = (info.get('name') or info.get('device_name')) if info else "Storage Node"
                return {"success": False, "message": f'"{label}" is currently offline. Plug in the pendrive.'}

            save_path = webview.active_window().create_file_dialog(
                webview.SAVE_DIALOG,
                save_filename=f['original_name']
            )

            if not save_path:
                return {"success": False, "message": "Save cancelled"}

            if isinstance(save_path, (list, tuple)):
                if len(save_path) > 0:
                    save_path = save_path[0]
                else:
                    return {"success": False, "message": "Save cancelled"}

            webview.active_window().evaluate_js(f"showDownloadProgress(0, 'Starting download: {f['original_name']}')")

            local_path = resolve_file_local_disk_path(f, storage_root)
            if local_path and os.path.exists(local_path):
                total_size = os.path.getsize(local_path) or 1
                with open(local_path, 'rb') as fsrc, open(save_path, 'wb') as fdst:
                    copied = 0
                    while True:
                        chunk = fsrc.read(1024 * 1024)
                        if not chunk:
                            break
                        fdst.write(chunk)
                        copied += len(chunk)
                        percent = min(100, max(0, int((copied / total_size) * 100)))
                        webview.active_window().evaluate_js(f"showDownloadProgress({percent}, 'Saving locally: {percent}%')")
                return {"success": True, "message": "File saved successfully"}
            return {"success": False, "message": "Storage node file not accessible locally"}
        except Exception as e:
            return {"success": False, "message": str(e)}


class SetupApi:
    def select_folder(self):
        try:
            import webview
            result = webview.active_window().create_file_dialog(webview.FOLDER_DIALOG)
            if result:
                return result[0]
        except Exception as e:
            print(f"Error selecting folder: {e}")
        return None

    def install_and_configure(self, storage_path, create_shortcut):
        try:
            config = {
                "storage_path": storage_path,
                "installed": True
            }
            save_config(config)
            return {"success": True}
        except Exception as e:
            return {"success": False, "message": str(e)}


def wait_for_port(port=5001, timeout=5):
    start = time.time()
    while time.time() - start < timeout:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(0.5)
        try:
            s.connect(("127.0.0.1", port))
            s.close()
            return True
        except (socket.timeout, ConnectionRefusedError, OSError):
            pass
        time.sleep(0.1)
    return False


if __name__ == '__main__':
    config = load_config()

    if not IS_FROZEN:
        if not config:
            config = {"storage_path": os.path.abspath('.'), "installed": True}
            save_config(config)

        free_port(5001)
        ensure_db_initialized()
        start_local_pendrive_worker()

        if '--server' in sys.argv:
            print("\nMyCloud Central / Local Node Server started!")
            print("Open http://127.0.0.1:5001 in your browser\n")
            app.run(debug=True, host='0.0.0.0', port=5001, use_reloader=False)
        else:
            import webview
            import logging

            logging.getLogger('werkzeug').setLevel(logging.ERROR)
            t = threading.Thread(target=lambda: app.run(host='0.0.0.0', port=5001, debug=False, use_reloader=False), daemon=True)
            t.start()

            print("\nMyCloud Desktop App (Dev) started!")
            print("Serving at http://127.0.0.1:5001 inside native frame\n")

            wait_for_port(5001)
            api_instance = DesktopApi()
            webview.create_window("MyCloud Desktop (Dev)", "http://127.0.0.1:5001", width=1280, height=820, js_api=api_instance)
            webview.start()
    else:
        free_port(5001)
        ensure_db_initialized()
        start_local_pendrive_worker()

        import webview
        import logging

        logging.getLogger('werkzeug').setLevel(logging.ERROR)
        t = threading.Thread(target=lambda: app.run(host='0.0.0.0', port=5001, debug=False, use_reloader=False), daemon=True)
        t.start()

        wait_for_port(5001)
        api_instance = DesktopApi()
        webview.create_window("MyCloud Desktop", "http://127.0.0.1:5001", width=1280, height=820, js_api=api_instance)
        webview.start()
