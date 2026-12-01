import os
import sys
import shutil
import time
import json
import socket
import hashlib
import getpass
import argparse
import threading
from concurrent.futures import ThreadPoolExecutor
import requests
from pathlib import Path

NODE_VERSION = "2.0.0"
RELAY_CHUNK_SIZE = 1024 * 1024  # 1 MB


def get_node_config_dir():
    if sys.platform == 'win32':
        p = Path(os.environ.get('APPDATA', '~')).expanduser() / 'MyCloud'
    elif sys.platform == 'darwin':
        p = Path('~/Library/Application Support/MyCloud').expanduser()
    else:
        p = Path('~/.config/mycloud').expanduser()
    p.mkdir(parents=True, exist_ok=True)
    return p


def load_or_create_node_id(key):
    cfg_dir = get_node_config_dir()
    safe_key = ''.join(ch if ch.isalnum() else '_' for ch in key)
    id_file = cfg_dir / f"node_{safe_key}.id"
    if id_file.exists():
        val = id_file.read_text(encoding='utf-8').strip()
        if val:
            return val
    host = ''.join(ch if ch.isalnum() else '-' for ch in (socket.gethostname()[:10] or 'HOST').upper())
    nid = f"NODE-{host}-{hashlib.sha256(f'{key}:{time.time()}'.encode()).hexdigest()[:6].upper()}"
    id_file.write_text(nid, encoding='utf-8')
    return nid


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
            user = getpass.getuser()
        except Exception:
            user = 'root'
        for base_path in [f'/media/{user}', '/media', f'/run/media/{user}']:
            if os.path.exists(base_path):
                try:
                    for item in os.listdir(base_path):
                        path = os.path.join(base_path, item)
                        if os.path.isdir(path) and not item.startswith('.'):
                            _add_drive(path, f"{item} (Removable)")
                except Exception:
                    pass

    internal_home = os.path.expanduser('~/MyCloudClouds')
    try:
        os.makedirs(internal_home, exist_ok=True)
    except Exception:
        pass
    if os.path.exists(internal_home) and os.access(internal_home, os.W_OK):
        _add_drive(internal_home, f"Internal Disk ({internal_home})")

    internal_docs = os.path.expanduser('~/Documents/MyCloud')
    docs_root = os.path.expanduser('~/Documents')
    if os.path.exists(docs_root) and os.access(docs_root, os.W_OK):
        _add_drive(internal_docs, f"Internal Disk — Documents ({internal_docs})")

    return drives


def resolve_safe_path(storage_root, relative_path):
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


def compute_sha256(filepath):
    sha256 = hashlib.sha256()
    try:
        with open(filepath, 'rb') as f:
            for chunk in iter(lambda: f.read(65536), b''):
                sha256.update(chunk)
        return sha256.hexdigest()
    except Exception:
        return ""


class PendriveRelayNode:
    def __init__(self, server_url, mode, username, password, storage_dir=None, device_name=None, device_type="Desktop"):
        self.server_url = server_url.rstrip('/')
        self.mode = mode  # 'admin' or 'user'
        self.username = username
        self.password = password
        self.storage_dir = os.path.abspath(os.path.expanduser(storage_dir)) if storage_dir else None
        self.device_name = device_name or f"{socket.gethostname() or username}"
        self.device_type = device_type
        self.node_id = load_or_create_node_id(f"{mode}_{username}_{self.device_name}")
        self.device_identifier = None
        self.token = None
        self.clouds = []
        self.session = requests.Session()
        self.is_running = False

    def auth_headers(self):
        return {"Authorization": f"Bearer {self.token}"} if self.token else {}

    def authenticate(self):
        if self.mode == 'user':
            # Login & register user device first so user device_identifier is synced
            r = self.session.post(
                f"{self.server_url}/api/user/login",
                json={"username": self.username, "password": self.password},
                timeout=15
            )
            if r.status_code != 200 or not r.json().get('success'):
                print(f"[Node] User login failed: {r.text}")
                return False

            if self.storage_dir:
                os.makedirs(self.storage_dir, exist_ok=True)
                dr = self.session.post(
                    f"{self.server_url}/api/devices",
                    json={
                        "device_name": self.device_name,
                        "device_type": self.device_type,
                        "storage_root": self.storage_dir
                    },
                    timeout=15
                )
                if dr.status_code in (200, 201):
                    self.device_identifier = dr.json().get('device_identifier')
                    self.node_id = self.device_identifier or self.node_id

        drives = list_usb_drives()
        r = self.session.post(
            f"{self.server_url}/api/node/auth",
            json={
                "mode": self.mode,
                "username": self.username,
                "password": self.password,
                "node_name": self.device_name,
                "node_id": self.node_id,
                "platform": sys.platform,
                "drives": drives
            },
            timeout=15
        )
        if r.status_code != 200 or not r.json().get('success'):
            print(f"[Node] Relay auth failed: {r.text}")
            return False

        res = r.json()
        self.node_id = res['node_id']
        self.token = res['token']
        self.clouds = res.get('clouds', [])
        if res.get('chunk_size'):
            global RELAY_CHUNK_SIZE
            RELAY_CHUNK_SIZE = int(res['chunk_size'])
        print(f"[Node] Connected to Central Hub: {self.server_url}")
        print(f"[Node] Node ID: {self.node_id} (mode={self.mode})")
        return True

    def get_active_clouds(self):
        active = []
        for c in self.clouds:
            spath = c.get('storage_path')
            if spath and os.path.exists(spath) and os.access(spath, os.W_OK):
                active.append(c['name'])
        return active

    def send_heartbeat(self):
        drives = list_usb_drives()
        active_clouds = self.get_active_clouds() if self.mode == 'admin' else []
        device_ids = [self.device_identifier] if self.device_identifier else []

        try:
            r = self.session.post(
                f"{self.server_url}/api/node/heartbeat",
                headers=self.auth_headers(),
                json={
                    "drives": drives,
                    "active_clouds": active_clouds,
                    "device_identifiers": device_ids
                },
                timeout=10
            )
            if r.status_code == 200:
                res = r.json()
                if 'clouds' in res and self.mode == 'admin':
                    self.clouds = res['clouds']
            elif r.status_code == 401:
                print("[Node] Token expired, re-authenticating...")
                self.authenticate()
        except Exception as e:
            print(f"[Node] Heartbeat warning: {e}")

    def sync_metadata(self):
        if self.mode == 'user' and self.storage_dir and os.path.exists(self.storage_dir):
            files_meta = []
            for root, _, files in os.walk(self.storage_dir):
                for filename in files:
                    if filename.startswith('.'):
                        continue
                    full_path = os.path.join(root, filename)
                    rel_path = os.path.relpath(full_path, self.storage_dir).replace('\\', '/')
                    try:
                        files_meta.append({
                            "name": filename,
                            "relative_path": rel_path,
                            "size": os.path.getsize(full_path),
                            "hash": compute_sha256(full_path)
                        })
                    except Exception:
                        pass
            try:
                self.session.post(
                    f"{self.server_url}/api/files/sync",
                    json={"device_identifier": self.device_identifier, "files": files_meta},
                    timeout=20
                )
            except Exception as e:
                print(f"[Node] Device sync error: {e}")

        elif self.mode == 'admin':
            for c in self.clouds:
                spath = c.get('storage_path')
                if not spath or not os.path.exists(spath):
                    continue
                files_meta = []
                for root, _, files in os.walk(spath):
                    for filename in files:
                        if filename.startswith('.'):
                            continue
                        full_path = os.path.join(root, filename)
                        rel_path = os.path.relpath(full_path, spath).replace('\\', '/')
                        parts = rel_path.split('/')
                        uploaded_by = parts[0] if len(parts) > 1 else self.username
                        orig_name = filename.split('_', 1)[1] if len(filename) > 9 and '_' in filename[:10] else filename
                        try:
                            files_meta.append({
                                "relative_path": rel_path,
                                "original_name": orig_name,
                                "uploaded_by": uploaded_by,
                                "size": os.path.getsize(full_path),
                                "hash": compute_sha256(full_path)
                            })
                        except Exception:
                            pass
                if files_meta:
                    try:
                        self.session.post(
                            f"{self.server_url}/api/node/sync-cloud-files",
                            headers=self.auth_headers(),
                            json={"cloud_name": c['name'], "files": files_meta},
                            timeout=20
                        )
                    except Exception as e:
                        print(f"[Node] Cloud sync error ({c['name']}): {e}")

    def handle_job(self, job):
        job_id = job['job_id']
        jtype = job['job_type']
        storage_root = job.get('storage_root') or self.storage_dir
        rel_path = job.get('relative_path') or ''
        print(f"[Node] Executing {jtype} job {job_id} -> {rel_path or storage_root}")

        try:
            if jtype == 'CREATE_CLOUD_DIR':
                storage_root = os.path.expanduser(storage_root)
                parent = os.path.dirname(storage_root)
                is_unmounted_usb = (
                    parent.startswith('/Volumes/') or parent.startswith('/media/') or parent.startswith('/run/media/')
                ) and not os.path.exists(parent)
                if is_unmounted_usb:
                    raise RuntimeError(f"External drive not mounted on host: {parent}")
                os.makedirs(storage_root, exist_ok=True)
                cloud_name = job.get('cloud_name')
                if cloud_name and not any(c.get('name') == cloud_name for c in self.clouds):
                    self.clouds.append({'name': cloud_name, 'storage_path': storage_root})
                self.session.post(
                    f"{self.server_url}/api/node/job/{job_id}/complete",
                    headers=self.auth_headers(),
                    json={},
                    timeout=10
                )
                self.send_heartbeat()
                return

            if jtype == 'DELETE':
                target = resolve_safe_path(storage_root, rel_path)
                if target and os.path.exists(target):
                    os.remove(target)
                self.session.post(
                    f"{self.server_url}/api/node/job/{job_id}/complete",
                    headers=self.auth_headers(),
                    json={},
                    timeout=10
                )
                return

            if jtype == 'UPLOAD':
                target = resolve_safe_path(storage_root, rel_path)
                if not target:
                    raise RuntimeError("Illegal target path")
                os.makedirs(os.path.dirname(target), exist_ok=True)
                total_chunks = max(1, int(job.get('total_chunks', 1)))
                total_size = int(job.get('total_size', 0))
                chunk_stride = int(job.get('chunk_size') or RELAY_CHUNK_SIZE)
                part_path = target + '.part'
                file_lock = threading.Lock()

                with open(part_path, 'wb') as pf:
                    if total_size > 0:
                        pf.seek(total_size - 1)
                        pf.write(b'\x00')

                def _fetch_and_write(c_idx):
                    cr = self.session.get(
                        f"{self.server_url}/api/node/job/{job_id}/chunk/{c_idx}",
                        headers=self.auth_headers(),
                        timeout=60
                    )
                    if cr.status_code != 200:
                        raise RuntimeError(f"Failed fetching chunk {c_idx}: {cr.status_code}")
                    data = cr.content
                    with file_lock:
                        with open(part_path, 'r+b') as pf:
                            pf.seek(c_idx * chunk_stride)
                            pf.write(data)
                    return len(data)

                if total_chunks == 1:
                    total_written = _fetch_and_write(0)
                else:
                    total_written = 0
                    with ThreadPoolExecutor(max_workers=min(4, total_chunks)) as pool:
                        for nbytes in pool.map(_fetch_and_write, range(total_chunks)):
                            total_written += nbytes

                if os.path.getsize(part_path) != total_written:
                    with open(part_path, 'r+b') as pf:
                        pf.truncate(total_written)

                sha256_hash = compute_sha256(part_path)
                os.replace(part_path, target)
                self.session.post(
                    f"{self.server_url}/api/node/job/{job_id}/complete",
                    headers=self.auth_headers(),
                    json={
                        "size": total_written,
                        "hash": sha256_hash,
                        "relative_path": rel_path
                    },
                    timeout=20
                )
                print(f"[Node] Saved to storage: {target} ({total_written} bytes)")
                return

            if jtype == 'DOWNLOAD':
                target = resolve_safe_path(storage_root, rel_path)
                if not target or not os.path.exists(target):
                    raise RuntimeError(f"File missing on storage: {rel_path}")
                total_size = os.path.getsize(target)
                chunk_stride = int(job.get('chunk_size') or RELAY_CHUNK_SIZE)
                total_chunks = max(1, (total_size + chunk_stride - 1) // chunk_stride) if total_size > 0 else 1
                read_lock = threading.Lock()

                def _read_and_push(c_idx):
                    with read_lock:
                        with open(target, 'rb') as in_f:
                            in_f.seek(c_idx * chunk_stride)
                            c_bytes = in_f.read(chunk_stride)
                    pr = self.session.post(
                        f"{self.server_url}/api/node/job/{job_id}/chunk?index={c_idx}",
                        headers={**self.auth_headers(), "Content-Type": "application/octet-stream"},
                        data=c_bytes,
                        timeout=60
                    )
                    if pr.status_code != 200:
                        raise RuntimeError(f"Failed pushing chunk {c_idx}: {pr.status_code}")

                if total_chunks == 1:
                    _read_and_push(0)
                else:
                    with ThreadPoolExecutor(max_workers=min(4, total_chunks)) as pool:
                        list(pool.map(_read_and_push, range(total_chunks)))
                self.session.post(
                    f"{self.server_url}/api/node/job/{job_id}/complete",
                    headers=self.auth_headers(),
                    json={"total_chunks": total_chunks, "total_size": total_size},
                    timeout=20
                )
                print(f"[Node] Streamed {total_size} bytes ({total_chunks} chunks) from storage.")
                return

        except Exception as e:
            print(f"[Node] Job {job_id} failed: {e}")
            try:
                self.session.post(
                    f"{self.server_url}/api/node/job/{job_id}/fail",
                    headers=self.auth_headers(),
                    json={"error": str(e)},
                    timeout=10
                )
            except Exception:
                pass

    def run(self):
        if not self.authenticate():
            sys.exit(1)

        self.is_running = True

        def heartbeat_loop():
            while self.is_running:
                self.send_heartbeat()
                time.sleep(8)

        def sync_loop():
            while self.is_running:
                self.sync_metadata()
                time.sleep(45)

        threading.Thread(target=heartbeat_loop, daemon=True).start()
        threading.Thread(target=sync_loop, daemon=True).start()

        print("\n====================================================")
        print("   MyCloud Zero-Tunnel Pendrive Agent ACTIVE!       ")
        print(f"   Central Hub : {self.server_url}")
        print(f"   Mode        : {self.mode.upper()} ({self.username})")
        print(f"   Node ID     : {self.node_id}")
        if self.storage_dir:
            print(f"   Storage Dir : {self.storage_dir}")
        else:
            print(f"   Clouds      : {[c['name'] for c in self.clouds]}")
        print("====================================================\n")
        print("Press Ctrl+C to stop.\n")

        try:
            while self.is_running:
                try:
                    pr = self.session.get(
                        f"{self.server_url}/api/node/poll?wait=3",
                        headers=self.auth_headers(),
                        timeout=15
                    )
                    if pr.status_code == 200:
                        job = pr.json().get('job')
                        if job:
                            self.handle_job(job)
                            continue
                    elif pr.status_code == 401:
                        self.authenticate()
                except Exception as e:
                    print(f"[Node] Poll warning: {e}")
                    time.sleep(0.5)
                time.sleep(0.05)
        except KeyboardInterrupt:
            print("\n[Node] Shutting down pendrive agent...")
            self.is_running = False


def main():
    parser = argparse.ArgumentParser(description="MyCloud Zero-Tunnel Pendrive Agent")
    parser.add_argument("--server", required=True, help="Single Vercel/Hub URL (e.g. https://mycloud.vercel.app)")
    parser.add_argument("--admin", help="Admin username (serves all active pendrive clouds for this admin)")
    parser.add_argument("--username", help="User username (serves personal storage folder/pendrive)")
    parser.add_argument("--password", required=True, help="Admin or User password")
    parser.add_argument("--dir", default="~/MyCloudStorage", help="Local storage directory path (for --username mode)")
    parser.add_argument("--device-name", default=None, help="Display name for this laptop/pendrive node")
    parser.add_argument("--device-type", default="Desktop", help="Device type (MacBook, Desktop, Linux)")

    args = parser.parse_args()
    if args.admin:
        mode = 'admin'
        account = args.admin
        storage_dir = None
    elif args.username:
        mode = 'user'
        account = args.username
        storage_dir = args.dir
    else:
        parser.error("Provide either --admin <admin_user> or --username <user>")
        return

    node = PendriveRelayNode(
        server_url=args.server,
        mode=mode,
        username=account,
        password=args.password,
        storage_dir=storage_dir,
        device_name=args.device_name,
        device_type=args.device_type
    )
    node.run()


if __name__ == '__main__':
    main()
