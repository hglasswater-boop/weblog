from flask import Flask, render_template, jsonify, request
from flask_socketio import SocketIO, emit, join_room, leave_room
from . import config
from . import paths
from . import settings_db
import os
import sys
import threading
import io
import time
import logging
import logging.handlers
from logging.handlers import RotatingFileHandler as _RotatingFileHandler
from queue import Empty, Full, Queue
import atexit
from .backup_manager import BackupManager
from .batch_move_coordinator import BackupBatchMoveCoordinator
from .restore_manager import RestoreManager
from .manifest import LocalManifestRepository, ManifestManager, assert_no_legacy_manifests
from .manifest.storage import require_jsonl_manifest_path, preferred_manifest_paths, first_manifest_file_path
from .api import GitHubAPI
from . import ui_state
from .web_settings import register_runtime_settings

import string
import ctypes
import re
from datetime import datetime, timedelta, timezone
import json
import psutil
from typing import Any, Optional, cast

app_config = config.load_config()

app = Flask(__name__, static_url_path='/static')
app.config.update(app_config)
app.config['SEND_FILE_MAX_AGE_DEFAULT'] = 0

# Keep Socket.IO same-origin by default. External access can still be enabled by
# explicitly binding the HTTP server to a LAN address, but cross-origin browser
# clients are not accepted implicitly.
socketio: Any = cast(Any, SocketIO)(app, allow_eio3=True)


def run_socketio_server(host='127.0.0.1', port=5000, debug=False, allow_unsafe_werkzeug=False):
    """Socket.IO サーバーを起動する。

    Windows では debug 時の自動リローダーを無効化し、
    終了時に発生しやすい WinError 10038 のノイズを抑制する。
    """
    assert_no_legacy_manifests(paths.manifests_repo_dir())
    use_reloader = bool(debug and os.name != 'nt')
    if debug and os.name == 'nt':
        logging.getLogger(__name__).info(
            "Windows環境のため、debugモードでも自動リローダーを無効化して起動します。"
        )

    socketio.run(
        app,
        host=host,
        port=port,
        debug=debug,
        use_reloader=use_reloader,
        allow_unsafe_werkzeug=allow_unsafe_werkzeug,
    )


@app.after_request
def add_no_cache_headers(response):
    path = request.path or ''

    is_media_preview = path.startswith('/api/storage/preview')
    should_disable_cache = (
        path == '/'
        or path == '/storage'
        or path.startswith('/api/')
        or path.startswith('/status')
        or (path.startswith('/static/') and (path.endswith('.js') or path.endswith('.css')))
    )

    if should_disable_cache and not is_media_preview:
        response.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        response.headers['Pragma'] = 'no-cache'
        response.headers['Expires'] = '0'

    return response


# Global state
task_lock = threading.Lock()
is_running = False
task_stop_event = threading.Event()
task_logs = []
current_task = None
progress_event_queue = Queue(maxsize=500)
relay_thread_instance = None
relay_thread_stop = threading.Event()
backup_deletion_confirmation_event = threading.Event()
pending_backup_deletion_confirmation = {
    "waiting": False,
    "source_dir": None,
    "candidates": [],
    "approved_deletions": [],
    "cloud_only_paths": [],
}
backup_move_confirmation_event = threading.Event()
pending_backup_move_confirmation = {
    "waiting": False,
    "groups": [],
    "approved_group_ids": [],
}

HASHING_PROGRESS_DEFAULTS = {
    "hashing_files": False,
    "hashing_phase": None,
    "hashing_current": 0,
    "hashing_total": 0,
    "hashing_current_path": None,
    "hashing_file_processed_bytes": 0,
    "hashing_file_total_bytes": 0,
    "hashing_processed_bytes": 0,
    "hashing_total_bytes": 0,
    "hashing_speed_bps": 0,
    "hashing_elapsed_seconds": 0,
    "hashing_eta_seconds": None,
    "hashing_reused_files": 0,
    "hashing_file_checkpointed": False,
}

PREPARATION_PROGRESS_DEFAULTS = {
    "preparation_active": False,
    "preparation_phase": None,
    "preparation_current": 0,
    "preparation_total": 0,
    "preparation_current_item": None,
    "preparation_item_count": 0,
    "preparation_completed": False,
    "preparation_message": None,
}

STAGE_PROGRESS_DEFAULTS = {
    "stage_active": False,
    "stage_id": None,
    "stage_number": 0,
    "stage_count": 11,
    "stage_label": None,
    "stage_current": 0,
    "stage_total": 0,
    "stage_current_item": None,
    "stage_detail": None,
    "stage_progress_detail": None,
}

progress_data = {
    "status": "IDLE",
    "total_files": 0,
    "processed_files": 0,
    "total_size": 0,
    "processed_size": 0,
    "elapsed_time": 0,
    "eta": "計算中...",
    "file_elapsed_time": "N/A",
    "file_eta": "N/A",
    "task_type": None,
    "current_source_dir": None,
    "current_source_index": 0,
    "total_source_dirs": 0,
    "workers": [],
    "max_workers": app_config.get('max_workers', 4),
    "waiting_deletion_confirmation": False,
    "pending_deletion_count": 0,
    "pending_deletion_source_dir": None,
    "waiting_move_confirmation": False,
    "pending_move_group_count": 0,
    **HASHING_PROGRESS_DEFAULTS,
    **PREPARATION_PROGRESS_DEFAULTS,
    **STAGE_PROGRESS_DEFAULTS,
}


class ThreadLogger(io.StringIO):
    def __init__(self, logger, level):
        super().__init__()
        self.logger = logger
        self.level = level
        self.line_buffer = ''

    def write(self, message):
        self.line_buffer += message
        if '\n' in self.line_buffer:
            lines = self.line_buffer.split('\n')
            for line in lines[:-1]:
                if line:
                    self.logger.log(self.level, line)
            self.line_buffer = lines[-1]
        return len(message)

    def flush(self):
        if self.line_buffer:
            self.logger.log(self.level, self.line_buffer)
            self.line_buffer = ''


class UIHandler(logging.Handler):
    def emit(self, record):
        global log_base_index
        log_entry = self.format(record)
        task_logs.append(log_entry + '\n')
        while len(task_logs) > 2000:
            task_logs.pop(0)
            log_base_index += 1
        try:
            progress_event_queue.put_nowait({'type': 'log', 'entry': log_entry + '\n'})
        except Full:
            # Log history is already retained in task_logs; dropping the relay
            # notification is acceptable when the coalescing queue is saturated.
            pass
        except Exception:
            self.handleError(record)


class ExcludeClientConnectionLogs(logging.Filter):
    """Keep Socket.IO connection diagnostics out of the user-facing log."""

    _PREFIXES = (
        "クライアントが接続しました:",
        "クライアントが切断しました:",
        "クライアント接続時に sid を取得できませんでした。",
        "クライアント切断時に sid を取得できませんでした。",
    )

    def filter(self, record):
        return not record.getMessage().startswith(self._PREFIXES)


class MinLevelFilter(logging.Filter):
    def __init__(self, level):
        super().__init__()
        self.level = level

    def filter(self, record):
        return record.levelno >= self.level


class WindowsRotatingFileHandler(_RotatingFileHandler):
    """Windowsでのファイルロック問題に対処したRotatingFileHandler"""

    def doRollover(self):
        if self.stream:
            self.stream.close()

        max_retries = 5
        retry_delay = 0.1

        for attempt in range(max_retries):
            try:
                if self.backupCount > 0:
                    for i in range(self.backupCount - 1, 0, -1):
                        sfn = self.rotation_filename(f"{self.baseFilename}.{i}")
                        dfn = self.rotation_filename(f"{self.baseFilename}.{i + 1}")
                        if os.path.exists(sfn):
                            if os.path.exists(dfn):
                                os.remove(dfn)
                            os.rename(sfn, dfn)
                    dfn = self.rotation_filename(self.baseFilename + ".1")
                    if os.path.exists(dfn):
                        os.remove(dfn)
                    self.rotate(self.baseFilename, dfn)
                break
            except (OSError, PermissionError) as e:
                if attempt < max_retries - 1:
                    time.sleep(retry_delay)
                    retry_delay *= 2
                else:
                    print(
                        f"Warning: Log rotation failed after {max_retries} attempts: {e}",
                        file=sys.stderr,
                    )

        if not self.delay:
            self.stream = self._open()


JST = timezone(timedelta(hours=9), name='JST')


class JSTFormatter(logging.Formatter):
    """ログ時刻を日本時間(JST)で出力するFormatter。"""

    def format(self, record):
        record.thread_short = f"{record.thread % 1_000_000:06d}"
        return super().format(record)

    def formatTime(self, record, datefmt=None):
        dt = datetime.fromtimestamp(record.created, tz=JST)
        if datefmt:
            return dt.strftime(datefmt)
        return dt.strftime('%Y-%m-%d %H:%M:%S,%f')[:-3]


def setup_logging():
    global original_stdout, original_stderr
    original_stdout = sys.stdout
    original_stderr = sys.stderr

    os.makedirs(app_config['LOG_DIR'], exist_ok=True)

    log_formatter = JSTFormatter('%(asctime)s - %(levelname)s - %(thread_short)s - %(message)s')

    file_handler = WindowsRotatingFileHandler(
        app_config['LOG_FILE'],
        maxBytes=app_config['MAX_LOG_SIZE'],
        backupCount=app_config['MAX_LOG_COUNT'],
        encoding='utf-8',
    )
    file_handler.setFormatter(log_formatter)
    file_handler.setLevel(logging.INFO)

    error_file_handler = WindowsRotatingFileHandler(
        app_config['ERROR_LOG_FILE'],
        maxBytes=app_config['MAX_LOG_SIZE'],
        backupCount=app_config['MAX_LOG_COUNT'],
        encoding='utf-8',
    )
    error_file_handler.setFormatter(log_formatter)
    error_file_handler.setLevel(logging.ERROR)
    error_file_handler.addFilter(MinLevelFilter(logging.ERROR))

    stream_handler = logging.StreamHandler(original_stdout)
    stream_handler.setFormatter(log_formatter)

    ui_handler = UIHandler()
    ui_handler.setFormatter(log_formatter)
    ui_handler.addFilter(ExcludeClientConnectionLogs())

    log_queue = Queue(-1)
    queue_handler = logging.handlers.QueueHandler(log_queue)
    handlers = [file_handler, error_file_handler, stream_handler, ui_handler]
    listener = logging.handlers.QueueListener(log_queue, *handlers)

    root_logger = logging.getLogger()
    root_logger.setLevel(logging.INFO)
    if root_logger.hasHandlers():
        root_logger.handlers.clear()
    root_logger.addHandler(queue_handler)

    listener.start()
    atexit.register(listener.stop)

    logging.getLogger('werkzeug').setLevel(logging.ERROR)


def _require_config_string(value: Optional[str], setting_name: str) -> str:
    if not value:
        raise ValueError(f"{setting_name} が設定されていません。")
    return value


def _get_repo_owner() -> str:
    return _require_config_string(config.REPO_OWNER, 'repo_owner')


def _get_github_token() -> str:
    return _require_config_string(config.GITHUB_TOKEN, 'github_token')


def _get_socket_sid() -> Optional[str]:
    sid = getattr(request, 'sid', None)
    if isinstance(sid, str) and sid:
        return sid

    environ_sid = request.environ.get('socketio.sid')
    if isinstance(environ_sid, str) and environ_sid:
        return environ_sid

    return None


def _resolve_manifest_file_name(manifest_file_name: Optional[str] = None, dir_name: Optional[str] = None) -> Optional[str]:
    """manifestファイル名を統一的かつ安全に解決する。"""
    if manifest_file_name:
        if not isinstance(manifest_file_name, str):
            return None
        normalized = manifest_file_name.replace('\\', '/')
        if (
            not normalized
            or normalized.startswith('/')
            or '/' in normalized
            or normalized in {'.', '..'}
            or '\x00' in normalized
            or re.match(r'^[A-Za-z]:', normalized)
        ):
            return None
        try:
            require_jsonl_manifest_path(normalized)
        except (ValueError, TypeError):
            return None
        return normalized

    if not dir_name:
        return None

    from pykakasi import kakasi
    kks = kakasi()
    result = kks.convert(dir_name)
    romaji_name = "".join([item['hepburn'] for item in result])
    candidate = f"manifest-{romaji_name}.jsonl"
    normalized = candidate.replace('\\', '/')
    if '/' in normalized or '\x00' in normalized:
        return None
    try:
        require_jsonl_manifest_path(normalized)
    except (ValueError, TypeError):
        return None
    return normalized


def _split_manifest_path(path: Optional[str]) -> list[str]:
    normalized = (path or "").replace('\\', '/')
    return [part for part in normalized.split('/') if part]


def _build_manifest_tree(manifest_files: Any) -> tuple[list[dict[str, Any]], dict[str, int]]:
    root_nodes = {}
    total_files = 0

    raw_paths = manifest_files.keys() if hasattr(manifest_files, "keys") else manifest_files
    for raw_path in raw_paths:
        parts = _split_manifest_path(raw_path)
        if not parts:
            continue

        total_files += 1
        dir_parts = parts[:-1] if len(parts) > 1 else parts

        current = root_nodes
        path_acc = []
        for part in dir_parts:
            path_acc.append(part)
            node_path = '/'.join(path_acc)
            if part not in current:
                current[part] = {
                    "name": part,
                    "path": node_path,
                    "file_count": 0,
                    "children_map": {},
                }
            current = current[part]["children_map"]

        if dir_parts:
            leaf_name = dir_parts[-1]
            parent_map = root_nodes
            for part in dir_parts[:-1]:
                parent_map = parent_map[part]["children_map"]
            parent_map[leaf_name]["file_count"] += 1

    def finalize(node_map):
        output_nodes = []
        total_node_count = 0
        for name in sorted(node_map.keys()):
            node = node_map[name]
            children, child_count = finalize(node["children_map"])
            subtree_file_count = node["file_count"] + sum(child["total_files"] for child in children)
            output_nodes.append({
                "name": node["name"],
                "path": node["path"],
                "file_count": node["file_count"],
                "total_files": subtree_file_count,
                "children": children,
            })
            total_node_count += 1 + child_count
        return output_nodes, total_node_count

    roots, total_nodes = finalize(root_nodes)
    return roots, {"total_nodes": total_nodes, "total_files": total_files}


def _get_state_file_path(manifest_file_name: Optional[str] = None, dir_name: Optional[str] = None) -> Optional[str]:
    manifest_file_name = _resolve_manifest_file_name(manifest_file_name, dir_name)
    if not manifest_file_name:
        return None

    cache_dir = os.path.realpath(str(paths.restore_dir()))
    candidate = os.path.realpath(os.path.join(cache_dir, f"{manifest_file_name}.state.json"))
    try:
        if os.path.commonpath([cache_dir, candidate]) != cache_dir:
            return None
    except ValueError:
        return None
    return candidate


original_stdout = None
original_stderr = None

setup_logging()

client_log_indices = {}
log_base_index = 0


def relay_thread_worker():
    """Background thread that relays progress updates and logs to Socket.IO clients."""
    global progress_data, client_log_indices, log_base_index
    last_coalesce_time = time.time()
    update_count = 0

    while not relay_thread_stop.is_set():
        try:
            has_items = False

            try:
                while True:
                    event = progress_event_queue.get(timeout=0.05)
                    has_items = True
                    if event.get('type') == 'progress':
                        with task_lock:
                            progress_data.update(event.get('data', {}))
                    elif event.get('type') == 'log':
                        pass
            except Empty:
                pass

            if time.time() - last_coalesce_time >= 0.05 or has_items:
                with task_lock:
                    response_data = progress_data.copy()
                    current_log_index = log_base_index + len(task_logs)
                    response_data["log_index"] = current_log_index

                    for sid in list(client_log_indices.keys()):
                        last_index = client_log_indices.get(sid, log_base_index - 1)
                        relative_start = last_index - log_base_index + 1
                        if relative_start < 0:
                            relative_start = 0

                        new_logs = task_logs[relative_start:]

                        try:
                            client_response = response_data.copy()
                            if new_logs:
                                client_response['new_logs'] = new_logs
                                client_log_indices[sid] = current_log_index - 1

                            update_count += 1
                            if update_count % 100 == 0 or new_logs:
                                logging.debug(
                                    "Relay thread sending update to %s: status=%s, new_logs=%d",
                                    sid,
                                    response_data.get('status'),
                                    len(new_logs) if new_logs else 0,
                                )

                            socketio.emit('progress_update', client_response, room=sid)
                        except Exception as e:
                            logging.error(f"Error emitting progress_update to {sid}: {e}", exc_info=True)

                last_coalesce_time = time.time()
        except Exception:
            logging.exception("Relay thread failed while processing progress events")
            relay_thread_stop.wait(0.05)


def update_progress(progress):
    try:
        progress_event_queue.put_nowait({'type': 'progress', 'data': progress})
    except Full:
        # Progress is coalesced; dropping an intermediate update is expected.
        pass
    except Exception:
        logging.exception("Failed to enqueue progress update")


def start_relay_thread():
    global relay_thread_instance, relay_thread_stop
    relay_thread_stop.clear()
    relay_thread_instance = threading.Thread(target=relay_thread_worker, daemon=True)
    relay_thread_instance.start()
    logging.info("Relay thread started")


def stop_relay_thread():
    global relay_thread_stop, relay_thread_instance
    relay_thread_stop.set()
    if relay_thread_instance:
        relay_thread_instance.join(timeout=2)
        relay_thread_instance = None


start_relay_thread()
atexit.register(stop_relay_thread)


def get_drives():
    configured = os.getenv('CONTAINER_DRIVES', '').strip()
    if configured:
        drives = []
        for raw in configured.split(','):
            path = raw.strip()
            if path and os.path.isdir(path):
                drives.append(path)
        if drives:
            return sorted(list(dict.fromkeys(drives)))

    if os.name == 'nt':
        drives = []
        bitmask = ctypes.windll.kernel32.GetLogicalDrives()
        for letter in string.ascii_uppercase:
            if bitmask & 1:
                drives.append(letter + ":\\")
            bitmask >>= 1
        return drives

    partitions = psutil.disk_partitions()
    excluded = {'/etc/hostname', '/etc/hosts', '/etc/resolv.conf'}
    candidates = {
        p.mountpoint
        for p in partitions
        if p.mountpoint and p.mountpoint not in excluded and os.path.isdir(p.mountpoint)
    }
    return sorted(list(candidates))


def count_files_in_directory(path):
    total_files = 0
    try:
        for entry in os.scandir(path):
            try:
                name = entry.name or ''
            except Exception:
                name = ''
            if entry.is_dir():
                if config.is_excluded_dir(name):
                    continue
                total_files += count_files_in_directory(entry.path)
            else:
                total_files += 1
    except OSError:
        pass
    return total_files


def _extract_target_paths_from_payload(data):
    target_paths = []
    if not isinstance(data, dict):
        return target_paths, None

    has_paths = 'paths' in data
    has_path = 'path' in data

    if has_paths and has_path:
        return None, 'pathとpathsの両方は指定できません'

    if has_paths:
        paths_value = data.get('paths')
        if not isinstance(paths_value, list):
            return None, 'pathsは配列で指定してください'
        target_paths = [p for p in paths_value if p and isinstance(p, str)]
    elif has_path:
        path_value = data.get('path')
        if path_value and isinstance(path_value, str):
            target_paths = [path_value]

    return target_paths, None


def _is_container_drive_mode():
    configured = os.getenv('CONTAINER_DRIVES', '').strip()
    return bool(configured) or os.path.isdir('/host')


def _normalize_source_path(path):
    if not isinstance(path, str):
        return path

    raw = path.strip()
    if not raw:
        return raw

    if re.match(r'^/host/[A-Za-z](?:/.*)?$', raw):
        return os.path.normpath(raw)

    if _is_container_drive_mode():
        m = re.match(r'^([A-Za-z]):[\\/]*(.*)$', raw)
        if m:
            drive = m.group(1).lower()
            rest = (m.group(2) or '').replace('\\', '/').lstrip('/')
            converted = f"/host/{drive}" + (f"/{rest}" if rest else "")
            return os.path.normpath(converted)

    return os.path.normpath(raw)


def _normalize_source_paths(path_values):
    normalized = []
    for value in path_values:
        if not isinstance(value, str):
            continue
        converted = _normalize_source_path(value)
        if converted:
            normalized.append(converted)
    return normalized


def _resolve_source_dirs(target_paths):
    if target_paths:
        values = target_paths if isinstance(target_paths, list) else [target_paths]
        return _normalize_source_paths(values)
    if hasattr(config, 'SOURCE_DIRS') and config.SOURCE_DIRS:
        return _normalize_source_paths(config.SOURCE_DIRS)
    return []


def _run_scoped_backup_operation(operation: dict[str, Any]) -> None:
    """Run the explicit selected-file API while sharing normal task coordination."""
    global is_running
    operation_id = operation["operation_id"]
    try:
        github_token = _get_github_token()
        repo_owner = _get_repo_owner()
        task_stop_event.clear()
        source_root = operation.get("source_root")
        if operation["action"] in {"replace", "resume_upload"}:
            journal_path = paths.cache_dir() / "scoped-backup-operations" / f"{operation_id}.json"
            with open(journal_path, "r", encoding="utf-8") as stream:
                journal = json.load(stream)
            source_root = journal.get("source_root")
        manager = BackupManager(
            source_root,
            token=github_token,
            owner=repo_owner,
            stop_event=task_stop_event,
            progress_callback=update_progress,
        )
        if operation["action"] in {"upload", "resume_upload"}:
            result = manager.run_scoped_upload(
                operation_id=operation_id,
                source_root=source_root,
                manifest_file_name=operation["manifest_file_name"],
                exclude_marina=True,
                files=operation["files"],
                replacements=operation["replacements"],
                resume=operation["action"] == "resume_upload",
            )
        else:
            result = manager.run_scoped_replace(
                operation_id=operation_id,
                exclude_marina=True,
            )
        progress_data["scoped_result"] = {"status": "completed", **result}
        logging.info("Scoped backup operation completed: %s", operation_id)
    except Exception as exc:
        logging.error("Scoped backup operation failed (%s): %s", operation_id, exc, exc_info=True)
        progress_data["scoped_result"] = {
            "status": "error",
            "operation_id": operation_id,
            "phase": operation["action"],
            "message": str(exc),
        }
        try:
            journal_path = paths.cache_dir() / "scoped-backup-operations" / f"{operation_id}.json"
            if journal_path.is_file():
                with open(journal_path, "r", encoding="utf-8") as stream:
                    journal = json.load(stream)
                if journal.get("phase") not in {
                    "unlink_push_rollback_pending", "unlink_remote_commit_cleanup_pending"
                }:
                    journal["phase"] = "failed"
                journal["error"] = str(exc)[:1000]
                journal["updated_at"] = datetime.now(timezone.utc).isoformat()
                from .scoped_backup import atomic_write_json
                atomic_write_json(journal_path, journal)
        except Exception:
            logging.exception("Could not persist scoped operation failure state")
    finally:
        try:
            from . import web_storage
            if web_storage._storage_lock.locked():
                web_storage._storage_lock.release()
        except Exception:
            logging.exception("Could not release scoped backup storage lock")
        with task_lock:
            is_running = False
            progress_data["status"] = "IDLE"
            progress_data["current_source_dir"] = None
            progress_data["scoped_operation_phase"] = None


def _start_scoped_operation(operation: dict[str, Any]):
    global is_running, current_task
    from . import web_storage

    if not web_storage._storage_lock.acquire(blocking=False):
        return jsonify({"status": "error", "message": "別のファイル管理処理が実行中です。"}), 409
    with task_lock:
        if is_running:
            web_storage._storage_lock.release()
            return jsonify({"status": "error", "message": "別のバックアップまたは復元処理が実行中です。"}), 409
        task_stop_event.clear()
        is_running = True
        progress_data.update({
            "status": "RUNNING",
            "task_type": "scoped_backup",
            "current_source_dir": operation.get("source_root"),
            "scoped_operation_id": operation["operation_id"],
            "scoped_operation_phase": operation["action"],
            "scoped_result": None,
            "total_files": len(operation.get("files", [])) or 1,
            "processed_files": 0,
        })
        current_task = threading.Thread(
            target=_run_scoped_backup_operation,
            args=(operation,),
            daemon=True,
            name=f"scoped-backup-{operation['operation_id'][:8]}",
        )
        current_task.start()
    return jsonify({
        "status": "started",
        "operation_id": operation["operation_id"],
        "selected_count": len(operation.get("files", [])),
    }), 202


def _pending_scoped_unlink_journals() -> list[dict[str, str]]:
    journal_dir = paths.cache_dir() / "scoped-backup-operations"
    pending = []
    if not journal_dir.exists():
        return pending
    for path in journal_dir.glob("*.json"):
        try:
            with open(path, "r", encoding="utf-8") as stream:
                operation = json.load(stream)
        except Exception as exc:
            raise RuntimeError("A scoped operation journal cannot be read; manifest-changing work is blocked.") from exc
        if operation.get("phase") in {"unlink_push_rollback_pending", "unlink_remote_commit_cleanup_pending"}:
            pending.append({
                "operation_id": str(operation.get("operation_id", path.stem)),
                "phase": str(operation.get("phase")),
            })
    return pending


@app.route('/api/backup/scoped-operation/<operation_id>', methods=['GET'])
def get_scoped_operation(operation_id: str):
    if not re.fullmatch(r"[0-9a-f]{32}", operation_id):
        return jsonify({"status": "error", "message": "A lowercase UUID operation_id is required."}), 400
    if (
        progress_data.get("task_type") == "scoped_backup"
        and progress_data.get("scoped_operation_id") == operation_id
        and progress_data.get("status") == "RUNNING"
    ):
        return jsonify({
            "operation_id": operation_id,
            "status": "running",
            "phase": progress_data.get("scoped_operation_phase"),
        })
    journal_path = paths.cache_dir() / "scoped-backup-operations" / f"{operation_id}.json"
    if not journal_path.is_file():
        return jsonify({"status": "error", "message": "Scoped operation was not found."}), 404
    try:
        with open(journal_path, "r", encoding="utf-8") as stream:
            operation = json.load(stream)
    except Exception:
        return jsonify({"status": "error", "message": "Scoped operation journal is unreadable."}), 500
    if operation.get("operation_id") != operation_id:
        return jsonify({"status": "error", "message": "Scoped operation journal identity mismatch."}), 409
    phase = operation.get("phase")
    state = "uploaded" if phase == "uploaded" else "completed" if phase == "replaced" else "error" if phase in {
        "failed", "unlink_push_failed_rolled_back", "unlink_push_rollback_pending", "unlink_remote_commit_cleanup_pending"
    } else "pending"
    result = operation.get("result")
    safe_result = None
    if isinstance(result, dict):
        # Paths and local source locations are intentionally omitted from this status view.
        safe_result = {key: value for key, value in result.items() if key not in {
            "selected_paths", "replacement_paths", "source_root", "source_path"
        }}
    response = {
        "operation_id": operation_id,
        "status": state,
        "phase": phase,
        "action": operation.get("action"),
        "result": safe_result,
        "error": operation.get("error"),
        "unlink_push_outcome": operation.get("unlink_push_outcome"),
        "updated_at": operation.get("updated_at"),
    }
    return jsonify(response)


def _reject_if_scoped_unlink_pending():
    try:
        pending = _pending_scoped_unlink_journals()
    except RuntimeError as exc:
        return jsonify({"status": "error", "message": str(exc)}), 409
    if pending:
        return jsonify({
            "status": "error",
            "message": "A scoped manifest unlink has an unresolved push outcome; backup or restore is blocked.",
            "pending_scoped_operations": pending,
        }), 409
    return None


@app.route('/api/backup/scoped-upload', methods=['POST'])
def start_scoped_upload():
    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        return jsonify({"status": "error", "message": "A JSON object is required."}), 400
    if data.get("exclude_marina") is not True:
        return jsonify({"status": "error", "message": "exclude_marina must be true."}), 400
    required = {"operation_id", "source_root", "manifest_file_name", "exclude_marina", "files", "replacements"}
    if set(data) != required:
        return jsonify({"status": "error", "message": "Scoped upload request fields are invalid."}), 400
    operation_id = data.get("operation_id")
    if not isinstance(operation_id, str) or not re.fullmatch(r"[0-9a-f]{32}", operation_id):
        return jsonify({"status": "error", "message": "A lowercase UUID operation_id is required."}), 400
    if not isinstance(data.get("files"), list) or not data["files"] or len(data["files"]) > 100:
        return jsonify({"status": "error", "message": "Select between 1 and 100 files."}), 400
    if not isinstance(data.get("replacements"), list) or len(data["replacements"]) > 100:
        return jsonify({"status": "error", "message": "replacements must be an array of at most 100 entries."}), 400

    _refresh_runtime_config()
    source_root = _normalize_source_path(data.get("source_root"))
    configured_roots = {_normalize_source_path(root) for root in (config.SOURCE_DIRS or [])}
    if not source_root or source_root not in configured_roots or not os.path.isdir(source_root):
        return jsonify({"status": "error", "message": "source_root must exactly match a configured source directory."}), 400
    if any(part.casefold() == "marina" for part in source_root.replace("\\", "/").split("/")):
        return jsonify({"status": "error", "message": "Scoped operations are excluded for marina roots."}), 400
    manifest_name = data.get("manifest_file_name")
    if (
        not isinstance(manifest_name, str)
        or os.path.basename(manifest_name) != manifest_name
        or not manifest_name.startswith("manifest-")
        or not manifest_name.endswith(".jsonl")
    ):
        return jsonify({"status": "error", "message": "A safe manifest JSONL filename is required."}), 400
    try:
        manifests = {path.name: path for path in preferred_manifest_paths(paths.manifests_repo_dir())}
        manifest_path = manifests.get(manifest_name)
        first_path = first_manifest_file_path(manifest_path) if manifest_path else None
    except Exception as exc:
        logging.warning("Scoped manifest inventory validation failed: %s", exc)
        return jsonify({"status": "error", "message": "Could not validate the existing manifest inventory."}), 409
    if (
        not manifest_path
        or not first_path
        or first_path.replace("\\", "/").split("/")[0].casefold() != os.path.basename(source_root).casefold()
    ):
        return jsonify({"status": "error", "message": "manifest_file_name must identify an existing manifest for source_root."}), 400
    for row in data["files"]:
        if not isinstance(row, dict) or set(row) != {
            "path", "expected_size", "expected_sha256", "expected_cover_sha256", "expected_current"
        }:
            return jsonify({"status": "error", "message": "Selected file fields are invalid."}), 400
        path = row.get("path")
        expected_current = row.get("expected_current")
        if (
            not isinstance(path, str)
            or not isinstance(row.get("expected_size"), int)
            or isinstance(row.get("expected_size"), bool)
            or row["expected_size"] < 0
            or not isinstance(row.get("expected_sha256"), str)
            or not re.fullmatch(r"[0-9a-f]{64}", row["expected_sha256"])
            or not isinstance(expected_current, dict)
            or not isinstance(expected_current.get("exists"), bool)
        ):
            return jsonify({"status": "error", "message": "Selected file preconditions are invalid."}), 400
        if path.casefold().endswith(".mp4") and (
            not isinstance(row.get("expected_cover_sha256"), str)
            or not re.fullmatch(r"[0-9a-f]{64}", row["expected_cover_sha256"])
        ):
            return jsonify({"status": "error", "message": "MP4 files require a valid expected_cover_sha256."}), 400
        if row.get("expected_cover_sha256") is not None and (
            not isinstance(row["expected_cover_sha256"], str)
            or not re.fullmatch(r"[0-9a-f]{64}", row["expected_cover_sha256"])
        ):
            return jsonify({"status": "error", "message": "expected_cover_sha256 is invalid."}), 400
        if expected_current["exists"]:
            if set(expected_current) != {"exists", "total_size", "content_sha256"} or (
                not isinstance(expected_current.get("total_size"), int)
                or isinstance(expected_current.get("total_size"), bool)
                or expected_current["total_size"] < 0
                or not isinstance(expected_current.get("content_sha256"), str)
                or not re.fullmatch(r"[0-9a-f]{64}", expected_current["content_sha256"])
            ):
                return jsonify({"status": "error", "message": "Existing selected-file precondition is incomplete."}), 400
        elif set(expected_current) != {"exists"}:
            return jsonify({"status": "error", "message": "Absent selected-file precondition is invalid."}), 400
        try:
            from .scoped_backup import normalize_manifest_path
            normalize_manifest_path(path, source_root=source_root, exclude_marina=True)
        except ValueError as exc:
            return jsonify({"status": "error", "message": str(exc)}), 400
    for row in data["replacements"]:
        if not isinstance(row, dict) or set(row) != {"path", "expected_size", "expected_content_sha256"}:
            return jsonify({"status": "error", "message": "Replacement fields are invalid."}), 400
        if (
            not isinstance(row.get("path"), str)
            or not isinstance(row.get("expected_size"), int)
            or isinstance(row.get("expected_size"), bool)
            or row["expected_size"] < 0
            or not isinstance(row.get("expected_content_sha256"), str)
            or not re.fullmatch(r"[0-9a-f]{64}", row["expected_content_sha256"])
        ):
            return jsonify({"status": "error", "message": "Replacement preconditions are invalid."}), 400
        try:
            from .scoped_backup import normalize_manifest_path
            normalize_manifest_path(row["path"], source_root=source_root, exclude_marina=True)
        except ValueError as exc:
            return jsonify({"status": "error", "message": str(exc)}), 400
    operation = {
        "action": "upload",
        "operation_id": operation_id,
        "source_root": source_root,
        "manifest_file_name": manifest_name,
        "files": data["files"],
        "replacements": data["replacements"],
    }
    return _start_scoped_operation(operation)


@app.route('/api/backup/scoped-replace', methods=['POST'])
def start_scoped_replace():
    data = request.get_json(silent=True)
    if not isinstance(data, dict) or set(data) != {"operation_id", "exclude_marina"}:
        return jsonify({"status": "error", "message": "Scoped replace request fields are invalid."}), 400
    if data.get("exclude_marina") is not True:
        return jsonify({"status": "error", "message": "exclude_marina must be true."}), 400
    operation_id = data.get("operation_id")
    if not isinstance(operation_id, str) or not re.fullmatch(r"[0-9a-f]{32}", operation_id):
        return jsonify({"status": "error", "message": "A lowercase UUID operation_id is required."}), 400
    return _start_scoped_operation({
        "action": "replace",
        "operation_id": operation_id,
    })


@app.route('/api/backup/scoped-resume-upload', methods=['POST'])
def resume_scoped_upload():
    data = request.get_json(silent=True)
    if not isinstance(data, dict) or set(data) != {"operation_id", "exclude_marina"}:
        return jsonify({"status": "error", "message": "Scoped resume request fields are invalid."}), 400
    operation_id = data.get("operation_id")
    if data.get("exclude_marina") is not True:
        return jsonify({"status": "error", "message": "exclude_marina must be true."}), 400
    if not isinstance(operation_id, str) or not re.fullmatch(r"[0-9a-f]{32}", operation_id):
        return jsonify({"status": "error", "message": "A lowercase UUID operation_id is required."}), 400
    _refresh_runtime_config()
    journal_path = paths.cache_dir() / "scoped-backup-operations" / f"{operation_id}.json"
    try:
        journal = json.loads(journal_path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return jsonify({"status": "error", "message": "Scoped operation was not found."}), 404
    except (OSError, json.JSONDecodeError):
        return jsonify({"status": "error", "message": "Scoped operation journal is unreadable."}), 409
    if (
        journal.get("operation_id") != operation_id
        or journal.get("action") != "upload"
        or journal.get("phase") not in {"uploading", "failed"}
        or journal.get("exclude_marina") is not True
        or not isinstance(journal.get("selected"), dict)
        or not isinstance(journal.get("replacements"), dict)
    ):
        return jsonify({"status": "error", "message": "Only a pending marina-excluded upload can be resumed."}), 409
    source_root = _normalize_source_path(journal.get("source_root"))
    configured_roots = {_normalize_source_path(root) for root in (config.SOURCE_DIRS or [])}
    if (
        not source_root
        or source_root not in configured_roots
        or not os.path.isdir(source_root)
        or any(part.casefold() == "marina" for part in source_root.replace("\\", "/").split("/"))
    ):
        return jsonify({"status": "error", "message": "The journal source root is not an eligible configured root."}), 409
    files = []
    for path, row in journal["selected"].items():
        if not isinstance(row, dict):
            return jsonify({"status": "error", "message": "Scoped operation journal has invalid selections."}), 409
        files.append({
            "path": path,
            "expected_size": row.get("expected_size"),
            "expected_sha256": row.get("expected_sha256"),
            "expected_cover_sha256": row.get("expected_cover_sha256"),
            "expected_current": row.get("expected_current"),
        })
    replacements = []
    for path, row in journal["replacements"].items():
        expected = row.get("expected") if isinstance(row, dict) else None
        if not isinstance(expected, dict):
            return jsonify({"status": "error", "message": "Scoped operation journal has invalid replacements."}), 409
        replacements.append({"path": path, **expected})
    return _start_scoped_operation({
        "action": "resume_upload",
        "operation_id": operation_id,
        "source_root": journal.get("source_root"),
        "manifest_file_name": journal.get("manifest_file_name"),
        "files": files,
        "replacements": replacements,
    })


def _refresh_runtime_config():
    """Reload SQLite-backed mutable settings into runtime globals."""
    config.init_config()
    loaded = config.load_config()
    app_config.clear()
    app_config.update(loaded)
    app.config.update(loaded)
    if not is_running:
        progress_data["max_workers"] = loaded.get("max_workers", config.MAX_WORKERS or 3)
    return loaded


def run_backup_task(target_paths=None, approved_deletions=None):
    global is_running
    completed_successfully = False
    try:
        github_token = _get_github_token()
        repo_owner = _get_repo_owner()
        task_stop_event.clear()
        backup_deletion_confirmation_event.clear()
        backup_move_confirmation_event.clear()
        pending_backup_deletion_confirmation["waiting"] = False
        pending_backup_deletion_confirmation["source_dir"] = None
        pending_backup_deletion_confirmation["candidates"] = []
        pending_backup_deletion_confirmation["approved_deletions"] = []
        pending_backup_deletion_confirmation["cloud_only_paths"] = []

        pending_backup_move_confirmation["waiting"] = False
        pending_backup_move_confirmation["groups"] = []
        pending_backup_move_confirmation["approved_group_ids"] = []

        def request_move_confirmation(groups):
            logging.info(f"マニフェスト横断の移動候補を確認待ちにします: {len(groups)}グループ")
            with task_lock:
                pending_backup_move_confirmation["waiting"] = True
                pending_backup_move_confirmation["groups"] = list(groups)
                pending_backup_move_confirmation["approved_group_ids"] = []

            update_progress({
                "status": "RUNNING",
                "task_type": "backup",
                "waiting_move_confirmation": True,
                "pending_move_group_count": len(groups),
            })
            backup_move_confirmation_event.clear()
            while not backup_move_confirmation_event.wait(timeout=0.2):
                if task_stop_event.is_set():
                    with task_lock:
                        pending_backup_move_confirmation["waiting"] = False
                        pending_backup_move_confirmation["groups"] = []
                        pending_backup_move_confirmation["approved_group_ids"] = []
                    update_progress({"waiting_move_confirmation": False, "pending_move_group_count": 0})
                    return set()

            with task_lock:
                approved = set(pending_backup_move_confirmation.get("approved_group_ids", []))
                pending_backup_move_confirmation["waiting"] = False
                pending_backup_move_confirmation["groups"] = []
                pending_backup_move_confirmation["approved_group_ids"] = []
            update_progress({"waiting_move_confirmation": False, "pending_move_group_count": 0})
            return approved

        def request_deletion_confirmation(source_dir, candidates):
            logging.info(f"削除候補の確認待ち: {source_dir} ({len(candidates)}件)")

            with task_lock:
                pending_backup_deletion_confirmation["waiting"] = True
                pending_backup_deletion_confirmation["source_dir"] = source_dir
                pending_backup_deletion_confirmation["candidates"] = list(candidates)
                pending_backup_deletion_confirmation["approved_deletions"] = []
                pending_backup_deletion_confirmation["cloud_only_paths"] = []

            update_progress({
                "status": "RUNNING",
                "task_type": "backup",
                "waiting_deletion_confirmation": True,
                "pending_deletion_count": len(candidates),
                "pending_deletion_source_dir": source_dir,
            })

            backup_deletion_confirmation_event.clear()

            while not backup_deletion_confirmation_event.wait(timeout=0.2):
                if task_stop_event.is_set():
                    with task_lock:
                        pending_backup_deletion_confirmation["waiting"] = False
                        pending_backup_deletion_confirmation["source_dir"] = None
                        pending_backup_deletion_confirmation["candidates"] = []
                        pending_backup_deletion_confirmation["approved_deletions"] = []
                        pending_backup_deletion_confirmation["cloud_only_paths"] = []

                    update_progress({
                        "waiting_deletion_confirmation": False,
                        "pending_deletion_count": 0,
                        "pending_deletion_source_dir": None,
                    })
                    return {"approved_deletions": set(), "cloud_only_paths": set()}

            with task_lock:
                approved = set(pending_backup_deletion_confirmation.get("approved_deletions", []))
                cloud_only = set(pending_backup_deletion_confirmation.get("cloud_only_paths", []))
                pending_backup_deletion_confirmation["waiting"] = False
                pending_backup_deletion_confirmation["source_dir"] = None
                pending_backup_deletion_confirmation["candidates"] = []
                pending_backup_deletion_confirmation["approved_deletions"] = []
                pending_backup_deletion_confirmation["cloud_only_paths"] = []
            update_progress({
                "waiting_deletion_confirmation": False,
                "pending_deletion_count": 0,
                "pending_deletion_source_dir": None,
            })

            logging.info(f"削除確認が完了しました: 承認 {len(approved)}件")
            logging.info(f"クラウドのみとして保持: {len(cloud_only)}件")
            return {"approved_deletions": approved, "cloud_only_paths": cloud_only}

        progress_data["status"] = "RUNNING"
        progress_data["total_files"] = 0
        progress_data["processed_files"] = 0
        progress_data["total_size"] = 0
        progress_data["processed_size"] = 0
        progress_data["elapsed_time"] = 0
        progress_data["eta"] = "計算中..."
        progress_data["file_elapsed_time"] = "N/A"
        progress_data["file_eta"] = "N/A"
        progress_data["task_type"] = "backup"
        progress_data["current_source_dir"] = None
        progress_data["current_source_index"] = 0
        progress_data["total_source_dirs"] = 0
        progress_data["workers"] = []
        progress_data["max_workers"] = app_config.get('max_workers', 4)
        progress_data["waiting_deletion_confirmation"] = False
        progress_data["pending_deletion_count"] = 0
        progress_data["pending_deletion_source_dir"] = None
        progress_data["waiting_move_confirmation"] = False
        progress_data["pending_move_group_count"] = 0
        progress_data.update(HASHING_PROGRESS_DEFAULTS)
        progress_data.update(PREPARATION_PROGRESS_DEFAULTS)
        progress_data.update(STAGE_PROGRESS_DEFAULTS)

        logging.info("バックアップ処理を開始します...")

        source_dirs = _resolve_source_dirs(target_paths)
        if not source_dirs:
            logging.error("エラー: バックアップ対象ディレクトリが設定されていません。")
            return

        total_source_dirs = len(source_dirs)
        progress_data["total_source_dirs"] = total_source_dirs

        batch_coordinator = BackupBatchMoveCoordinator(
            source_dirs,
            token=github_token,
            owner=repo_owner,
            stop_event=task_stop_event,
            progress_callback=update_progress,
        )
        batch_coordinator.prepare(confirmation_callback=request_move_confirmation)

        if task_stop_event.is_set():
            return

        for index, source_dir in enumerate(source_dirs, start=1):
            update_progress({
                "current_source_dir": source_dir,
                "current_source_index": index,
                "total_source_dirs": total_source_dirs,
                "task_type": "backup",
                "status": "RUNNING",
            })
            logging.info(f"バックアップ対象フォルダ ({index}/{total_source_dirs}): {source_dir}")

            if not os.path.exists(source_dir):
                logging.error(f"エラー: ディレクトリが見つかりません: {source_dir}")
                continue

            approved_for_source = None
            if isinstance(approved_deletions, dict):
                approved_for_source = set(approved_deletions.get(source_dir, []))

            backup_manager = BackupManager(
                source_dir,
                token=github_token,
                owner=repo_owner,
                stop_event=task_stop_event,
                progress_callback=update_progress,
            )
            backup_manager.run(
                approved_deletions=approved_for_source,
                deletion_confirmation_callback=(request_deletion_confirmation if approved_for_source is None else None),
                precomputed_fingerprints=batch_coordinator.fingerprints_for(source_dir),
            )
        completed_successfully = True
    except Exception as e:
        logging.error(f"バックアップ処理中にエラーが発生しました: {e}", exc_info=True)
    finally:
        is_running = False
        progress_data["status"] = "IDLE"
        progress_data["current_source_dir"] = None
        progress_data["current_source_index"] = 0
        progress_data["total_source_dirs"] = 0
        progress_data["waiting_deletion_confirmation"] = False
        progress_data["pending_deletion_count"] = 0
        progress_data["pending_deletion_source_dir"] = None
        progress_data["waiting_move_confirmation"] = False
        progress_data["pending_move_group_count"] = 0
        progress_data.update(HASHING_PROGRESS_DEFAULTS)
        progress_data.update(PREPARATION_PROGRESS_DEFAULTS)
        progress_data.update(STAGE_PROGRESS_DEFAULTS)
        pending_backup_deletion_confirmation["waiting"] = False
        pending_backup_deletion_confirmation["source_dir"] = None
        pending_backup_deletion_confirmation["candidates"] = []
        pending_backup_deletion_confirmation["approved_deletions"] = []
        pending_backup_deletion_confirmation["cloud_only_paths"] = []
        pending_backup_move_confirmation["waiting"] = False
        pending_backup_move_confirmation["groups"] = []
        pending_backup_move_confirmation["approved_group_ids"] = []
        backup_deletion_confirmation_event.clear()
        backup_move_confirmation_event.clear()
        if completed_successfully:
            logging.info("バックアップ処理が完了しました。")
        elif task_stop_event.is_set():
            logging.info("バックアップ処理は停止されました。")
        else:
            logging.error("バックアップ処理は失敗して終了しました。")


def run_restore_task(dir_name, selected_items, restore_drive, manifest_file_name=None, resume=False):
    global is_running
    try:
        repo_owner = _get_repo_owner()
        task_stop_event.clear()
        progress_data["status"] = "RUNNING"
        progress_data["total_files"] = 0
        progress_data["processed_files"] = 0
        progress_data["total_size"] = 0
        progress_data["processed_size"] = 0
        progress_data["elapsed_time"] = 0
        progress_data["eta"] = "計算中..."
        progress_data["file_elapsed_time"] = "N/A"
        progress_data["file_eta"] = "N/A"
        progress_data["task_type"] = "restore"
        progress_data["current_source_dir"] = None
        progress_data["current_source_index"] = 0
        progress_data["total_source_dirs"] = 0
        progress_data["workers"] = []
        progress_data["waiting_deletion_confirmation"] = False
        progress_data["pending_deletion_count"] = 0
        progress_data["pending_deletion_source_dir"] = None
        progress_data.update(HASHING_PROGRESS_DEFAULTS)
        progress_data.update(PREPARATION_PROGRESS_DEFAULTS)
        progress_data.update(STAGE_PROGRESS_DEFAULTS)
        logging.info(f"リストア処理を開始します (resume={resume}): {dir_name if dir_name else manifest_file_name}")

        restore_manager = RestoreManager(repo_owner, stop_event=task_stop_event, progress_callback=update_progress)
        restore_manager.run(
            source_dir_name=dir_name,
            selected_items=selected_items,
            selected_drive=restore_drive,
            manifest_file_name=manifest_file_name,
            resume=resume,
        )

    except Exception as e:
        logging.error(f"リストア処理中にエラーが発生しました: {e}", exc_info=True)
    finally:
        is_running = False
        progress_data["status"] = "IDLE"
        progress_data["current_source_dir"] = None
        progress_data["current_source_index"] = 0
        progress_data["total_source_dirs"] = 0
        progress_data["waiting_deletion_confirmation"] = False
        progress_data["pending_deletion_count"] = 0
        progress_data["pending_deletion_source_dir"] = None
        progress_data.update(HASHING_PROGRESS_DEFAULTS)
        progress_data.update(PREPARATION_PROGRESS_DEFAULTS)
        progress_data.update(STAGE_PROGRESS_DEFAULTS)
        logging.info("リストア処理が完了しました。")


def update_config_source_dirs(new_paths):
    """Persist Web UI backup-source selection to SQLite only."""
    values = new_paths if isinstance(new_paths, list) else []
    normalized_paths = _normalize_source_paths(values)
    stored = settings_db.replace_backup_sources(normalized_paths)
    config.SOURCE_DIRS = list(stored)
    app_config['source_dirs'] = list(stored)
    app.config['source_dirs'] = list(stored)
    return list(stored)


@app.route('/api/source_dirs', methods=['POST'])
def api_save_source_dirs():
    if not request.is_json:
        return jsonify({'status': 'error', 'message': 'JSON required'}), 400

    data = request.json or {}
    path_values = data.get('paths')

    if path_values is None:
        return jsonify({'status': 'error', 'message': 'paths is required'}), 400
    if not isinstance(path_values, list):
        return jsonify({'status': 'error', 'message': 'paths must be an array'}), 400

    try:
        stored = update_config_source_dirs(path_values)
        return jsonify({'status': 'success', 'paths': stored})
    except Exception as e:
        logging.error(f"Failed to save source_dirs: {e}", exc_info=True)
        return jsonify({'status': 'error', 'message': str(e)}), 500


@app.route('/api/config', methods=['GET', 'POST'])
def manage_config():
    """Backward-compatible timeout endpoint backed by SQLite."""
    if request.method == 'GET':
        value = settings_db.get_setting(
  'frontend_api_timeout_ms',
  config.FRONTEND_API_TIMEOUT_MS or 15000,
        )
        return jsonify({'FRONTEND_API_TIMEOUT_MS': int(value)})

    payload = request.get_json(silent=True) if request.is_json else None
    if not isinstance(payload, dict):
        return jsonify({"status": "error", "message": "JSON payload required"}), 400
    if set(payload) - {'frontend_api_timeout_ms'}:
        return jsonify({"status": "error", "message": "Unsupported setting"}), 400

    try:
        saved = settings_db.update_runtime_settings(payload)
    except ValueError:
        return jsonify({
  "status": "error",
  "message": "frontend_api_timeout_ms は 1 以上の整数で指定してください。",
        }), 400

    running = bool(is_running)
    if not running:
        _refresh_runtime_config()
    return jsonify({
        "status": "success",
        "message": "設定を保存しました。",
        "settings": saved,
        "apply_mode": "next_task" if running else "immediate",
    })


@app.route('/')
def index():
    source_dirs = settings_db.get_backup_sources()
    backup_targets_display = source_dirs
    current_backup_path = source_dirs[0] if source_dirs else ''

    return render_template(
        'index.html',
        backup_targets=backup_targets_display,
        current_backup_path=current_backup_path,
        js_version=int(time.time()),
    )


@app.route('/api/drives')
def api_drives():
    return jsonify(get_drives())


@app.route('/api/browse')
def api_browse():
    path = request.args.get('path', '')
    if not path:
        return jsonify({'error': 'Path required'}), 400

    normalized_path = os.path.normpath(path)
    if not os.path.exists(normalized_path) or not os.path.isdir(normalized_path):
        return jsonify({'error': 'Invalid path'}), 400

    try:
        entries = os.listdir(normalized_path)
        folders = []
        for entry_name in entries:
            try:
                full = os.path.join(normalized_path, entry_name)
                if not os.path.isdir(full):
                    continue
                try:
                    if config.is_excluded_dir(entry_name):
                        continue
                except Exception:
                    pass
                folders.append(entry_name)
            except Exception:
                continue

        parent = os.path.dirname(normalized_path)
        if re.match(r'^/host/[A-Za-z]$', normalized_path) and parent == '/host':
            parent = normalized_path

        return jsonify({'current': normalized_path, 'parent': parent, 'folders': folders})
    except Exception as e:
        return jsonify({'error': str(e)}), 500


@app.route('/api/estimate_time')
def estimate_time():
    path = request.args.get('path')
    if not path or not os.path.isdir(path):
        return jsonify({'error': 'Invalid path'}), 400

    file_count = count_files_in_directory(path)
    estimated_seconds = file_count * 0.5
    if estimated_seconds < 60:
        return jsonify({'time': f'{estimated_seconds:.0f}秒程度'})
    return jsonify({'time': f'{int(estimated_seconds / 60)}分程度'})


@app.route('/api/backup/deletion_candidates', methods=['POST'])
def backup_deletion_candidates():
    payload = request.json or {} if request.is_json else {}

    target_paths, error = _extract_target_paths_from_payload(payload)
    if error:
        return jsonify({'status': 'error', 'message': error, 'error': error}), 400

    source_dirs = _resolve_source_dirs(target_paths)
    if not source_dirs:
        message = 'バックアップ対象ディレクトリが設定されていません。'
        return jsonify({'status': 'error', 'message': message, 'error': message}), 400

    with task_lock:
        if is_running:
            message = 'Already running'
            return jsonify({'status': 'error', 'message': message, 'error': message}), 400

    candidates_by_source = {}
    errors = []
    try:
        github_token = _get_github_token()
    except Exception:
        github_token = getattr(config, 'GITHUB_TOKEN', None)
    try:
        repo_owner = _get_repo_owner()
    except Exception:
        repo_owner = getattr(config, 'REPO_OWNER', None)

    for source_dir in source_dirs:
        try:
            if not os.path.exists(source_dir):
                candidates_by_source[source_dir] = []
                errors.append(f"ディレクトリが見つかりません: {source_dir}")
                continue

            backup_manager = BackupManager(source_dir, token=github_token, owner=repo_owner)
            candidates_by_source[source_dir] = backup_manager.get_deletion_candidates()
        except Exception as e:
            logging.error(f"削除候補の取得に失敗しました ({source_dir}): {e}", exc_info=True)
            candidates_by_source[source_dir] = []
            errors.append(f"削除候補の取得に失敗しました: {source_dir}")

    response = {
        'status': 'success',
        'candidates': candidates_by_source,
        'total_candidates': sum(len(value) for value in candidates_by_source.values()),
    }
    if errors:
        response['errors'] = errors

    return jsonify(response)


@app.route('/api/backup/pending_deletions', methods=['GET'])
def backup_pending_deletions():
    with task_lock:
        if not pending_backup_deletion_confirmation["waiting"]:
            return jsonify({
                "status": "idle",
                "waiting": False,
                "source_dir": None,
                "candidates": [],
            })

        return jsonify({
            "status": "waiting",
            "waiting": True,
            "source_dir": pending_backup_deletion_confirmation["source_dir"],
            "candidates": list(pending_backup_deletion_confirmation["candidates"]),
        })


@app.route('/api/backup/pending_moves', methods=['GET'])
def backup_pending_moves():
    with task_lock:
        if not pending_backup_move_confirmation["waiting"]:
            return jsonify({"status": "idle", "waiting": False, "groups": []})
        return jsonify({
            "status": "waiting",
            "waiting": True,
            "groups": list(pending_backup_move_confirmation["groups"]),
        })


@app.route('/api/backup/moves/resume', methods=['POST'])
def backup_moves_resume():
    if not request.is_json:
        return jsonify({"status": "error", "message": "JSON payload required"}), 400
    payload = request.json or {}
    approved_group_ids = payload.get("approved_group_ids", [])
    if not isinstance(approved_group_ids, list):
        return jsonify({"status": "error", "message": "approved_group_ids must be an array"}), 400

    with task_lock:
        if not pending_backup_move_confirmation["waiting"]:
            return jsonify({"status": "error", "message": "No pending move confirmation"}), 400
        valid_ids = {
            group.get("id")
            for group in pending_backup_move_confirmation["groups"]
            if isinstance(group, dict) and isinstance(group.get("id"), str)
        }
        pending_backup_move_confirmation["approved_group_ids"] = [
            group_id for group_id in approved_group_ids
            if isinstance(group_id, str) and group_id in valid_ids
        ]

    backup_move_confirmation_event.set()
    return jsonify({"status": "resumed"})


@app.route('/api/backup/resume', methods=['POST'])
def backup_resume():
    if not request.is_json:
        return jsonify({"status": "error", "message": "JSON payload required"}), 400

    payload = request.json or {}
    approved_deletions = payload.get("approved_deletions", [])
    if not isinstance(approved_deletions, list):
        return jsonify({"status": "error", "message": "approved_deletions must be an array"}), 400
    cloud_only_paths = payload.get("cloud_only_paths", [])
    if not isinstance(cloud_only_paths, list):
        return jsonify({"status": "error", "message": "cloud_only_paths must be an array"}), 400

    with task_lock:
        if not pending_backup_deletion_confirmation["waiting"]:
            return jsonify({"status": "error", "message": "No pending deletion confirmation"}), 400

        valid_candidates = set(pending_backup_deletion_confirmation["candidates"])
        cloud_only = {
            path for path in cloud_only_paths
            if isinstance(path, str) and path in valid_candidates
        }
        pending_backup_deletion_confirmation["cloud_only_paths"] = sorted(cloud_only)
        pending_backup_deletion_confirmation["approved_deletions"] = [
            path for path in approved_deletions
            if isinstance(path, str) and path in valid_candidates and path not in cloud_only
        ]

    backup_deletion_confirmation_event.set()
    return jsonify({"status": "resumed"})


@app.route('/start_backup', methods=['POST'])
def start_backup():
    global is_running, task_logs, current_task, client_log_indices, log_base_index

    pending_guard = _reject_if_scoped_unlink_pending()
    if pending_guard:
        return pending_guard

    target_paths = []
    approved_deletions = None
    if request.is_json:
        data = request.json or {}
        target_paths, error = _extract_target_paths_from_payload(data)
        if error:
            return jsonify({'status': 'error', 'message': error, 'error': error}), 400

        if 'approved_deletions' in data:
            raw_approved = data.get('approved_deletions')
            if raw_approved is not None and not isinstance(raw_approved, dict):
                message = 'approved_deletions must be an object'
                return jsonify({'status': 'error', 'message': message, 'error': message}), 400

            approved_deletions = {}
            if isinstance(raw_approved, dict):
                for source_dir, approved_paths in raw_approved.items():
                    if not isinstance(source_dir, str):
                        continue
                    if not isinstance(approved_paths, list):
                        message = 'approved_deletions values must be arrays'
                        return jsonify({'status': 'error', 'message': message, 'error': message}), 400
                    normalized_source_dir = _normalize_source_path(source_dir)
                    approved_deletions[normalized_source_dir] = [
                        path for path in approved_paths if path and isinstance(path, str)
                    ]

    if request.is_json:
        try:
            data = request.json or {}
            path_category_map = data.get('path_category_map')
            if isinstance(path_category_map, dict):
                for path, category_id in path_category_map.items():
                    try:
                        ui_state.set_category_for_path(path, category_id)
                    except Exception as e:
                        logging.warning(f"Failed to set category for {path}: {e}")
        except Exception:
            pass

    with task_lock:
        if is_running:
            return jsonify({'status': 'error', 'message': 'Already running'}), 400

        _refresh_runtime_config()
        is_running = True
        task_logs.clear()
        log_base_index = 0

        for sid in list(client_log_indices.keys()):
            client_log_indices[sid] = -1

        current_task = threading.Thread(
            target=run_backup_task,
            args=(target_paths if target_paths else None, approved_deletions),
        )
        current_task.start()

    return jsonify({'status': 'started'})


@app.route('/start_restore', methods=['POST'])
def start_restore():
    pending_guard = _reject_if_scoped_unlink_pending()
    if pending_guard:
        return pending_guard
    data = request.json or {}
    dir_name = data.get('dir_name')
    manifest_file_name = data.get('manifest_file_name')

    if manifest_file_name and not _resolve_manifest_file_name(manifest_file_name, None):
        return jsonify({'status': 'error', 'message': '不正なマニフェストファイル名です。'}), 400

    state_file_path = _get_state_file_path(manifest_file_name, dir_name)
    if state_file_path and os.path.exists(state_file_path):
        return jsonify({'status': 'resume_prompt', 'message': '中断された復元処理が見つかりました。'})

    return execute_restore(resume=False)


@app.route('/resume_restore', methods=['POST'])
def resume_restore():
    pending_guard = _reject_if_scoped_unlink_pending()
    if pending_guard:
        return pending_guard
    return execute_restore(resume=True)


@app.route('/restart_restore', methods=['POST'])
def restart_restore():
    pending_guard = _reject_if_scoped_unlink_pending()
    if pending_guard:
        return pending_guard
    data = request.json or {}
    dir_name = data.get('dir_name')
    manifest_file_name = data.get('manifest_file_name')

    if manifest_file_name and not _resolve_manifest_file_name(manifest_file_name, None):
        return jsonify({'status': 'error', 'message': '不正なマニフェストファイル名です。'}), 400

    state_file_path = _get_state_file_path(manifest_file_name, dir_name)
    if state_file_path and os.path.exists(state_file_path):
        try:
            os.remove(state_file_path)
            logging.info(f"状態ファイルを削除しました: {state_file_path}")
        except OSError as e:
            logging.error(f"状態ファイルの削除に失敗: {e}")
            return jsonify({'status': 'error', 'message': '状態ファイルの削除に失敗しました。'}), 500

    return execute_restore(resume=False)


def execute_restore(resume):
    global is_running, task_logs, current_task, client_log_indices, log_base_index

    data = request.json or {}
    dir_name = data.get('dir_name')
    selected_items = data.get('selected_items')
    restore_drive = data.get('restore_drive')
    manifest_file_name = data.get('manifest_file_name')

    if manifest_file_name and not _resolve_manifest_file_name(manifest_file_name, None):
        return jsonify({'status': 'error', 'message': '不正なマニフェストファイル名です。'}), 400

    if not ((dir_name or manifest_file_name) and selected_items and restore_drive):
        return jsonify({'status': 'error', 'message': '必要なパラメータが不足しています。'}), 400

    with task_lock:
        if is_running:
            return jsonify({'status': 'error', 'message': '他のタスクが既に実行中です。'}), 400

        is_running = True
        task_logs.clear()
        log_base_index = 0

        for sid in list(client_log_indices.keys()):
            client_log_indices[sid] = -1

        current_task = threading.Thread(
            target=run_restore_task,
            args=(dir_name, selected_items, restore_drive, manifest_file_name, resume),
        )
        current_task.start()

    return jsonify({'status': 'started'})


@app.route('/stop_task', methods=['POST'])
def stop_task():
    global is_running

    logging.info("停止リクエストを受信しました。")
    with task_lock:
        if not is_running:
            logging.warning("停止リクエストを受け取りましたが、実行中のタスクはありません。")
            return jsonify({'status': 'error', 'message': 'No task is running'}), 400

        logging.info("実行中のタスクに停止シグナルを送信します。")
        task_stop_event.set()

    return jsonify({'status': 'stopping', 'message': 'Stop signal sent'})


@app.route('/status')
def status():
    last_line = request.args.get('last_line', 0, type=int)
    with task_lock:
        new_logs = task_logs[last_line:]
        response_data = progress_data.copy()
        response_data["logs"] = new_logs
        response_data["log_line_count"] = len(task_logs)
        return jsonify(response_data)


@socketio.on('connect')
def handle_connect():
    global client_log_indices, log_base_index
    sid = _get_socket_sid()
    if not sid:
        logging.warning("クライアント接続時に sid を取得できませんでした。")
        return

    logging.info(f"クライアントが接続しました: {sid}")
    join_room(sid)

    with task_lock:
        client_log_indices[sid] = log_base_index + len(task_logs) - 1
        response_data = progress_data.copy()
        response_data["logs"] = task_logs
        response_data["log_index"] = log_base_index + len(task_logs)
    emit('initial_state', response_data)


@socketio.on('disconnect')
def handle_disconnect():
    global client_log_indices
    sid = _get_socket_sid()
    if not sid:
        logging.warning("クライアント切断時に sid を取得できませんでした。")
        return

    logging.info(f"クライアントが切断しました: {sid}")
    client_log_indices.pop(sid, None)
    leave_room(sid)


@socketio.on('get_status')
def handle_get_status():
    with task_lock:
        response_data = progress_data.copy()
        response_data["logs"] = task_logs
        response_data["log_line_count"] = len(task_logs)
    emit('status_update', response_data)


@app.route('/api/manifest_items')
def api_manifest_items():
    dir_name = request.args.get('dir_name')
    manifest_file_name = request.args.get('manifest_file_name')

    if not dir_name and not manifest_file_name:
        return jsonify({'error': 'dir_name or manifest_file_name is required'}), 400

    manifest_file_name = _resolve_manifest_file_name(manifest_file_name, dir_name)
    if not manifest_file_name:
        return jsonify({'error': 'failed to resolve manifest file name'}), 400

    manager = RestoreManager(_get_repo_owner())
    try:
        if manager.load_manifest(manifest_file_name):
            if manager.manifest_manager is None:
                raise RuntimeError("Manifest manager was not initialized")
            manifest_paths = manager.manifest_manager.iter_paths()
            top_level_items = sorted({
                parts[0] for parts in (_split_manifest_path(path) for path in manifest_paths) if parts
            })
            return jsonify(top_level_items)
        return jsonify({'error': 'Manifest not found or failed to load'}), 404
    except Exception as e:
        return jsonify({'error': f'An error occurred: {str(e)}'}), 500


@app.route('/api/manifest_tree')
def api_manifest_tree():
    dir_name = request.args.get('dir_name')
    manifest_file_name = request.args.get('manifest_file_name')

    if not dir_name and not manifest_file_name:
        return jsonify({'error': 'dir_name or manifest_file_name is required'}), 400

    manifest_file_name = _resolve_manifest_file_name(manifest_file_name, dir_name)
    if not manifest_file_name:
        return jsonify({'error': 'failed to resolve manifest file name'}), 400

    manager = RestoreManager(_get_repo_owner())
    try:
        if not manager.load_manifest(manifest_file_name):
            return jsonify({'error': 'Manifest not found or failed to load'}), 404

        if manager.manifest_manager is None:
            raise RuntimeError("Manifest manager was not initialized")
        manifest_paths = manager.manifest_manager.iter_paths()
        roots, summary = _build_manifest_tree(manifest_paths)
        category_id = None
        category_name = None
        try:
            state = ui_state.load_ui_state()
            source_categories = state.get('source_categories', {})
            categories = {category['id']: category for category in state.get('categories', [])}
            top_level = None
            first_file = next(manager.manifest_manager.iter_paths(), None)
            if first_file:
                top_level = first_file.replace('\\', '/').split('/')[0]
            if top_level:
                candidate_none = None
                for mapped_path, category in source_categories.items():
                    try:
                        base = os.path.basename(mapped_path)
                    except Exception:
                        base = mapped_path
                    try:
                        mapped_norm = (mapped_path or '').replace('\\', '/').lower()
                        if (
                            base.lower() == top_level.lower()
                            or top_level.lower() in mapped_norm.split('/')
                            or mapped_norm.endswith('/' + top_level.lower())
                            or mapped_norm.endswith(top_level.lower())
                        ):
                            if category:
                                category_id = category
                                category_name = categories.get(category, {}).get('name')
                                break
                            candidate_none = (category, None)
                    except Exception:
                        if base == top_level:
                            if category:
                                category_id = category
                                category_name = categories.get(category, {}).get('name')
                                break
                            candidate_none = (category, None)

                if category_id is None and candidate_none is not None:
                    category_id = candidate_none[0]
                    category_name = None
        except Exception:
            pass

        return jsonify({
            "manifest_file_name": manifest_file_name,
            "roots": roots,
            "summary": summary,
            "category_id": category_id,
            "category_name": category_name,
        })
    except Exception as e:
        return jsonify({'error': f'An error occurred: {str(e)}'}), 500


@app.route('/api/refresh_manifests', methods=['POST'])
def refresh_manifests():
    try:
        manager = RestoreManager(_get_repo_owner())
        if manager.update_manifests():
            return jsonify({"status": "success", "message": "マニフェストを更新しました。"})
        return jsonify({"status": "error", "message": "マニフェストの更新に失敗しました。"}), 500
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500


@app.route('/api/backups')
def api_backups():
    try:
        manager = RestoreManager(_get_repo_owner())
        backups = manager.get_available_backups()
        try:
            state = ui_state.load_ui_state()
            source_categories = state.get('source_categories', {})
            categories = {category['id']: category for category in state.get('categories', [])}
            for backup in backups:
                backup['category_id'] = None
                backup['category_name'] = None
                backup_name = backup.get('name')
                if not backup_name:
                    continue

                candidate_none = None
                for mapped_path, category_id in source_categories.items():
                    try:
                        base = os.path.basename(mapped_path)
                    except Exception:
                        base = mapped_path
                    try:
                        mapped_norm = (mapped_path or '').replace('\\', '/').lower()
                        if (
                            base.lower() == backup_name.lower()
                            or backup_name.lower() in mapped_norm.split('/')
                            or mapped_norm.endswith('/' + backup_name.lower())
                            or mapped_norm.endswith(backup_name.lower())
                        ):
                            if category_id:
                                backup['category_id'] = category_id
                                backup['category_name'] = categories.get(category_id, {}).get('name')
                                break
                            candidate_none = (category_id, None)
                    except Exception:
                        if base == backup_name:
                            if category_id:
                                backup['category_id'] = category_id
                                backup['category_name'] = categories.get(category_id, {}).get('name')
                                break
                            candidate_none = (category_id, None)

                if backup.get('category_id') is None and candidate_none is not None:
                    backup['category_id'] = candidate_none[0]
                    backup['category_name'] = None
        except Exception:
            pass

        return jsonify(backups)
    except Exception as e:
        return jsonify({'error': str(e)}), 500


@app.route('/api/delete_backup', methods=['POST'])
def api_delete_backup():
    if not request.is_json:
        return jsonify({'status': 'error', 'message': 'JSON payload required'}), 400

    payload = request.json or {}
    manifest_file_name = payload.get('manifest_file_name')
    dir_name = payload.get('dir_name') or payload.get('folder')
    execute = bool(payload.get('execute', False))
    delete_remote = bool(payload.get('delete_remote', False))

    manifest_file_name = _resolve_manifest_file_name(manifest_file_name, dir_name)
    if not manifest_file_name:
        return jsonify({'status': 'error', 'message': 'manifest_file_name or dir_name required'}), 400

    manifest_root = os.path.realpath(str(paths.manifests_repo_dir()))
    manifest_path = os.path.realpath(os.path.join(manifest_root, manifest_file_name))
    try:
        if os.path.commonpath([manifest_root, manifest_path]) != manifest_root:
            return jsonify({'status': 'error', 'message': 'invalid manifest path'}), 400
    except ValueError:
        return jsonify({'status': 'error', 'message': 'invalid manifest path'}), 400

    require_jsonl_manifest_path(manifest_path)

    if not os.path.exists(manifest_path):
        try:
            RestoreManager(_get_repo_owner()).update_manifests()
        except Exception:
            pass

    if not os.path.exists(manifest_path):
        return jsonify({'status': 'error', 'message': f'Manifest not found: {manifest_file_name}'}), 404

    try:
        manifest_manager = ManifestManager(manifest_path, api=None)
        manifest_manager.load()
    except Exception as e:
        return jsonify({'status': 'error', 'message': f'Failed to load manifest: {e}'}), 500

    repos = [name for name, _ in manifest_manager.iter_repos()]
    files_count = manifest_manager.file_count()

    if not execute:
        return jsonify({
            'status': 'preview',
            'manifest_file_name': manifest_file_name,
            'repos': repos,
            'files_count': files_count,
        })

    result = {
        'manifest_deleted': False,
        'push_ok': False,
        'deleted_repos': [],
        'failed_repos': [],
    }

    local_repo = None
    try:
        token = _get_github_token()
        owner = _get_repo_owner()
        manifest_repo_name = config.MANIFEST_REPO_NAME
        repo_url = f"https://github.com/{owner}/{manifest_repo_name}.git"
        local_repo = LocalManifestRepository(
            str(paths.manifests_repo_dir()),
            repo_url,
            token=token,
        )
        local_repo.init_or_update()
    except Exception as e:
        logging.warning(f"Local manifest repo initialization failed: {e}")
        local_repo = None

    try:
        os.remove(manifest_path)
        result['manifest_deleted'] = True
    except Exception as e:
        return jsonify({'status': 'error', 'message': f'Failed to remove manifest file: {e}'}), 500

    if local_repo is not None:
        try:
            local_repo.commit_and_push(f"Remove manifest {manifest_file_name}")
            result['push_ok'] = True
        except Exception as e:
            logging.warning(f"commit_and_push failed: {e}")
            result['push_ok'] = False

    if delete_remote and repos:
        if not config.GITHUB_TOKEN or not config.REPO_OWNER:
            return jsonify({'status': 'error', 'message': 'GitHub token or repo_owner not configured for remote deletion'}), 400
        api = GitHubAPI(config.REPO_OWNER)
        for repo_name in repos:
            try:
                if api.delete_repo(repo_name):
                    result['deleted_repos'].append(repo_name)
                else:
                    result['failed_repos'].append(repo_name)
            except Exception as e:
                result['failed_repos'].append({'name': repo_name, 'error': str(e)})

    return jsonify({'status': 'success', 'result': result})


@app.route('/api/source_categories', methods=['GET'])
def api_source_categories():
    try:
        try:
            ui_state.import_source_dirs_if_empty()
        except Exception:
            pass

        state = ui_state.load_ui_state()
        source_dirs = settings_db.get_backup_sources()
        return jsonify({
            'categories': state.get('categories', []),
            'source_categories': state.get('source_categories', {}),
            'source_dirs': source_dirs,
            'excluded_dir_names': getattr(config, 'EXCLUDED_DIR_NAMES', []),
        })
    except Exception as e:
        return jsonify({'error': str(e)}), 500


@app.route('/api/categories', methods=['POST'])
def api_create_category():
    if not request.is_json:
        return jsonify({'error': 'JSON required'}), 400
    data = request.json or {}
    name = data.get('name')
    color = data.get('color')
    if not name:
        return jsonify({'error': 'name is required'}), 400
    try:
        return jsonify(ui_state.create_category(name, color))
    except Exception as e:
        return jsonify({'error': str(e)}), 500


@app.route('/api/categories/<category_id>', methods=['PUT'])
def api_update_category(category_id):
    if not request.is_json:
        return jsonify({'error': 'JSON required'}), 400
    data = request.json or {}
    name = data.get('name')
    color = data.get('color')
    if name is None and color is None:
        return jsonify({'error': 'name or color required'}), 400
    try:
        if ui_state.update_category(category_id, name=name, color=color):
            return jsonify({'status': 'updated'})
        return jsonify({'status': 'not_found'}), 404
    except Exception as e:
        return jsonify({'error': str(e)}), 500


@app.route('/api/categories/<category_id>', methods=['DELETE'])
def api_delete_category(category_id):
    try:
        ok = ui_state.delete_category(category_id)
        return jsonify({'status': 'deleted' if ok else 'not_found'})
    except Exception as e:
        return jsonify({'error': str(e)}), 500


@app.route('/api/source_category', methods=['POST'])
def api_set_source_category():
    if not request.is_json:
        return jsonify({'error': 'JSON required'}), 400
    data = request.json or {}
    path = data.get('path')
    category_id = data.get('category_id')
    if path is None:
        return jsonify({'error': 'path is required'}), 400
    try:
        ui_state.set_category_for_path(_normalize_source_path(path), category_id)
        return jsonify({'status': 'ok'})
    except Exception as e:
        return jsonify({'error': str(e)}), 500


@app.route('/api/source_categories/bulk', methods=['POST'])
def api_bulk_assign_source_categories():
    if not request.is_json:
        return jsonify({'error': 'JSON required'}), 400
    data = request.json or {}
    path_values = data.get('paths')
    category_id = data.get('category_id')
    if not isinstance(path_values, list):
        return jsonify({'error': 'paths must be an array'}), 400
    try:
        updated = 0
        for path in path_values:
            try:
                ui_state.set_category_for_path(_normalize_source_path(path), category_id)
                updated += 1
            except Exception:
                pass
        return jsonify({'status': 'ok', 'updated': updated})
    except Exception as e:
        return jsonify({'error': str(e)}), 500


RESTORE_STATE_FILE = str(paths.restore_dir() / "ui_state.json")


@app.route('/api/save_restore_state', methods=['POST'])
def save_restore_state():
    try:
        os.makedirs(str(paths.restore_dir()), exist_ok=True)
        data = request.json
        with open(RESTORE_STATE_FILE, 'w', encoding='utf-8') as f:
            json.dump(data, f, ensure_ascii=False, indent=4)
        return jsonify({"status": "success"})
    except Exception as e:
        return jsonify({"error": str(e)}), 500


@app.route('/api/get_restore_state', methods=['GET'])
def get_restore_state():
    if os.path.exists(RESTORE_STATE_FILE):
        try:
            with open(RESTORE_STATE_FILE, 'r', encoding='utf-8') as f:
                return jsonify(json.load(f))
        except Exception as e:
            return jsonify({"error": str(e)}), 500
    return jsonify({})


register_runtime_settings(
    app,
    refresh_callback=_refresh_runtime_config,
    is_running_callback=lambda: is_running,
)


if __name__ == '__main__':
    sys.stdout = original_stdout
    sys.stderr = original_stderr
    run_socketio_server(host='127.0.0.1', port=5001, debug=True, allow_unsafe_werkzeug=True)
