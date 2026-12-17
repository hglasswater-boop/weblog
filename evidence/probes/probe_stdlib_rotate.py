"""Read the facts the rotation port depends on out of the running stdlib.

Two review claims need the real source, not memory: whether
BaseRotatingHandler.rotate skips a missing source before renaming, and whether
FileHandler resolves a relative baseFilename at construction. Both decide
behaviour the port must match, and stdlib wording differs between releases, so
this prints what the interpreter that runs production actually holds.

It also records what a LogRecord.thread carries on this runtime: JSTFormatter
writes `record.thread % 1_000_000`, and on glibc builds threading.get_ident is
a pthread handle while threading.get_native_id is the kernel thread id.

Run it against both reference interpreters:
    Get-Content bin/review/probe_stdlib_rotate.py |
      ssh javrename "wsl -e /mnt/d/code/github_backup/.venv/Scripts/python.exe -"
"""
import inspect
import json
import logging
import logging.handlers
import os
import sys
import threading


def source_of(label, target):
    try:
        text = inspect.getsource(target)
    except Exception as exc:  # noqa: BLE001 - report instead of guessing
        return {label: "unavailable: " + type(exc).__name__ + ": " + str(exc)}
    return {label: text, label + "_defines": target.__qualname__}


def member(klass, name):
    """The attribute or an explicit 'no such attribute', never a guess."""
    if hasattr(klass, name):
        return getattr(klass, name)
    return None


out = {
    "py": sys.version.split()[0],
    "executable": sys.executable,
    "os": os.name,
    "handlers_file": inspect.getsourcefile(logging.handlers),
}

out.update(source_of("base_rotate", logging.handlers.BaseRotatingHandler.rotate))
out.update(source_of("rotating_should_rollover", member(logging.handlers.RotatingFileHandler, "shouldRollover")))
out.update(source_of("rotation_filename", member(logging.handlers.BaseRotatingHandler, "rotation_filename")))
out.update(source_of("timed_rotate", member(logging.handlers.TimedRotatingFileHandler, "rotate")))
out.update(source_of("file_handler_init", logging.FileHandler.__init__))
out.update(source_of("rotating_do_rollover", logging.handlers.RotatingFileHandler.doRollover))

# Anything in the handlers module that renames a file is what rotate delegates to.
renamers = {}
for name in dir(logging.handlers):
    value = getattr(logging.handlers, name)
    if not callable(value) or getattr(value, "__module__", "") != "logging.handlers":
        continue
    try:
        text = inspect.getsource(value)
    except Exception:  # noqa: BLE001
        continue
    if "os.rename" in text:
        renamers[name] = text
out["module_renamers"] = renamers

# A relative path is resolved where FileHandler builds baseFilename; show both.
probe_relative = "gb-rotate-probe.log"
handler = logging.FileHandler(probe_relative)
out["relative_after_construct"] = handler.baseFilename
out["cwd"] = os.getcwd()
handler.close()
try:
    os.remove(probe_relative)
except OSError:
    pass


main_ids = {"ident": threading.get_ident(), "native": threading.get_native_id()}


def worker(collected):
    collected["ident"] = threading.get_ident()
    collected["native"] = threading.get_native_id()
    if os.name == "nt":
        import ctypes

        collected["win32_thread_id"] = int(ctypes.windll.kernel32.GetCurrentThreadId())


captured = {}
thread = threading.Thread(target=worker, args=(captured,))
thread.start()
thread.join()
record = logging.LogRecord("probe", logging.INFO, __file__, 1, "text", None, None)
out["threads"] = {
    "main": main_ids,
    "worker": captured,
    "record_thread_on_main": record.thread,
    "record_thread_name": record.threadName,
    "record_native_thread_id": getattr(record, "thread_native_id", None),
}

print(json.dumps(out, sort_keys=True, indent=1))
