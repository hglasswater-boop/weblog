"""Can a running handler's own base file be deleted while the stream is open?

The missing-source guard in BaseRotatingHandler.rotate matters when something
else removes a log file. Whether this process can do it at all differs by
runtime, so measure it instead of assuming: Windows refuses a delete while any
handle is open unless that handle was created with share-delete access.
"""
import json
import logging
import logging.handlers
import os
import sys
import tempfile

directory = tempfile.mkdtemp(prefix="gb-delete-")
base = os.path.join(directory, "app.log")
handler = logging.handlers.RotatingFileHandler(base, maxBytes=10, backupCount=1)
handler.setFormatter(logging.Formatter("%(message)s"))

remove_error = None
try:
    os.remove(base)
except OSError as exc:
    remove_error = type(exc).__name__ + ": " + str(exc)

# Does the live stream still take writes after that, and where do they land?
write_error = None
try:
    handler.emit(logging.makeLogRecord({"msg": "after removal"}))
except Exception as exc:  # noqa: BLE001
    write_error = type(exc).__name__ + ": " + str(exc)

listing = {}
for name in sorted(os.listdir(directory)):
    path = os.path.join(directory, name)
    listing[name] = {
        "is_dir": os.path.isdir(path),
        "bytes": (len(open(path, "rb").read()) if os.path.isfile(path) else None),
    }

print(json.dumps({
    "py": sys.version.split()[0],
    "os": os.name,
    "remove_error": remove_error,
    "write_error": write_error,
    "directory": listing,
}, sort_keys=True))
