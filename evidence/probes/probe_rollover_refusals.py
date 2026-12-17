"""Whether shouldRollover refuses a base that is not a regular file.

bpo-45401 added that refusal long before gh-116263 added the empty-file one, so
the reference runtime of this port (3.11) has the first and not the second.
Print which of the two the interpreter being probed actually contains.
"""
import inspect
import json
import logging.handlers as handlers
import sys

source = inspect.getsource(handlers.RotatingFileHandler.shouldRollover)
print(json.dumps({
    "py": sys.version.split()[0],
    "os": sys.platform,
    "regular_file_refusal": "not os.path.isfile" in source,
    "empty_file_refusal": "Never rollover an empty file" in source,
    "seeks_to_end": "seek(0, 2)" in source,
}))
