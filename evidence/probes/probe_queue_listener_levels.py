"""Whether a QueueListener honours each handler's own level.

web.py builds `QueueListener(log_queue, *handlers)` with no keyword, so whatever
that constructor defaults to decides whether file_handler.setLevel(logging.INFO)
and error_file_handler.setLevel(logging.ERROR) mean anything at delivery time.
Handler.handle applies filters only - the level test lives in Logger.callHandlers,
which never sees these handlers because the queue sits between them.

It prints the constructor signature and handle() from the interpreter that runs
production, plus a live experiment: a handler whose level is ERROR, fed an INFO
record through the listener, and whether anything reaches its emit.
"""
import inspect
import json
import logging
import logging.handlers
import sys
import threading
from queue import Queue


def source_of(target):
    try:
        return inspect.getsource(target)
    except Exception as exc:  # noqa: BLE001 - report instead of guessing
        return "unavailable: " + type(exc).__name__ + ": " + str(exc)


class Recorder(logging.Handler):
    def __init__(self):
        super().__init__()
        self.seen = []

    def emit(self, record):
        self.seen.append(record.getMessage())


out = {
    "py": sys.version.split()[0],
    "platform": sys.platform,
    "init_signature": str(inspect.signature(logging.handlers.QueueListener.__init__)),
    "listener_init": source_of(logging.handlers.QueueListener.__init__),
    "listener_handle": source_of(logging.handlers.QueueListener.handle),
}

queue = Queue(-1)
plain = Recorder()
plain.setLevel(logging.ERROR)
listener = logging.handlers.QueueListener(queue, plain)
listener.start()
try:
    queue.put(logging.LogRecord("x", logging.INFO, __file__, 1, "info through listener", None, None))
    queue.put(logging.LogRecord("x", logging.ERROR, __file__, 1, "error through listener", None, None))
    # A record below the handler level must still arrive when the listener does
    # not respect handler levels; this is what the app's own configuration means.
    threading.Event().wait(0.25)
finally:
    listener.stop()
out["handler_level_error_received"] = plain.seen

# The same through a Logger: callHandlers does test hdlr.level, so a handler
# attached directly to a logger behaves differently from one behind a queue.
logger = logging.getLogger("probe-direct")
direct = Recorder()
direct.setLevel(logging.ERROR)
logger.addHandler(direct)
logger.setLevel(logging.INFO)
logger.info("info to direct handler")
logger.error("error to direct handler")
out["direct_handler_received"] = direct.seen

print(json.dumps(out, sort_keys=True, indent=1))
