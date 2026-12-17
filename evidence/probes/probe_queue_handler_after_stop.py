"""What a QueueHandler does once its listener has stopped.

web.py registers `atexit.register(listener.stop)` and leaves the QueueHandler on
the root logger, so anything that logs during interpreter shutdown goes through
emit(). This records what those records do: whether they are still placed on the
queue, and whether anything reads them afterwards.

It is the difference the port has to state: the Go pipeline refuses at the point
of logging instead, so nothing of such a record is asked - no clock, no thread id,
no rendering, no diagnostic.

"""
import inspect
import json
import logging
import logging.handlers
import threading
from queue import Empty, Queue


def source_of(target):
    try:
        return inspect.getsource(target)
    except Exception as exc:  # noqa: BLE001 - report rather than guess
        return "unavailable: " + type(exc).__name__ + ": " + str(exc)


out = {
    "queue_handler_emit": source_of(logging.handlers.QueueHandler.emit),
    "listener_dequeue": source_of(logging.handlers.QueueListener.dequeue),
}

queue = Queue(-1)
queue_handler = logging.handlers.QueueHandler(queue)


class Recorder(logging.Handler):
    def emit(self, record):
        seen.append(record.getMessage())


seen = []
listener = logging.handlers.QueueListener(queue, Recorder())
listener.start()
try:
    queue_handler.emit(logging.LogRecord("x", logging.INFO, __file__, 1, "logged while running", None, None))
    threading.Event().wait(0.25)
    out["delivered_while_running"] = seen
finally:
    # atexit.register(listener.stop) is what web.py does; after this nothing reads.
    listener.stop()

# Now emit again, exactly as a log call on the way out of the interpreter does.
out["emitted_after_stop"] = None
try:
    queue_handler.emit(logging.LogRecord("x", logging.ERROR, __file__, 1, "logged after the stop", None, None))
    out["emitted_after_stop"] = queue.qsize()
except Exception as exc:  # noqa: BLE001 - report what the interpreter did
    out["emitted_after_stop"] = type(exc).__name__ + ": " + str(exc)
threading.Event().wait(0.25)
out["delivered_after_the_stop"] = seen
print(json.dumps(out, sort_keys=True, indent=1))
