"""Golden cases for the Web UI log pipeline (web.py setup_logging side).

JSTFormatter, JST and WindowsRotatingFileHandler are taken verbatim from the
pinned web.py source by AST extraction and run against the real stdlib logging
module, so expected lines and rotation results are what production produces.
Nothing here re-implements the ported behaviour.

The fixture is per operating system on purpose: a rotating handler writes in
text mode, so a line's bytes depend on newline translation (CRLF on Windows),
while shouldRollover adds `len(msg)` counted over characters to that byte
position. A shared fixture would hide exactly that mixing.

Run it on the interpreter production runs on. Dockerfile pins `python:3.11-slim`
and the app host's venv reports 3.11.9, and stdlib rotation rules changed after
that (3.12.5+ refuses to roll an empty file). `evidence/run_gen_remote.py`
carries this generator plus web.py to any interpreter in one self-contained
ASCII script, which is how both fixtures were produced.
"""
import ast
import base64
import hashlib
import io
import json
import logging
import logging.handlers
import os
import platform
import sys
import tempfile
import textwrap
import time as _time
from datetime import datetime, timedelta, timezone
from pathlib import Path

root = Path(__file__).resolve().parents[1]
WEB_PATH = root / "evidence/web.py"
WEB_SOURCE = WEB_PATH.read_text(encoding="utf-8")
OUT_NAME = {"Windows": "windows", "Linux": "linux"}.get(platform.system(), platform.system().lower())
OUT = root / ("testdata/golden/web-log-%s.json" % OUT_NAME)

FORMAT_STRING = "%(asctime)s - %(levelname)s - %(thread_short)s - %(message)s"

CASES = []


def add(**kwargs):
    CASES.append(kwargs)


TREE = ast.parse(WEB_SOURCE)
LINES = WEB_SOURCE.splitlines()


def segment(node):
    return textwrap.dedent("\n".join(LINES[node.lineno - 1 : node.end_lineno]))


def find_node(name):
    for node in ast.walk(TREE):
        if isinstance(node, ast.ClassDef) and node.name == name:
            return node
        if isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id == name for t in node.targets):
            return node
    raise KeyError(name)


# The classes run against the real stdlib base class, exactly as web.py binds it.
ENV = {
    "__name__": "weblogref",
    "os": os,
    "sys": sys,
    "time": _time,
    "logging": logging,
    "_RotatingFileHandler": logging.handlers.RotatingFileHandler,
    "datetime": datetime,
    "timezone": timezone,
    "timedelta": timedelta,
}
for piece in ("JST", "JSTFormatter", "WindowsRotatingFileHandler"):
    exec(compile(segment(find_node(piece)), str(WEB_PATH), "exec"), ENV)

JST = ENV["JST"]
JSTFormatter = ENV["JSTFormatter"]
Handler = ENV["WindowsRotatingFileHandler"]


def make_record(created, levelno, thread, message):
    record = logging.LogRecord("github_backup.web", levelno, __file__, 1, message, None, None)
    record.created = created
    record.thread = thread
    return record


def b64(text):
    return base64.b64encode(text.encode("utf-8")).decode("ascii")


def list_directory(directory):
    entries = {}
    for name in sorted(os.listdir(directory)):
        full = os.path.join(directory, name)
        if not os.path.isfile(full):
            entries[name] = {"kind": "dir"}
            continue
        with open(full, "rb") as handle:
            entries[name] = {"bytes": base64.b64encode(handle.read()).decode("ascii")}
    return entries


def run_format_cases():
    formatter = JSTFormatter(FORMAT_STRING)
    probes = [
        ("info-plain", 1765000000.25, logging.INFO, 12345, "plain ascii line"),
        ("debug-japanese", 1765000000.0, logging.DEBUG, 42, "バックアップを開始します"),
        ("warning-emoji", 1765000000.999, logging.WARNING, 7, "警告 🔔 mixed"),
        ("error-multiline", 1765000000.5, logging.ERROR, 8, "first\nsecond"),
        ("critical", 1765000000.001, logging.CRITICAL, 9, "致命的"),
        ("percent-literal", 1765000000.0, logging.INFO, 10, "format %s and 100%%"),
        ("empty-message", 1765000000.0, logging.INFO, 11, ""),
        ("epoch-zero", 0.0, logging.INFO, 12, "epoch zero"),
        ("pre-epoch-half", -1.5, logging.INFO, 13, "before the epoch"),
        ("pre-epoch-fraction", -1.23456789, logging.INFO, 24, "negative fraction"),
        ("pre-epoch-tiny", -0.000001, logging.INFO, 25, "just below zero"),
        # Floats whose microseconds land exactly on a half: the stdlib rounds
        # a float timestamp the way timedelta does (nearest, ties to even), and
        # the choice shows up in the millisecond digits. Both the production
        # 3.11.9 venv and 3.12.10 answer identically here.
        ("exact-micro-tie-down", 0.0078125, logging.INFO, 14, "rounding tie"),
        ("exact-micro-tie-negative", -0.0078125, logging.INFO, 26, "negative tie"),
        ("below-half-micro", 5e-07, logging.INFO, 27, "just under half"),
        ("above-half-micro", 0.0088125, logging.INFO, 28, "float product below half"),
        ("quarter-milli", 0.0015, logging.INFO, 29, "carries nothing"),
        ("fraction-round-up", 1765000000.9999995, logging.INFO, 15, "carries the second"),
        ("fraction-truncate", 1765000000.0000004, logging.INFO, 16, "tiny"),
        ("half-micro", 1765000000.1234565, logging.INFO, 17, "half"),
        ("thread-pads", 1765000000.0, logging.INFO, 3, "%06d padding"),
        ("thread-wraps", 1765000000.0, logging.INFO, 1234567, "mod 1e6"),
        ("thread-huge", 1765000000.0, logging.INFO, 10**15 + 7, "huge id"),
        ("thread-zero", 1765000000.0, logging.INFO, 0, "zero id"),
        # Absurd clocks: fromtimestamp itself refuses, so no line is written.
        # Only that a refusal happens is compared - the OSError/OverflowError
        # spelling belongs to the platform's localtime conversion.
        ("timestamp-huge-positive", 1e18, logging.INFO, 23, "no such year"),
        ("timestamp-huge-negative", -1e18, logging.INFO, 30, "no such year either"),
        ("timestamp-int64-overflow", float(2**63), logging.INFO, 31, "past time_t"),
        ("level-below-debug", 1765000000.0, 5, 20, "Level 5 spelling"),
        ("level-above-error", 1765000000.0, 45, 21, "Level 45 spelling"),
        ("level-notset", 1765000000.0, 0, 22, "NOTSET spelling"),
    ]
    for name, created, levelno, thread, message in probes:
        record = make_record(created, levelno, thread, message)
        try:
            expected = formatter.format(record)
            failure = None
        except Exception as exc:  # noqa: BLE001 - the caller sees only the class
            expected = None
            failure = type(exc).__name__
        add(
            kind="format",
            name=name,
            created=created,
            levelno=int(levelno),
            thread=int(thread),
            message=message,
            expected=expected,
            error=failure,
        )


def run_rotation_cases():
    """Thresholds are computed from the lines this interpreter produces.

    setup_logging attaches JSTFormatter to the handler, so every case runs with
    it too: `shouldRollover` reads a byte position through stream.tell() and
    compares it against `len(msg)` over characters. Hard-coding sizes would fix
    one platform's arithmetic and hide that mixing.

    `chars` is therefore what the decision adds, while `bytes` is what the
    text-mode stream actually appends after newline translation - including any
    newline inside the message, which a format-only case cannot show.
    """
    formatter = JSTFormatter(FORMAT_STRING)

    def on_disk(line):
        # A text-mode stream opened with newline=None turns every "\n" into
        # os.linesep on write, so an embedded newline costs one more byte than
        # the character count on Windows and nothing more elsewhere.
        return len((line + "\n").replace("\n", os.linesep).encode("utf-8"))

    def probe(message, created=1765000000.0, levelno=logging.INFO, thread=1):
        line = formatter.format(make_record(created, levelno, thread, message))
        return {
            "text": message,
            "created": created,
            "levelno": int(levelno),
            "thread": int(thread),
            "chars": len(line + "\n"),
            "bytes": on_disk(line),
        }

    ascii_a = probe("aaaa")
    ascii_b = probe("bbbb", created=1765000001.0)
    wide = probe("日本語の行です", created=1765000002.0)
    assert wide["bytes"] > wide["chars"], "the multibyte line must differ in length"
    multi = probe("first\nsecond", created=1765000003.0)
    if os.linesep != "\n":
        # The embedded newline and the terminator each gain a byte, so a
        # multi-line ASCII record is still longer on disk than in characters.
        assert multi["bytes"] == multi["chars"] + 2, repr(multi)

    specs = [
        # An empty base still rolls when the line reaches maxBytes. CPython
        # added a "never roll an empty file" exemption in later releases; the
        # production runtime is 3.11 (Dockerfile `python:3.11-slim`, app-host
        # venv 3.11.9), so this records the rule the app actually runs under.
        ("empty-base-rolls-at-threshold", ascii_a["chars"], 3, {}, [ascii_a]),
        # Exactly at `pos + len(msg) >= maxBytes` the second line rolls.
        ("rolls-exactly-at-threshold", ascii_a["bytes"] + ascii_a["chars"], 3, {}, [ascii_a, ascii_a]),
        # One byte above that stays quiet.
        ("one-byte-over-stays-quiet", ascii_a["bytes"] + ascii_a["chars"] + 1, 3, {}, [ascii_a, ascii_a]),
        # Appending to an existing base starts at its size, so the first record rolls.
        ("existing-base-starts-at-its-size", 40, 3, {"app.log": "x" * 39}, [ascii_a]),
        # A multibyte message is measured in characters, not bytes.
        ("multibyte-measured-in-characters", 8 + wide["chars"], 3, {"app.log": "12345678"}, [wide]),
        # The same line's byte length would have crossed the very next limit.
        ("multibyte-by-would-roll", 8 + wide["bytes"], 3, {"app.log": "12345678"}, [wide]),
        # The rename chain shifts every kept generation and touches nothing else.
        (
            "chain-shifts-existing-backups",
            16 + ascii_a["chars"],
            3,
            {
                "app.log": "x" * 16,
                "app.log.1": "previous one",
                "app.log.2": "previous two",
                "app.log.3": "previous three",
                "app.log.4": "beyond count",
            },
            [ascii_b],
        ),
        # backupCount=0 rolls (the decision says yes) yet keeps everything in base.
        ("zero-backup-count-rolls-without-renames", ascii_a["chars"], 0, {}, [ascii_a, ascii_a]),
        # maxBytes=0 never evaluates a threshold at all.
        ("maxbytes-zero-never-rolls", 0, 3, {}, [probe("a" * 200)]),
        # Two lines past the limit: the second rotates the first away.
        ("second-line-rotates-first-away", ascii_a["bytes"] + ascii_b["chars"], 3, {}, [ascii_a, ascii_b]),
        # A multi-line record keeps every newline the text stream would emit.
        ("multiline-record-translates-newlines", 200, 3, {}, [multi]),
        # A record whose text already carries CRLF gains a second CR at write:
        # newline=None translates every "\n" regardless of what precedes it.
        ("carriage-return-in-message", 200, 3, {}, [probe("already\r\ntranslated", created=1765000004.0)]),
        # The same mixed quantities as the multibyte pair, this time produced by
        # newline translation instead of encoding: characters decide, bytes do not.
        ("multiline-decides-by-characters", 8 + multi["chars"], 3, {"app.log": "12345678"}, [multi]),
        ("multiline-not-by-bytes", 8 + multi["bytes"], 3, {"app.log": "12345678"}, [multi]),
    ]
    for name, max_bytes, backup_count, pre, records in specs:
        run_case(name, max_bytes, backup_count, pre, records)

    # A destination that cannot be removed blocks rotation on every platform:
    # os.remove raises on a directory whatever its contents (measured: OSError
    # [WinError 5] on the production 3.11.9, IsADirectoryError [Errno 21] on the
    # gate host - see evidence/probes/). backupCount therefore stays at 1: the
    # retry loop runs out, the warning is printed and logging continues, which is
    # the reason WindowsRotatingFileHandler exists.
    run_case(
        "rotate-failure-prints-and-continues",
        40 + ascii_a["chars"],
        1,
        {"app.log": "x" * 40, "app.log.1/child": "keeps the directory non-empty"},
        [probe("trigger"), probe("after failure", created=1765000001.0)],
        pre_dirs=["app.log.1"],
    )

    # An empty directory standing in the same place behaves identically: it is
    # the fact that os.remove refuses directories that keeps rotation blocked,
    # not whether they hold anything. Both fixtures record the refusal.
    run_case(
        "empty-directory-as-destination",
        40 + ascii_a["chars"],
        1,
        {"app.log": "x" * 40},
        [probe("line after an empty directory")],
        pre_dirs=["app.log.1"],
    )


def run_case(name, max_bytes, backup_count, pre, records, pre_dirs=None):
    directory = tempfile.mkdtemp(prefix="gb-weblog-")
    base = os.path.join(directory, "app.log")
    for name_in_dir in pre_dirs or []:
        os.mkdir(os.path.join(directory, name_in_dir))
    for filename, content in pre.items():
        parent = os.path.dirname(os.path.join(directory, filename))
        if parent and not os.path.isdir(parent):
            os.makedirs(parent)
        with open(os.path.join(directory, filename), "w", encoding="utf-8", newline="") as handle:
            handle.write(content)
    decisions = []
    captured = io.StringIO()
    old_stderr = sys.stderr
    sys.stderr = captured
    handler = Handler(base, maxBytes=max_bytes, backupCount=backup_count, encoding="utf-8")
    handler.setFormatter(JSTFormatter(FORMAT_STRING))
    try:
        for item in records:
            record = make_record(item["created"], item["levelno"], item["thread"], item["text"])
            decisions.append(bool(handler.shouldRollover(record)))
            handler.emit(make_record(item["created"], item["levelno"], item["thread"], item["text"]))
    finally:
        handler.close()
        sys.stderr = old_stderr
    text = captured.getvalue()
    add(
        kind="rotation",
        name=name,
        max_bytes=max_bytes,
        backup_count=backup_count,
        pre={key: b64(value) for key, value in pre.items()},
        pre_dirs=list(pre_dirs or []),
        records=[
            {
                "created": item["created"],
                "levelno": item["levelno"],
                "thread": item["thread"],
                "message": item["text"],
                "chars": item["chars"],
                "bytes": item["bytes"],
            }
            for item in records
        ],
        should_rollover=decisions,
        files=list_directory(directory),
        stderr_written=bool(text),
        stderr_lines=text.count("\n"),
    )


run_format_cases()
run_rotation_cases()

fixture = {
    "references": {"web.py": hashlib.sha256(WEB_PATH.read_bytes()).hexdigest()},
    "platform": OUT_NAME,
    "interpreter": sys.version.split()[0],
    "format_string": FORMAT_STRING,
    "linesep": os.linesep,
    "jst_offset_seconds": int(JST.utcoffset(None).total_seconds()),
    "note": (
        "format cases fabricate LogRecord fields and call the extracted JSTFormatter.format; "
        "rotation cases run the extracted WindowsRotatingFileHandler against real files and "
        "record the directory contents byte-for-byte. stderr is reduced to whether anything "
        "was printed: the OSError wording a failed rename carries is platform-specific."
    ),
    "cases": CASES,
}
OUT.write_text(json.dumps(fixture, indent=2, ensure_ascii=False, sort_keys=True) + "\n", encoding="utf-8")
print("cases:", len(CASES), "->", OUT)
