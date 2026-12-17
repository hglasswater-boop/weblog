"""What the app's own formatTime expression does at the year bounds.

JSTFormatter.formatTime is `datetime.fromtimestamp(record.created, tz=JST)`
followed by `strftime('%Y-%m-%d %H:%M:%S,%f')[:-3]`. Reproducing that one
expression - no naive conversion, no time.localtime - is what decides which
timestamps the reference really refuses on each host, so the port's stated bound
can be checked instead of assumed.
"""
import json
import sys
from datetime import datetime, timedelta, timezone

JST = timezone(timedelta(hours=9), name="JST")
FORM = "%Y-%m-%d %H:%M:%S,%f"[:-3]

cases = {
    "year-9999-january": 253370775600.0,
    "year-9999-december-31": 253402300799.0,
    "just-past-year-9999": 253402300800.0,
    "year-0001-january": -62135590400.0,
    "just-before-year-0001": -62135590401.0,
    "pre-1970-local-date": -31557600.0,
    "huge-positive": 1e18,
    "huge-negative": -1e18,
    "int64-as-float": float(2**63),
}

out = {"py": sys.version.split()[0], "os": sys.platform, "cases": {}}
for name, seconds in cases.items():
    try:
        out["cases"][name] = {
            "seconds": seconds,
            "line": datetime.fromtimestamp(seconds, tz=JST).strftime(FORM),
        }
    except Exception as exc:  # noqa: BLE001 - the caller sees only the class
        out["cases"][name] = {"seconds": seconds, "error": type(exc).__name__ + ": " + str(exc)}

print(json.dumps(out, sort_keys=True, indent=1))
