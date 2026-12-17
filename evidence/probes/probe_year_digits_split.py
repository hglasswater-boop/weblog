"""Separate the two calls my earlier probe mixed together.

datetime.strftime on Windows raised for every early year, so this says which
call refused: formatting the aware datetime, or converting it through time_t.
The answer decides what the port may compare against, because JSTFormatter ends
with `dt.strftime('%Y-%m-%d %H:%M:%S,%f')[:-3]` and nothing else.
"""
import json
import sys
from datetime import datetime, timedelta, timezone

JST = timezone(timedelta(hours=9), name="JST")
FORM = "%Y-%m-%d %H:%M:%S,%f"[:-3]


def attempt(action):
    try:
        return action()
    except Exception as exc:  # noqa: BLE001 - the caller sees only the class
        return type(exc).__name__ + ": " + str(exc)


out = {"py": sys.version.split()[0], "os": sys.platform, "years": {}}
for year in (1, 2, 99, 100, 500, 999, 1000, 1001, 1899, 1969, 1970, 9999):
    moment = datetime(year, 1, 1, 12, 0, 0, tzinfo=JST)
    out["years"][str(year)] = {
        "strftime": attempt(lambda m=moment: m.strftime(FORM)),
        "timestamp": attempt(lambda m=moment: m.timestamp()),
        "from_timestamp_of_own_seconds": attempt(
            lambda m=moment: datetime.fromtimestamp(m.timestamp(), tz=JST).strftime(FORM)
            if isinstance(m.timestamp(), float) else "skipped"
        ),
        "naive_strftime": attempt(lambda m=moment.replace(tzinfo=None): m.strftime(FORM)),
    }

print(json.dumps(out, sort_keys=True, indent=1))
