# weblog - the log pipeline github_backup's Web UI hangs its files behind

Four questions, answered the way the pinned Python answers them:

| file | the question | what it follows |
| --- | --- | --- |
| `format.go` | what line a record becomes: `asctime` in JST, the level name Python would print, the thread id reduced like `record.thread % 1_000_000`, milliseconds padded to three digits | `JSTFormatter.format` and `JST` in web.py, read from the reference copy in `evidence/`. Year digits at the early bounds stay Python's own (`999-01-01`, not `0999`), which is where a port written from prose flips. |
| `rotating.go` | when a file rolls, how many times it retries, what happens to a base that was deleted or is not a regular file | `WindowsRotatingFileHandler`: `max_retries 5` with sleeps from 0.1s, the rename chain, and the refusals measured in `evidence/probes/`. The roll test counts characters over a byte position exactly as `shouldRollover` does. |
| `handler.go` | the text a `slog` record turns into before the queue | the format string `%(asctime)s - %(levelname)s - %(thread_short)s - %(message)s`, including attribute and group rendering rules that slog itself decides (a bound `LogValuer` is asked at call time; empty groups emit nothing). |
| `pipeline.go` | delivery: one unbounded queue, several destinations, and what a shutdown owes each of them | `QueueListener(log_queue, *handlers)` with no keyword, so `respect_handler_level` is False - read off that signature on both interpreters and confirmed by pushing INFO through a listener whose handler level is ERROR (`evidence/probes/probe_queue_listener_levels.py`). There is deliberately no per-destination threshold field for that reason; `MinLevelFilter` and the client-connection filter are filters, matching `Handler.handle` which filters then emits. |

Nothing here is a description of the Python's behaviour: the expected lines and rotation results come
out of the Python classes themselves. See NOTICE for where `evidence/web.py` came from and why its
bytes are pinned.

## What "parity" rests on here

1. `testdata/golden/web-log-windows.json` (CPython 3.11.9, the interpreter the app runs on) and
   `web-log-linux.json` (CPython 3.12.3, the gate host): formatted cases fabricate `LogRecord` fields
   and call the extracted `JSTFormatter.format`; rotation cases run the extracted
   `WindowsRotatingFileHandler` against real files and record the directory contents byte-for-byte.
   Two fixtures because a rotating handler writes text mode: a line's bytes depend on newline
   translation while `shouldRollover` adds `len(msg)` counted over characters to that position. A
   shared fixture would hide exactly that mixing.
2. The `references` block inside each fixture pins sha256 of the `web.py` the answers came from, and
   `golden_test.go` refuses to run before `evidence/web.py` hashes to it - so an edited or newer
   reference stops the parity test instead of quietly passing against stale answers.
3. Unit-level promises worth naming: `TestBaseStaysAbsoluteAfterTheWorkingDirectoryMoves` (the base is
   resolved once, as `FileHandler.__init__` does with its abspath), `TestNonRegularBaseIsNeverRolled` and
   `TestDestinationThatCannotRollIsNeverAskedItsPosition` (bpo-45401-style refusals, measured on unix),
   `TestARacingStopLeavesNoReportBehindIt` (a report that would arrive after `stop()` returned is
   dropped rather than queued), `TestBelowThresholdNeverReadsTheClock`.

## Regenerating after a change to the reference

```
# the case fixture, on the interpreter production runs (run from this checkout):
python evidence/gen_weblog.py
# or carry web.py + the generator to any interpreter in one self-contained ASCII script:
python evidence/run_gen_remote.py > bundle.py
Get-Content bundle.py -Raw | ssh javrename "wsl -e /mnt/d/code/github_backup/.venv/Scripts/python.exe -"
```

The runner prints `FIXTURE web-log-<os>.json`, then the bytes between `B64BEGIN`/`B64END`; write them
to `testdata/golden/`. Keep `evidence/web.py` and the hash chain together: that pin is what makes
"green here" mean "green against the code the app runs".

## Gates

CI runs ubuntu + windows (`gofmt`, `go vet`, tests, `-race` where a cgo toolchain exists). The race
matrices are not decoration: delivery goes through a queue with a listener goroutine, a stop can win
while records are in flight, and rotating handlers roll from several writers. The extraction itself was
checked against Go on WSL2 too (vet, tests twice, `-race`).
