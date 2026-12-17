"""Whether concurrent threads' write() calls can interrupt each other.

logging's error path - and this port's Pipeline.note - reports with one whole
string per write, from whichever thread hit the failure. Two things follow from
how CPython hands that string over, and both are measured here rather than
assumed:

  - builtin print() performs two write() calls (the text, then its terminator), so
    two threads' reports can meet between them even before any buffering is asked
    about;
  - whether a single write() call arrives as one contiguous run of bytes decides
    whether the port needs a lock of its own. Each thread writes a record made of
    one digit repeated, opened in binary mode so nothing translates the line end;
    a line carrying two different digits is a record another thread interrupted.
"""
import concurrent.futures
import json
import os
import sys
import tempfile

RECORD_LENGTH = 4000


class Recorder:
    def __init__(self):
        self.calls = []

    def write(self, text):
        self.calls.append(text)
        return len(text)

    def flush(self):
        pass


def probe_print_split():
    recorder = Recorder()
    print("one report", file=recorder)
    return {"write_calls": recorder.calls}


def probe_contiguous_writes(path, threads=16, rounds=20, split=False):
    """One record per write from each thread; every record names its own digit."""

    def worker(index):
        payload = bytes([ord("0") + (index % 10)]) * RECORD_LENGTH
        terminator = b"\n"
        written = 0
        for _ in range(rounds):
            if split:
                # What print(payload) does: the text and the newline separately.
                written += stream.write(payload)
                written += stream.write(terminator)
            else:
                written += stream.write(payload + terminator)
        return written

    with open(path, "wb") as stream:
        with concurrent.futures.ThreadPoolExecutor(max_workers=threads) as pool:
            written = sum(pool.map(worker, range(threads)))

    with open(path, "rb") as handle:
        data = handle.read()
    lines = [line.rstrip(b"\r") for line in data.split(b"\n")]
    bodies = [line for line in lines if line]
    interrupted = [
        len(line)
        for line in bodies
        if len(set(line)) != 1 or len(line) != RECORD_LENGTH
    ]
    return {
        "expected_records": threads * rounds,
        "bytes_through_the_stream": written,
        "bytes_on_disk": len(data),
        "records_received": len(bodies),
        "records_interrupted_by_another_thread": len(interrupted),
        "examples_of_lengths": sorted({length for length in interrupted})[:4],
    }


directory = tempfile.mkdtemp(prefix="gb-stderr-")
single_path = os.path.join(directory, "one-call.txt")
split_path = os.path.join(directory, "print-style.txt")

out = {
    "py": sys.version.split()[0],
    "platform": sys.platform,
    "print_write_calls": probe_print_split(),
    "one_write_per_record": probe_contiguous_writes(single_path),
    "print_style_two_writes": probe_contiguous_writes(split_path, split=True),
}
for path in (single_path, split_path):
    if os.path.exists(path):
        os.remove(path)
os.rmdir(directory)
print(json.dumps(out, sort_keys=True, indent=1))
