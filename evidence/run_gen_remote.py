"""Run evidence/gen_weblog.py under another interpreter, in one command.

The fixture's authority is the interpreter production runs on: Dockerfile pins
`python:3.11-slim`, the app host's venv reports 3.11.9, and stdlib rotation
rules changed after that (3.12.5+ refuses to roll an empty file). Regenerating
web-log-windows.json therefore means running this against that venv; the Linux
fixture comes from the gate host's own python3.

A remote command line cannot carry a multi-file tree through this shell pair, so
web.py and the generator travel inside one self-contained ASCII script: the
runner writes both to a temporary checkout, execs the generator there (whose path
logic puts the fixture next to that fake tree) and prints the result base64.

    python evidence/run_gen_remote.py > bundle.py
    Get-Content bundle.py -Raw | ssh javrename "wsl -e /mnt/d/code/github_backup/.venv/Scripts/python.exe -"

The response names the fixture the interpreter chose (FIXTURE ...) and then
carries its bytes between B64BEGIN/B64END.
"""
import base64
import sys
from pathlib import Path

root = Path(__file__).resolve().parents[1]
web = (root / "evidence/web.py").read_bytes()
gen = (root / "evidence/gen_weblog.py").read_bytes()

RUNNER = (
    "import base64, glob, os, tempfile\n"
    "tree = tempfile.mkdtemp(prefix='gb-weblog-gen-')\n"
    "evid = os.path.join(tree, 'evidence')\n"
    "gold = os.path.join(tree, 'testdata', 'golden')\n"
    "os.makedirs(evid); os.makedirs(gold)\n"
    "WEB = base64.b64decode('@WEB@')\n"
    "GEN = base64.b64decode('@GEN@')\n"
    "path = os.path.join(evid, 'gen_weblog.py')\n"
    "open(os.path.join(evid, 'web.py'), 'wb').write(WEB)\n"
    "exec(compile(GEN.decode('utf-8'), path, 'exec'), {'__file__': path, '__name__': '__main__'})\n"
    "names = sorted(glob.glob(os.path.join(gold, 'web-log-*.json')))\n"
    "if len(names) != 1:\n"
    "    raise SystemExit('expected one fixture, found ' + repr(names))\n"
    "print('FIXTURE ' + os.path.basename(names[0]))\n"
    "print('B64BEGIN')\n"
    "print(base64.b64encode(open(names[0], 'rb').read()).decode('ascii'))\n"
    "print('B64END')\n"
).replace("@WEB@", base64.b64encode(web).decode("ascii")).replace("@GEN@", base64.b64encode(gen).decode("ascii"))

sys.stdout.write(RUNNER)
