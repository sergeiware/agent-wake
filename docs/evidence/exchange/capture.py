"""Run the real commands of two groups against temporary servers and keep what they show.

    uv run --with pillow python docs/evidence/exchange/capture.py

Needs PostgreSQL server binaries. The databases, the git repository and the content check
are throwaway stand-ins from the tests; the commands and both exchangers are the real ones.
"""

import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
sys.path.insert(0, str(ROOT / "tests"))

from mail_stand_ins import agent_wake, eventually, running_cluster  # noqa: E402
from test_mail_exchange import MARKER, Side  # noqa: E402

LINES = []


def show(side, *arguments, body=""):
    result = agent_wake(side.environment, *arguments, body=body)
    LINES.append(f"\x1b[1m{side.group}$ agent-wake {' '.join(arguments)}\x1b[0m")
    LINES.extend((result.stdout + result.stderr).rstrip().splitlines())
    LINES.extend([f"[exit {result.returncode}]", ""])
    return result


def save(name):
    text = HERE / f"{name}.txt"
    text.write_text("\n".join(LINES).rstrip() + "\n", encoding="utf-8")
    render = ROOT / "docs/evidence/v0.1.2/render.py"
    subprocess.run([sys.executable, render, text.with_suffix(".png"), text], check=True)
    LINES.clear()


def main(folder, one, two):
    remote = folder / "exchange.git"
    subprocess.run(["git", "init", "-q", "--bare", remote], check=True)
    a = Side(folder / "a", one, "group-a", "host-a", "group-b", "host-c", remote)
    b = Side(folder / "b", two, "group-b", "host-c", "group-a", "host-a", remote)
    a.session("ann")
    b.session("bob")
    for side in (a, b):
        side.configure(sweep_s=1, look_s=0.5, urgent_gap_s=2)
    show(a, "health")
    with a.running() as first, b.running():
        eventually(
            lambda: one.admin("SELECT 1 FROM mail.sessions WHERE name = 'bob'"), 30
        )
        show(a, "health")
        sent = show(
            a,
            "send",
            "--to",
            "bob@host-c",
            "--subject",
            "question",
            "--urgent",
            body="hi",
        )
        show(
            a,
            "send",
            "--to",
            "bob@host-c",
            "--subject",
            "plan",
            body=f"the {MARKER} plan",
        )
        id = sent.stdout.split()[0]
        eventually(
            lambda: two.admin("SELECT 1 FROM mail.messages WHERE id = %s", id), 30
        )
        show(b, "inbox", "--name", "bob")
        show(b, "done", id, "--result", "answered")
        eventually(
            lambda: one.admin(
                "SELECT finished_at FROM mail.messages WHERE id = %s", id
            )[0][0],
            30,
        )
        # Stored without ``send``'s check, so the exchanger is the one to refuse it.
        refused = a.message("bob@host-c", f"the {MARKER} list")
        eventually(
            lambda: one.admin(
                "SELECT finished_at FROM mail.messages WHERE id = %s", refused
            )[0][0],
            30,
        )
        show(a, "sent")
        show(a, "health")
    LINES.extend(["group-a exchanger log:", *first.log.read_text().splitlines()])
    save("01-send-and-answer")
    show(a, "exchange", "--help")
    show(a, "send", "--help")
    save("02-help-and-off")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="aw-", dir="/tmp") as scratch:
        with running_cluster() as one, running_cluster() as two:
            main(Path(scratch), one, two)
