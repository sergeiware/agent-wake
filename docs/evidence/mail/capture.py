"""Run the real mail commands in every state and write what a terminal shows.

    uv run --with pillow python docs/evidence/mail/capture.py

Needs PostgreSQL server binaries. The database, the sessions and the Claude Code session
behind the socket are throwaway stand-ins from the tests; the command is the real one.
"""

import subprocess
import sys
import tempfile
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
sys.path.insert(0, str(ROOT / "tests"))

from mail_stand_ins import (  # noqa: E402
    HOSTS,
    SCHEMA,
    Claude,
    Cluster,
    command_environment,
    eventually,
    server_binaries,
)

COMMAND = str(Path(sys.executable).with_name("agent-wake"))


class Screen:
    def __init__(self, name):
        self.name, self.lines = name, []

    def run(self, who, line, body=""):
        """One command line on one host, as typed, with its output and exit status."""
        host, environment = who
        shown = f'echo "{body}" | {line}' if body else line
        done = subprocess.run(
            f"exec 2>&1; {line.replace('agent-wake', COMMAND, 1)}",
            shell=True,
            env=environment,
            input=body,
            capture_output=True,
            text=True,
            check=False,
        )
        self.lines += [f"\x1b[1m{host}$ {shown}\x1b[0m", *done.stdout.splitlines()]
        self.lines += [f"[exit {done.returncode}]", ""]
        return done.stdout

    def save(self):
        text = HERE / f"{self.name}.txt"
        text.write_text("\n".join(self.lines).rstrip() + "\n", encoding="utf-8")
        render = ROOT / "docs/evidence/v0.1.2/render.py"
        picture = text.with_suffix(".png")
        subprocess.run([sys.executable, render, picture, text], check=True)


def main(folder):
    server = Cluster(folder, server_binaries())
    children = []
    try:
        server.admin_sql("CREATE DATABASE mail")
        server.admin(SCHEMA.read_text(encoding="utf-8"))
        sides = {}
        for host, login in HOSTS.items():
            server.admin(f"CREATE ROLE {login} LOGIN IN ROLE mail_host")
            server.admin(
                "INSERT INTO mail.hosts (host, login) VALUES (%s, %s)", host, login
            )
            home = folder / host
            home.mkdir()
            extra = f'[claude]\nhome = "{home}/claude"\n'
            environment = command_environment(home, server.dsn(login), extra)
            sides[host] = host, environment | {"COLUMNS": "100"}
        a, b = sides["host-a"], sides["host-b"]
        b[1]["AGENT_WAKE_SESSION"] = "bob"

        def process():
            child = subprocess.Popen(["sleep", "600"])
            children.append(child)
            return child

        def receive(side):
            log = open(folder / f"{side[0]}.log", "w")
            child = subprocess.Popen([COMMAND, "receive"], env=side[1], stderr=log)
            children.append(child)
            eventually(lambda: "receiving" in (folder / f"{side[0]}.log").read_text())
            return child

        one = Screen("01-help")
        for line in ("--help", "send --help", "session --help"):
            one.run(a, f"agent-wake {line}")
        one.save()

        bob, dan = process(), process()
        claude = Claude(folder, folder / "host-b/claude", bob.pid)
        two = Screen("02-send-and-answer")
        two.run(b, f"agent-wake session up bob --client claude --pid {bob.pid}")
        two.run(b, f"agent-wake session up dan --client other --pid {dan.pid}")
        receive(a)
        receiver = receive(b)
        sent = two.run(
            a,
            'agent-wake send --to bob@host-b --subject "schema change" --work',
            "please check the migration",
        )
        message = sent.split()[0]
        eventually(lambda: claude.lines)
        time.sleep(3)
        two.run(b, "agent-wake inbox")
        two.run(b, f'agent-wake done {message} --result "checked"')
        two.run(b, "agent-wake inbox")
        two.run(a, "agent-wake sent")
        two.run(a, "agent-wake health")
        two.save()

        three = Screen("03-refused")
        three.run(a, "agent-wake send --to bib@host-b --subject hello", "hi")
        three.run(a, "agent-wake send --to bob --subject hello", "hi")
        three.run(
            a, "agent-wake send --to bob@host-b --subject hello --origin me", "hi"
        )
        three.run(
            a,
            f"agent-wake send --to bob@host-b --subject other --id {message}",
            "different text",
        )
        three.run(a, f"agent-wake done {message}")
        three.run(b, "agent-wake receive & sleep 3; kill $!")
        three.save()

        four = Screen("04-waiting-and-retire")
        bob.kill()
        bob.wait()
        time.sleep(2)
        four.run(a, 'agent-wake send --to bob@host-b --subject "for later"', "hi")
        four.run(a, 'agent-wake send --to dan@host-b --subject "no way in"', "hi")
        time.sleep(1)
        four.run(a, "agent-wake sent")
        held = four.run(b, "agent-wake session retire bob")
        old = next(line.split()[0] for line in held.splitlines() if "for later" in line)
        four.run(b, f'agent-wake close {old} --reason "no longer needed"')
        four.run(b, "agent-wake session retire bob")
        four.run(a, "agent-wake send --to bob@host-b --subject again", "hi")
        server.admin(
            "UPDATE mail.messages SET created_at = now() - interval '6 minutes'"
        )
        server.admin("UPDATE mail.sessions SET started_at = now() - interval '1 hour'")
        receiver.kill()
        receiver.wait()
        time.sleep(1)
        four.run(a, "agent-wake health")
        four.save()

        five = Screen("05-database-down")
        server.stop()
        five.run(a, "agent-wake send --to bob@host-b --subject hello", "hi")
        five.run(a, "agent-wake health")
        server.start()
        five.save()
        claude.close()
    finally:
        for child in children:
            child.kill()
            child.wait()
        server.stop()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="aw-", dir="/tmp") as scratch:
        main(Path(scratch))
