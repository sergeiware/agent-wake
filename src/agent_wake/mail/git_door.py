"""The door to the other group: one branch of a git repository for each direction.

The clone is bare and nothing is ever checked out, so a path or a link in the other
group's branch is never followed. Git runs from argument lists, without a shell and with
hooks off.
"""

from __future__ import annotations

import os
import subprocess
import time
from dataclasses import dataclass
from pathlib import Path

from .store import MailError

#: Seconds one git command may take.
TIMEOUT_S = 120
IDENTITY = "agent-wake <agent-wake@localhost>"
PROCESSED = "refs/exchange/processed"
NEXT = "refs/exchange/next"


class GitFailed(MailError):
    """Git did not do what was asked. Nothing is lost; the next sweep tries again."""


@dataclass(frozen=True)
class Entry:
    mode: str
    kind: str
    sha: str
    size: int


class GitDoor:
    def __init__(self, folder: Path, repository: str, group: str, far_group: str):
        self.folder, self.repository = Path(folder), repository
        self.own = f"refs/heads/from/{group}"
        self.far = f"refs/heads/from/{far_group}"

    def _git(self, *arguments, input: bytes = b"") -> bytes:
        environment = {
            key: value for key, value in os.environ.items() if key[:4] != "GIT_"
        }
        for key in ("GIT_SSH", "GIT_SSH_COMMAND"):
            if key in os.environ:
                environment[key] = os.environ[key]
        environment["GIT_TERMINAL_PROMPT"] = "0"
        command = [
            "git",
            f"--git-dir={self.folder}",
            "-c",
            f"core.hooksPath={os.devnull}",
            "-c",
            "protocol.ext.allow=never",
            "-c",
            "transfer.fsckObjects=true",
            *arguments,
        ]
        try:
            done = subprocess.run(
                command,
                input=input,
                capture_output=True,
                env=environment,
                timeout=TIMEOUT_S,
                check=False,
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise GitFailed(f"git {arguments[0]}: {type(exc).__name__}") from exc
        if done.returncode:
            said = " ".join(done.stderr.decode("utf-8", "replace").split())
            raise GitFailed(
                f"git {arguments[0]} exit {done.returncode}: {said[:300]!r}"
            )
        return done.stdout

    def prepare(self):
        if not (self.folder / "HEAD").exists():
            self.folder.mkdir(parents=True, exist_ok=True, mode=0o700)
            self._git("init", "--quiet", "--bare")

    def _remote_tips(self) -> dict[str, str]:
        listed = self._git("ls-remote", "--", self.repository, self.own, self.far)
        rows = (line.split("\t") for line in listed.decode().splitlines())
        return {ref: sha for sha, ref in rows}

    def far_tip(self) -> str | None:
        return self._remote_tips().get(self.far)

    def fetch(self) -> tuple[str | None, str | None]:
        """What the repository holds now: the tip of our branch and of the other one."""
        tips = self._remote_tips()
        if tips:
            self._git(
                "fetch",
                "--quiet",
                "--no-tags",
                "--no-recurse-submodules",
                "--",
                self.repository,
                *(f"+{ref}:refs/exchange/{ref.rsplit('/', 1)[1]}" for ref in tips),
            )
        return tips.get(self.own), tips.get(self.far)

    def files(self, commit: str | None) -> dict[str, Entry]:
        if commit is None:
            return {}
        listed = self._git("ls-tree", "-r", "-z", "-l", "--full-tree", commit)
        found = {}
        for row in filter(None, listed.split(b"\0")):
            about, _, path = row.partition(b"\t")
            mode, kind, sha, size = about.decode("ascii").split()
            found[path.decode("utf-8", "replace")] = Entry(
                mode, kind, sha, int(size) if size.isdigit() else 0
            )
        return found

    def blobs(self, shas) -> dict[str, bytes]:
        wanted = sorted(set(shas))
        if not wanted:
            return {}
        out = self._git("cat-file", "--batch", input="\n".join(wanted).encode() + b"\n")
        found, at = {}, 0
        for sha in wanted:
            end = out.index(b"\n", at)
            size = int(out[at:end].split()[2])
            found[sha] = out[end + 1 : end + 1 + size]
            at = end + size + 2
        return found

    def push(self, base: str | None, writes: dict, removes, message: str):
        """One ordinary commit on top of ``base``, pushed to our own branch only."""

        def data(payload: bytes) -> bytes:
            return b"data %d\n%s\n" % (len(payload), payload)

        stream = [
            f"commit {NEXT}\n".encode(),
            f"committer {IDENTITY} {int(time.time())} +0000\n".encode(),
            data(message.encode()),
            f"from {base}\n".encode() if base else b"",
            *(f"D {path}\n".encode() for path in removes),
            *(
                f"M 100644 inline {path}\n".encode() + data(body)
                for path, body in writes.items()
            ),
            b"done\n",
        ]
        self._git("fast-import", "--quiet", "--done", "--force", input=b"".join(stream))
        self._git("push", "--quiet", "--", self.repository, f"{NEXT}:{self.own}")

    def commits_since(self, commit: str | None, moment: float) -> int:
        if commit is None:
            return 0
        return int(self._git("rev-list", "--count", f"--since={int(moment)}", commit))

    def processed(self) -> str | None:
        """The last commit of the other branch that was taken in completely."""
        found = self._git("for-each-ref", "--format=%(objectname)", PROCESSED)
        return found.decode().strip() or None

    def mark_processed(self, commit: str):
        self._git("update-ref", PROCESSED, commit)
