"""The host's own rule on what may leave: a command that judges a batch of items.

It reads a JSON list on standard input, prints a list with one answer for each item, and
exits 0. An answer is ``{"allowed": true}``, or ``{"allowed": false, "reason": "..."}``,
with ``"final": true`` when the item will never be allowed. Every other outcome means
nothing is sent, and the item may be tried again.
"""

from __future__ import annotations

import json
import subprocess
from dataclasses import dataclass

#: Seconds a check of one batch may take, unless the config says otherwise.
TIMEOUT_S = 60


@dataclass(frozen=True)
class Refusal:
    reason: str
    #: The check judged the item itself, so asking again changes nothing.
    final: bool = False


UNREADABLE = Refusal("the content check gave an unreadable answer")


def _refusal(answer) -> Refusal | None:
    try:
        allowed = answer["allowed"]
        if allowed is True:
            return None
        if allowed is not False:
            return UNREADABLE
        reason = " ".join(str(answer["reason"]).split())
        final = answer.get("final") is True
    except (KeyError, TypeError):
        return UNREADABLE
    printable = "".join(c for c in reason if c.isprintable())
    return Refusal(printable[:300] or "the content check refused it", final)


def judge(command, requests: list, timeout_s: float = TIMEOUT_S) -> list:
    """For each request None when the check allows it, else why it may not be sent."""

    def none_of_them(reason):
        return [Refusal(reason)] * len(requests)

    if not requests:
        return []
    if not command:
        return none_of_them("no content check is configured")
    try:
        done = subprocess.run(
            list(command),
            input=json.dumps(requests).encode("ascii"),
            capture_output=True,
            timeout=timeout_s,
            check=False,
        )
    except subprocess.TimeoutExpired:
        return none_of_them("the content check did not answer in time")
    except (OSError, ValueError) as exc:
        return none_of_them(f"the content check cannot run: {type(exc).__name__}")
    if done.returncode:
        return none_of_them(f"the content check failed with exit {done.returncode}")
    try:
        answers = json.loads(done.stdout)
    except (ValueError, RecursionError):
        return [UNREADABLE] * len(requests)
    if not isinstance(answers, list) or len(answers) != len(requests):
        return [UNREADABLE] * len(requests)
    return [_refusal(answer) for answer in answers]
