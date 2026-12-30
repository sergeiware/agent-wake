"""The host's own rule on what may leave: a command that judges one item at a time.

It reads one JSON object on standard input and prints ``{"allowed": true}``, or
``{"allowed": false, "reason": "..."}``, and exits 0. Every other outcome means the item
is not sent.
"""

from __future__ import annotations

import json
import subprocess

#: Seconds a check may take, unless the config says otherwise.
TIMEOUT_S = 10


def refusal(command, request: dict, timeout_s: float = TIMEOUT_S) -> str | None:
    """Why ``request`` may not be sent, or None when the check allows it."""
    if not command:
        return "no content check is configured"
    try:
        done = subprocess.run(
            list(command),
            input=json.dumps(request).encode("ascii"),
            capture_output=True,
            timeout=timeout_s,
            check=False,
        )
    except subprocess.TimeoutExpired:
        return "the content check did not answer in time"
    except (OSError, ValueError) as exc:
        return f"the content check cannot run: {type(exc).__name__}"
    if done.returncode:
        return f"the content check failed with exit {done.returncode}"
    try:
        answer = json.loads(done.stdout)
        allowed = answer["allowed"]
        if allowed is True:
            return None
        if allowed is not False:
            raise ValueError
        reason = " ".join(str(answer["reason"]).split())
    except (ValueError, KeyError, TypeError, RecursionError):
        return "the content check gave an unreadable answer"
    printable = "".join(c for c in reason if c.isprintable())
    return printable[:300] or "the content check refused it"
