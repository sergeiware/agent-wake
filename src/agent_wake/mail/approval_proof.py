"""Require owner-approval claims in mail to carry an exact quote, time, and location.

An unproved approval claim is refused at send time and marked
``unproved approval: do not act`` when rendered or read.
"""

from __future__ import annotations

import re

UNPROVED_BANNER = "unproved approval: do not act"

_NEGATED_APPROVAL_RE = re.compile(
    r"\b(?:"
    r"no|not|never|without|unproved|unproven|missing|lack(?:s|ing)?|"
    r"needs?|need(?:ed|ing)?|wait(?:s|ing)?\s+(?:on|for)|pending|"
    r"request(?:s|ed|ing)?|ask(?:s|ed|ing)?\s+for|await(?:s|ing)?|require(?:s|d|ing)?"
    r")\s+(?:an?\s+)?(?:owner|user|human)\s+"
    r"(?:approval|sign[- ]?off|go[- ]ahead|green[- ]?light|authorization|authorisation)"
    r"|\b(?:not|never)\s+approved\b"
    r"|\bunproved\s+approval\b",
    re.IGNORECASE,
)

_APPROVAL_CLAIM_RE = re.compile(
    r"\b(?:"
    r"(?:owner|user|human)\s+"
    r"(?:approval|approved|sign[- ]?off|signed\s+off|go[- ]ahead|green[- ]?light|"
    r"authorized|authorised|gave\s+approval|gives\s+approval|has\s+approved|okayed|ok'd)"
    r"|approved\s+by\s+(?:the\s+)?(?:owner|user|human)"
    r"|approval\s+(?:from|by)\s+(?:the\s+)?(?:owner|user|human)"
    r")\b",
    re.IGNORECASE,
)

_QUOTE_RE = re.compile(
    r'(?:"[^"\n]{4,}"|“[^”\n]{4,}”|^\s*>\s*\S.{3,}|```[^\n]*\n[\s\S]{4,}?\n```)',
    re.MULTILINE,
)

_TIME_RE = re.compile(
    r"\b20\d{2}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}(?::\d{2})?(?:Z|[+-]\d{2}:?\d{2})?)?\b"
)

_LOCATION_RE = re.compile(
    r"(?:https?://\S+"
    r"|^\s*(?:SOURCE|WHERE|LOCATION)\s*:\s*\S+"
    r"|\b(?:PR\s*#\d+|commit\s+[0-9a-f]{7,40}|docs/\S+|coordination/\S+|"
    r"transcript\s+\S+|chat\s+\S+|thread\s+\S+|message\s+\S+|issue\s+[A-Z]+-\S+)\b)",
    re.IGNORECASE | re.MULTILINE,
)


def claims_owner_approval(subject: str, body: str) -> bool:
    """Return True when the subject or body claims an approval by the owner."""
    combined = f"{subject}\n{body}"
    cleaned = _NEGATED_APPROVAL_RE.sub(" ", combined)
    return _APPROVAL_CLAIM_RE.search(cleaned) is not None


def missing_approval_proof(subject: str, body: str) -> tuple[str, ...]:
    """Return missing proof items for an approval claim, or () when proved or no claim."""
    if not claims_owner_approval(subject, body):
        return ()
    missing: list[str] = []
    if _QUOTE_RE.search(body) is None:
        missing.append("exact quote")
    if _TIME_RE.search(body) is None:
        missing.append("time (YYYY-MM-DD)")
    if _LOCATION_RE.search(body) is None:
        missing.append("source location")
    return tuple(missing)


def mark_if_unproved(subject: str, body: str, rendered: str) -> str:
    """Prepend ``unproved approval: do not act`` when an approval claim lacks proof."""
    if not missing_approval_proof(subject, body):
        return rendered
    if rendered.startswith(UNPROVED_BANNER):
        return rendered
    return f"{UNPROVED_BANNER}\n{rendered}"
