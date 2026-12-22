"""Call-time host configuration layers, shared by Python wake entry points.

The tracked (or explicitly supplied private) profile owns plugin configuration.
Only the user overlay is restricted to host selectors, key path and cutover tuning.
"""

from copy import deepcopy
import math
import multiprocessing
import os
from pathlib import Path
import re
import sys
import time
import tomllib

SELECTORS = ("dispatch", "producers")
OVERLAY_KEYS = {
    "dispatch": {"enabled", "bridge_start_method"},
    "producers": {"enabled", "signing_key"},
    "cutover": {"ack_timeout_s", "settle_window_s"},
    "event_wake": {"sessions", "drill_sessions"},
}
#: A session slug as every hook and the CLI read it.
SLUG = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*\Z")
#: ``[event_wake]`` session lists in the host overlay must sit on one line, as the hook's
#: bash reader parses them; a multi-line array would split the two readers' verdicts.
ONE_LINE_LIST = re.compile(
    r"^[ \t]*(sessions|drill_sessions)[ \t]*=[ \t]*\[[^\]\n]*\][ \t]*(#[^\n]*)?$", re.M
)


BRIDGE_START_METHODS = ("fork", "forkserver", "spawn")
"""How the bridge starts each rung child: ``[dispatch].bridge_start_method``.

``spawn`` is the one method Windows has: each rung child is a fresh interpreter that
unpickles its handler, exactly as a ``forkserver`` child does.
"""


def bridge_start_method(document):
    """The configured start method, else forkserver, or spawn where there is no fork.

    macOS: a forked child of the threaded daemon aborts (-6) or segfaults (-11) when it
    resolves the system proxy settings, which a rung does when it builds an HTTP client.

    Linux: a forked child inherits the daemon's whole heap, and CPython's reference-count
    writes copy those pages almost at once. A measured rung child held 376 MiB of new
    private memory 4 s after its fork. A forkserver child starts from the small
    pre-imported server instead (``FORKSERVER_PRELOAD``).
    """
    section = document.get("dispatch")
    value = section.get("bridge_start_method") if isinstance(section, dict) else None
    if value is None:
        return (
            "forkserver"
            if "forkserver" in multiprocessing.get_all_start_methods()
            else "spawn"
        )
    if not isinstance(value, str) or value not in BRIDGE_START_METHODS:
        raise ValueError("invalid-bridge-start-method")
    return value


BRIDGE_DEFAULTS = {
    "retry_s": 60,
    "alarm_after_s": 600,
    "alarm_min_failures": 5,
    "retained_events_max": 1000,
    "start_wait_s": 5,
}
"""``[bridge]``: the bridge's retry and alarm thresholds, how many completed calls' Events a
rung keeps while the writer lock is busy, and how long a pass waits for a rung's process start
before it moves on and collects the start later."""


def bridge_settings(document):
    """``[bridge]`` over its defaults. A missing, non-positive or non-numeric value keeps
    its default, so a bad edit can never switch the bridge's own recovery off."""
    section = document.get("bridge")
    section = section if isinstance(section, dict) else {}
    settings = dict(BRIDGE_DEFAULTS)
    for key in settings:
        value = section.get(key)
        if (
            not isinstance(value, bool)
            and isinstance(value, (int, float))
            and math.isfinite(value)
            and value > 0
        ):
            settings[key] = value
    return settings


EVENT_WAKE_DEFAULTS = {
    "daemon_fresh_s": 300,
    "watch_proof_max_age_s": 180,
    "watch_proof_grace_s": 180,
    "watch_proof_every_s": 60,
    "alarm_after_s": 900,
    "recover_after_s": 600,
    "delivery_ack_max_age_s": 300,
    "ack_timeout_s": 30,
}
"""``[event_wake]`` health thresholds, read at call time."""


def event_wake_settings(document):
    """``[event_wake]`` thresholds over their defaults; a bad value keeps its default."""
    section = document.get("event_wake")
    section = section if isinstance(section, dict) else {}
    settings = dict(EVENT_WAKE_DEFAULTS)
    for key in settings:
        value = section.get(key)
        if (
            not isinstance(value, bool)
            and isinstance(value, (int, float))
            and math.isfinite(value)
            and value > 0
        ):
            settings[key] = value
    return settings


GIT_INBOX_READ_DEFAULTS = {"stall_s": 60, "ceiling_s": 600}
"""``[git_inbox_read]``: the event-mode doorbell read's stall window and its fetch's far
wall-clock ceiling, read at call time. The ceiling exists because the stall options bound HTTP
only: an ssh fetch whose peer answers keepalives while its upload-pack stalls would otherwise
hold the serialized read group forever."""


def git_inbox_read_settings(document):
    """``[git_inbox_read]`` over its defaults; a bad value keeps its default."""
    section = document.get("git_inbox_read")
    section = section if isinstance(section, dict) else {}
    settings = dict(GIT_INBOX_READ_DEFAULTS)
    for key in GIT_INBOX_READ_DEFAULTS:
        value = section.get(key)
        if (
            not isinstance(value, bool)
            and isinstance(value, (int, float))
            and math.isfinite(value)
            and value > 0
        ):
            settings[key] = value
    return settings


def _slugs(document, key):
    section = document.get("event_wake")
    values = section.get(key) if isinstance(section, dict) else None
    if not isinstance(values, list):
        return frozenset()
    return frozenset(v for v in values if isinstance(v, str) and SLUG.match(v))


def event_wake_sessions(document):
    """``[event_wake].sessions`` (host overlay): proof sessions the switch covers."""
    return _slugs(document, "sessions")


def event_wake_drill_sessions(document):
    """``[event_wake].drill_sessions``: proof sessions whose health reads failed."""
    return _slugs(document, "drill_sessions")


def event_wake_machines(document):
    """``[event_wake].machines``: where event delivery replaces the inbox Monitor."""
    section = document.get("event_wake")
    machines = section.get("machines") if isinstance(section, dict) else None
    if not isinstance(machines, list):
        return frozenset()
    return frozenset(m for m in machines if isinstance(m, str) and m)


#: The host overlay's path under the user config directory, unless the host names its own.
OVERLAY_NAME = "agent-wake/wake-dispatch.toml"
#: The environment variable naming a last, whole-file override, unless the host names its own.
ENVIRONMENT_VARIABLE = "AGENT_WAKE_DISPATCH_CONFIG"


def _read_toml(path):
    """Read the CLI profile. An absent file has the same meaning as an empty one."""
    try:
        return tomllib.loads(Path(path).read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}


def overlay_path(environ=None, *, name=OVERLAY_NAME):
    env = os.environ if environ is None else environ
    home = Path(env.get("HOME") or env.get("USERPROFILE") or Path.home())
    if sys.platform == "win32" or env.get("OS") == "Windows_NT":
        home = Path(env.get("USERPROFILE") or home)
        directory = Path(env.get("APPDATA") or home / "AppData/Roaming")
    else:
        directory = Path(env.get("XDG_CONFIG_HOME") or home / ".config")
    return directory / name


def validate_overlay(document):
    for section, values in document.items():
        if (
            section not in OVERLAY_KEYS
            or not isinstance(values, dict)
            or set(values) - OVERLAY_KEYS[section]
        ):
            raise ValueError("invalid-wake-overlay-key")
        for key, value in values.items():
            if key == "enabled":
                valid = isinstance(value, bool)
            elif key == "signing_key":
                valid = isinstance(value, str) and bool(value)
            elif key == "bridge_start_method":
                valid = isinstance(value, str) and value in BRIDGE_START_METHODS
            elif key in {"sessions", "drill_sessions"}:
                valid = isinstance(value, list) and all(
                    isinstance(slug, str) and SLUG.match(slug) for slug in value
                )
            else:
                valid = (
                    not isinstance(value, bool)
                    and isinstance(value, (int, float))
                    and math.isfinite(value)
                    and value > 0
                )
            if not valid:
                raise ValueError("invalid-wake-overlay-value")
    wake = document.get("event_wake", {})
    # A drill reads health as failed; it is refused for a session the switch does not cover.
    if set(wake.get("drill_sessions", [])) - set(wake.get("sessions", [])):
        raise ValueError("invalid-wake-overlay-value")
    return document


def read_overlay(path):
    try:
        body = path.read_bytes()
    except FileNotFoundError:
        return None
    except OSError:
        raise ValueError("unreadable-wake-overlay") from None
    try:
        text = body.decode("utf-8")
        document = validate_overlay(tomllib.loads(text))
        lists = set(document.get("event_wake", {}))
        if lists - {m.group(1) for m in ONE_LINE_LIST.finditer(text)}:
            raise ValueError("invalid-wake-overlay-value")
    except (ValueError, UnicodeError):
        # Never echo TOML diagnostics: they can include private profile values.
        raise ValueError("invalid-wake-overlay") from None
    return body


def _merge(destination, incoming):
    for key, value in incoming.items():
        if isinstance(value, dict) and isinstance(destination.get(key), dict):
            _merge(destination[key], value)
        else:
            destination[key] = deepcopy(value)


CONFIG_RACY_NS = 2_000_000_000
_RESOLVED: dict[tuple, tuple[tuple, dict, dict]] = {}


def _stamp(path):
    try:
        info = Path(path).stat()
    except OSError:
        return None
    return (
        info.st_dev,
        info.st_ino,
        info.st_size,
        info.st_mtime_ns,
        info.st_ctime_ns,
    )


def resolve(
    default_path,
    environ=None,
    *,
    overlay_name=OVERLAY_NAME,
    environment_variable=ENVIRONMENT_VARIABLE,
):
    env = os.environ if environ is None else environ
    overlay_file = overlay_path(env, name=overlay_name)
    override = env.get(environment_variable)
    paths = (Path(default_path), overlay_file, *([Path(override)] if override else []))
    key = (str(default_path), str(overlay_file), override)
    stamps = tuple(_stamp(path) for path in paths)
    cached = _RESOLVED.get(key)
    if cached is not None and cached[0] == stamps:
        return deepcopy(cached[1]), dict(cached[2])
    document, layers = _resolve(default_path, overlay_file, override)
    floor = time.time_ns() - CONFIG_RACY_NS
    if (
        all(stamp is None or stamp[3] < floor for stamp in stamps)
        and tuple(_stamp(path) for path in paths) == stamps
    ):
        _RESOLVED[key] = (stamps, deepcopy(document), dict(layers))
    else:
        _RESOLVED.pop(key, None)
    return document, layers


def _resolve(default_path, overlay_file, override):
    try:
        document = tomllib.loads(Path(default_path).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        document = {}
    layers = {name: "default" for name in SELECTORS}
    overlay = read_overlay(overlay_file)
    inputs = [("overlay", tomllib.loads(overlay.decode()) if overlay else {})]
    if override:
        try:
            text = Path(override).read_text(encoding="utf-8")
            inputs.append(("environment", tomllib.loads(text)))
        except (OSError, ValueError):
            raise ValueError("invalid-wake-environment-config") from None
    for layer, values in inputs:
        _merge(document, values)
        for name in SELECTORS:
            if isinstance(values.get(name), dict) and "enabled" in values[name]:
                if not isinstance(values[name]["enabled"], bool):
                    raise ValueError("invalid-wake-selector")
                layers[name] = layer
    return document, layers
