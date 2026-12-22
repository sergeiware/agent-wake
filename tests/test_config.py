"""Call-time dispatch configuration: the tracked profile, the host overlay and an override."""

import math
import subprocess
import sys
from pathlib import Path

import pytest

from agent_wake import config

DEFAULT = (
    "[dispatch]\nenabled = false\n"
    'class = "example:Dispatcher"\n'
    "[producers]\nenabled = false\n"
    "[cutover]\nack_timeout_s = 120\n"
)
HOST_NAME = "example-host/wake-dispatch.toml"
HOST_VARIABLE = "EXAMPLE_WAKE_DISPATCH_CONFIG"


@pytest.fixture
def layers(tmp_path, monkeypatch):
    home = tmp_path / "home"
    config_home = tmp_path / "config"
    tracked = tmp_path / "checkout/config/wake-dispatch.toml"
    tracked.parent.mkdir(parents=True)
    tracked.write_text(DEFAULT, newline="")
    overlay = config_home / config.OVERLAY_NAME
    overlay.parent.mkdir(parents=True)
    monkeypatch.setattr(sys, "platform", "linux")
    environ = {
        "HOME": str(home),
        "USERPROFILE": str(home),
        "APPDATA": str(tmp_path / "appdata"),
        "XDG_CONFIG_HOME": str(config_home),
    }
    config._RESOLVED.clear()
    return tmp_path, tracked, overlay, environ


def enabled(document):
    return tuple(document[name]["enabled"] for name in config.SELECTORS)


@pytest.mark.parametrize(
    ("overlay", "override", "expected", "layer_names"),
    [
        (None, None, (False, False), ("default", "default")),
        ("[dispatch]\nenabled = true\n", None, (True, False), ("overlay", "default")),
        ("[producers]\nenabled = true\n", None, (False, True), ("default", "overlay")),
        (
            "[dispatch]\nenabled = true\n[producers]\nenabled = true\n",
            "[dispatch]\nenabled = false\n",
            (False, True),
            ("environment", "overlay"),
        ),
        (
            None,
            "[dispatch]\nenabled = true\n",
            (True, False),
            ("environment", "default"),
        ),
    ],
)
def test_given_layered_files_when_resolved_then_each_selector_comes_from_the_last_layer_setting_it(
    layers, overlay, override, expected, layer_names
):
    tmp_path, tracked, overlay_file, environ = layers
    if overlay is not None:
        overlay_file.write_text(overlay, newline="")
    if override is not None:
        path = tmp_path / "override.toml"
        path.write_text(override, newline="")
        environ[config.ENVIRONMENT_VARIABLE] = str(path)

    document, chosen = config.resolve(tracked, environ)

    assert document["dispatch"]["class"] == "example:Dispatcher"
    assert enabled(document) == expected
    assert tuple(chosen[name] for name in config.SELECTORS) == layer_names
    assert tracked.read_text() == DEFAULT


def test_given_a_host_overlay_name_and_variable_when_resolved_then_only_those_are_read(
    layers,
):
    tmp_path, tracked, default_overlay, environ = layers
    default_overlay.write_text("[dispatch]\nenabled = true\n", newline="")
    environ[config.ENVIRONMENT_VARIABLE] = str(tmp_path / "missing.toml")
    host_overlay = Path(environ["XDG_CONFIG_HOME"]) / HOST_NAME
    host_overlay.parent.mkdir(parents=True)
    host_overlay.write_text("[producers]\nenabled = true\n", newline="")
    override = tmp_path / "host-override.toml"
    override.write_text("[cutover]\nsettle_window_s = 0.5\n", newline="")
    environ[HOST_VARIABLE] = str(override)

    document, chosen = config.resolve(
        tracked, environ, overlay_name=HOST_NAME, environment_variable=HOST_VARIABLE
    )

    assert enabled(document) == (False, True)
    assert chosen == {"dispatch": "default", "producers": "overlay"}
    assert document["cutover"] == {"ack_timeout_s": 120, "settle_window_s": 0.5}


@pytest.mark.parametrize("platform", ["linux", "darwin"])
@pytest.mark.parametrize("xdg", ["unset", "empty"])
def test_given_no_xdg_config_home_when_the_overlay_is_found_then_home_dot_config_is_used(
    layers, monkeypatch, platform, xdg
):
    _, _, _, environ = layers
    monkeypatch.setattr(sys, "platform", platform)
    if xdg == "unset":
        del environ["XDG_CONFIG_HOME"]
    else:
        environ["XDG_CONFIG_HOME"] = ""

    assert config.overlay_path(environ) == (
        Path(environ["HOME"]) / ".config" / config.OVERLAY_NAME
    )


def test_given_windows_when_the_overlay_is_found_then_appdata_is_used(
    layers, monkeypatch
):
    _, _, _, environ = layers
    monkeypatch.setattr(sys, "platform", "win32")
    del environ["XDG_CONFIG_HOME"]

    assert (
        config.overlay_path(environ) == Path(environ["APPDATA"]) / config.OVERLAY_NAME
    )
    del environ["APPDATA"]
    assert config.overlay_path(environ) == (
        Path(environ["USERPROFILE"]) / "AppData/Roaming" / config.OVERLAY_NAME
    )


def test_given_git_bash_on_windows_when_the_overlay_is_found_then_appdata_is_used(
    layers, monkeypatch
):
    _, _, _, environ = layers
    monkeypatch.setattr(sys, "platform", "cygwin")
    environ["OS"] = "Windows_NT"

    assert (
        config.overlay_path(environ) == Path(environ["APPDATA"]) / config.OVERLAY_NAME
    )


def test_given_a_host_name_when_the_overlay_is_found_then_that_name_is_joined(layers):
    _, _, _, environ = layers

    assert config.overlay_path(environ, name=HOST_NAME) == (
        Path(environ["XDG_CONFIG_HOME"]) / HOST_NAME
    )


@pytest.mark.parametrize(
    "body",
    [
        "[dispatch]\nenabld = true\n",
        "[producer]\nenabled = true\n",
        '[producers]\nstate_dir = "forbidden"\n',
        '[dispatch]\nclass = "forbidden"\n',
        "[cutover]\nack_timout_s = 1\n",
        "[unknown]\nenabled = true\n",
        '[dispatch]\nenabled = "true"\n',
        '[dispatch]\nbridge_start_method = "bogus"\n',
        "[dispatch]\nbridge_start_method = true\n",
        '[dispatch]\nbridge_start_method = ""\n',
        "[cutover]\nack_timeout_s = 0\n",
        "[cutover]\nack_timeout_s = true\n",
        '[producers]\nsigning_key = ""\n',
        '[event_wake]\nsessions = ["-bad"]\n',
        '[event_wake]\nsessions = ["a"]\ndrill_sessions = ["b"]\n',
        '[event_wake]\nsessions = [\n  "a",\n]\n',
        "not toml",
        "dispatch = 1\n",
    ],
)
def test_given_a_bad_overlay_when_resolved_then_it_refuses_without_echoing_it(
    layers, body
):
    _, tracked, overlay, environ = layers
    overlay.write_text(body, newline="")

    with pytest.raises(ValueError, match="^invalid-wake-overlay$") as refused:
        config.resolve(tracked, environ)

    assert refused.value.__cause__ is None
    assert refused.value.__suppress_context__


def test_given_an_unreadable_overlay_when_resolved_then_it_refuses(layers):
    _, tracked, overlay, environ = layers
    overlay.mkdir()

    with pytest.raises(ValueError, match="^unreadable-wake-overlay$"):
        config.resolve(tracked, environ)


def test_given_a_broken_override_when_resolved_then_it_refuses(layers):
    tmp_path, tracked, _, environ = layers
    environ[config.ENVIRONMENT_VARIABLE] = str(tmp_path / "missing.toml")

    with pytest.raises(ValueError, match="^invalid-wake-environment-config$"):
        config.resolve(tracked, environ)


def test_given_a_non_boolean_selector_in_the_override_when_resolved_then_it_refuses(
    layers,
):
    tmp_path, tracked, _, environ = layers
    override = tmp_path / "override.toml"
    override.write_text('[dispatch]\nenabled = "yes"\n', newline="")
    environ[config.ENVIRONMENT_VARIABLE] = str(override)

    with pytest.raises(ValueError, match="^invalid-wake-selector$"):
        config.resolve(tracked, environ)


def test_given_an_unreadable_profile_when_resolved_then_it_is_empty(layers):
    tmp_path, _, _, environ = layers

    document, chosen = config.resolve(tmp_path / "missing.toml", environ)

    assert document == {}
    assert chosen == {"dispatch": "default", "producers": "default"}


def test_given_allowlisted_tuning_and_signing_path_when_merged_then_they_merge_per_key(
    layers,
):
    _, tracked, overlay, environ = layers
    overlay.write_text(
        '[producers]\nsigning_key = "private-profile/signing.key"\n'
        "[cutover]\nsettle_window_s = 0.25\n"
        '[event_wake]\nsessions = ["a", "b"]\ndrill_sessions = ["a"]\n',
        newline="",
    )

    document, _ = config.resolve(tracked, environ)

    assert document["producers"] == {
        "enabled": False,
        "signing_key": "private-profile/signing.key",
    }
    assert document["cutover"] == {"ack_timeout_s": 120, "settle_window_s": 0.25}
    assert config.event_wake_sessions(document) == {"a", "b"}
    assert config.event_wake_drill_sessions(document) == {"a"}


def test_given_an_unchanged_old_tree_when_resolved_twice_then_the_cached_copy_is_independent(
    layers, monkeypatch
):
    _, tracked, overlay, environ = layers
    overlay.write_text("[dispatch]\nenabled = true\n", newline="")
    monkeypatch.setattr(config, "CONFIG_RACY_NS", -(10**18))
    first, _ = config.resolve(tracked, environ)
    first["dispatch"]["enabled"] = False

    second, _ = config.resolve(tracked, environ)

    assert second["dispatch"]["enabled"] is True
    overlay.write_text("[dispatch]\nenabled = false\n\n", newline="")
    third, _ = config.resolve(tracked, environ)
    assert third["dispatch"]["enabled"] is False


@pytest.mark.parametrize("method", ["fork", "forkserver", "spawn"])
def test_given_a_start_method_when_read_then_it_is_returned(method):
    assert (
        config.bridge_start_method({"dispatch": {"bridge_start_method": method}})
        == method
    )


def test_given_no_start_method_when_read_then_forkserver_or_spawn_applies(monkeypatch):
    monkeypatch.setattr(
        config.multiprocessing, "get_all_start_methods", lambda: ["fork", "forkserver"]
    )
    assert config.bridge_start_method({}) == "forkserver"
    monkeypatch.setattr(
        config.multiprocessing, "get_all_start_methods", lambda: ["spawn"]
    )
    assert config.bridge_start_method({"dispatch": "x"}) == "spawn"


@pytest.mark.parametrize("value", ["bogus", "", True, 1])
def test_given_an_invalid_start_method_when_read_then_it_refuses(value):
    with pytest.raises(ValueError, match="^invalid-bridge-start-method$"):
        config.bridge_start_method({"dispatch": {"bridge_start_method": value}})


@pytest.mark.parametrize(
    ("reader", "section", "defaults"),
    [
        (config.bridge_settings, "bridge", config.BRIDGE_DEFAULTS),
        (config.event_wake_settings, "event_wake", config.EVENT_WAKE_DEFAULTS),
        (
            config.git_inbox_read_settings,
            "git_inbox_read",
            config.GIT_INBOX_READ_DEFAULTS,
        ),
    ],
)
def test_given_threshold_tables_when_read_then_only_positive_finite_numbers_replace_defaults(
    reader, section, defaults
):
    keys = sorted(defaults)
    good, *bad = keys
    table = {good: 7.5, "unknown": 3}
    bad_values = [0, -1, True, "5", math.inf, math.nan]
    for index, key in enumerate(bad):
        table[key] = bad_values[index % len(bad_values)]

    assert reader({}) == defaults
    assert reader({section: "not a table"}) == defaults
    assert reader({section: table}) == {**defaults, good: 7.5}


def test_given_event_wake_lists_when_read_then_only_valid_entries_are_kept():
    document = {
        "event_wake": {
            "sessions": ["a", "-b", 3, "c.d"],
            "drill_sessions": "a",
            "machines": ["host-a", "", 4],
        }
    }

    assert config.event_wake_sessions(document) == {"a", "c.d"}
    assert config.event_wake_drill_sessions(document) == frozenset()
    assert config.event_wake_machines(document) == {"host-a"}
    assert config.event_wake_machines({}) == frozenset()


def test_given_the_template_profile_when_resolved_then_every_value_is_the_default(
    layers,
):
    _, _, _, environ = layers
    template = Path(__file__).resolve().parents[1] / "examples" / "agent-wake.toml"

    document, chosen = config.resolve(template, environ)

    assert enabled(document) == (False, False)
    assert chosen == {"dispatch": "default", "producers": "default"}
    assert document["bridge"] == config.BRIDGE_DEFAULTS
    assert document["event_wake"] == config.EVENT_WAKE_DEFAULTS
    assert config.bridge_settings(document) == config.BRIDGE_DEFAULTS
    assert config.event_wake_settings(document) == config.EVENT_WAKE_DEFAULTS


def test_given_the_bridge_table_when_read_then_start_wait_defaults_to_five_and_the_config_overrides_it(
    layers,
):
    _, tracked, _, environ = layers
    default, _ = config.resolve(tracked, environ)
    tracked.write_text(DEFAULT + "[bridge]\nstart_wait_s = 0.5\n", newline="")
    config._RESOLVED.clear()
    overridden, _ = config.resolve(tracked, environ)

    assert config.BRIDGE_DEFAULTS["start_wait_s"] == 5
    assert config.bridge_settings(default)["start_wait_s"] == 5
    assert config.bridge_settings(overridden)["start_wait_s"] == 0.5
    assert config.bridge_settings({"bridge": {"start_wait_s": 0}})["start_wait_s"] == 5


def test_given_the_event_wake_table_when_read_then_watch_proof_and_ack_defaults_hold_and_the_config_overrides_ack_timeout(
    layers,
):
    _, tracked, _, environ = layers
    default, _ = config.resolve(tracked, environ)
    tracked.write_text(DEFAULT + "[event_wake]\nack_timeout_s = 7.5\n", newline="")
    config._RESOLVED.clear()
    overridden, _ = config.resolve(tracked, environ)

    settings = config.event_wake_settings(default)
    assert settings["watch_proof_max_age_s"] == 180
    assert settings["watch_proof_every_s"] == 60
    assert settings["ack_timeout_s"] == 30
    assert config.event_wake_settings(overridden)["ack_timeout_s"] == 7.5
    zero = config.event_wake_settings({"event_wake": {"ack_timeout_s": 0}})
    assert zero["ack_timeout_s"] == 30


def test_given_config_files_when_resolved_then_none_is_read_in_the_locale_encoding(
    layers,
):
    tmp_path, tracked, _, environ = layers
    override = tmp_path / "override.toml"
    override.write_text("# \u276f prompt\n", encoding="utf-8")
    environ[config.ENVIRONMENT_VARIABLE] = str(override)
    code = (
        "import sys; from agent_wake import config; "
        f"config.resolve(sys.argv[1], {environ!r})"
    )

    completed = subprocess.run(
        [
            sys.executable,
            "-X",
            "warn_default_encoding",
            "-W",
            "error::EncodingWarning",
            "-c",
            code,
            str(tracked),
        ],
        capture_output=True,
        text=True,
        check=False,
    )

    assert completed.returncode == 0, completed.stderr
