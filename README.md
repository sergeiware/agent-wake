# agent-wake

Route events to Claude Code, Codex and agy sessions and wake them, on Linux, macOS and Windows.

agent-wake turns a fact (a message arrived, a task changed, a timer fell due, a hook fired)
into an event addressed to one session, a role, an assignee or a machine. Every wait is a
native kernel wait: inotify on Linux, kqueue on macOS and `ReadDirectoryChangesW` on
Windows. Nothing samples on a timer, and a platform with no native backend raises
`WatchUnavailable` instead of returning a watch that never fires.

Release 0.1.13 adds [mail between hosts](#mail-between-hosts) in the `mail` extra. Delivery to live
Claude Code sessions was tested on Linux. Delivery to Codex sessions is not yet tested.

The next release adds [the exchange with another group of hosts](#mail-between-two-groups-of-hosts),
for hosts that cannot reach each other's database. It is off unless the mail config names a far group.

Release 0.1.11 adds the backlog pickup provider and the `agent-wake pickup` command.

Release 0.1.7 stops a closed `WakeSignal` from notifying, reading or closing a descriptor
number another file has reused. Host distributions supply the channels that know where to find
pending items.

## Install

agent-wake needs Python 3.11 or newer and is installed with [uv](https://docs.astral.sh/uv/).
Each `vX.Y.Z` tag has a GitHub Release carrying the wheel and the sdist.

As a tool on your PATH, from a tag:

```sh
uv tool install "agent-wake @ git+https://github.com/sergeiwallace/agent-wake@v0.1.6"
agent-wake --version
```

As a library in your project:

```sh
uv add "agent-wake @ git+https://github.com/sergeiwallace/agent-wake@v0.1.6"
```

From a checkout:

```sh
uv sync
uv run agent-wake --version
```

The only runtime dependency is `pywin32`, and only on Windows. The mail commands need the
extra `agent-wake[mail]`, which adds the PostgreSQL driver and a websocket client.

## Commands

| Command | What it does |
|---|---|
| `agent-wake --version` | Print `agent-wake X.Y.Z` and exit 0. Reads and writes no state. |
| `agent-wake events write --root DIR --kind KIND --subject SLUG` | Write one event record for session `SLUG` under `DIR` and print its path. |
| `agent-wake service show --json [--host H]` | Print the wake service's config and its unit's state as JSON. |
| `agent-wake service ensure [--json]` | Start the installed service unit if it is not running, and print the result as JSON. |
| `agent-wake service watch --session SLUG` | Run the foreground watcher for one session, when the host registers one. |
| `agent-wake fallback run --root DIR [--once]` | Start fallback for the host, or process one round and exit. |
| `agent-wake fallback status --root DIR` | Print event-path health, pause and delivery coverage without reading a channel. |
| `agent-wake pickup check --session SLUG [--config PATH] [--json]` | Inspect ready backlog pickup eligibility and backoff cadence for an idle session. |
| `agent-wake send`, `done`, `close`, `inbox`, `sent`, `health`, `session`, `receive` | Messages between sessions on several hosts. See [Mail](#mail-between-hosts). |
| `agent-wake exchange` | Carry mail to and from a second group of hosts. See [Mail between two groups](#mail-between-two-groups-of-hosts). |

`events write` lets a shell script raise an event without importing Python. It writes the
record atomically (a staged file, `fsync`, then a rename into place) as
`DIR/<identity>.json`, where the identity is the SHA-256 of the event's source, key,
revision and target. The record is the sorted, compact JSON of `agent_wake.events.Event`,
with the kind as its `source`, the slug as its `key` and session target, and the current
time as its revision and `observed_at`. Read it back with
`Event.from_record(json.loads(path.read_bytes()))`.

`KIND` must match `[A-Za-z0-9_-]+` and `SLUG` must match `[A-Za-z0-9][A-Za-z0-9_-]*`. Any
other value exits 2 with `agent-wake: invalid kind: ...` or `agent-wake: invalid subject: ...`
on stderr and writes nothing. A record that cannot be written exits 1. A usage error exits 2.

```sh
$ agent-wake events write --root events --kind task-change --subject session-a
events/<identity>.json
```

## The wake service, `agent-wake service`

A launcher runs `agent-wake service ensure` before it starts a session, so the host's wake
service is running. `ensure` starts a systemd user unit on Linux or a LaunchAgent on macOS
that is already installed. It never installs, renders or removes one. Windows has no
supported unit manager yet, so there `ensure` reports `unsupported-platform` and runs nothing.

```sh
$ agent-wake service ensure
{"action": "started", "reason": "unit-started", "unit": "agent-wake.service"}
$ agent-wake service show --json --host laptop
{"actions": ["wake"], "active": true, "boot": false, "boot_managed": true, "disabled_reason": null, "enabled": true, "host": "laptop", "mode": "machine", "platform": "systemd", "unit": "agent-wake.service"}
```

| Command | Output | Exit |
|---|---|---|
| `service show --json [--host H]` | one JSON object with sorted keys: `host`, `enabled`, `mode`, `boot`, `actions`, `disabled_reason`, `unit` (empty when unsupported), `platform` (`systemd`, `launchd` or `none`), `active` and `boot_managed` (null when unsupported) | 0 |
| `service ensure [--json]` | one JSON object with sorted keys: `action` (`skipped`, `none`, `started` or `failed`), `reason` and `unit` | 0, or 1 when `action` is `failed` |
| `service watch --session SLUG` | nothing on stdout, diagnostics on stderr | 0 when disabled or in `machine` mode; 2 for an invalid slug, an unreadable or refused config, or no registered session watcher; 1 when the watcher fails |
| a usage error | the argparse message on stderr | 2 |

The `ensure` reason is the config's disabled reason when the service is disabled, else
`unsupported-platform`, `unit-not-installed`, `already-active`, `unit-started` or
`unit-manager-refused`.

Every subcommand takes `--config PATH`. Without it the service reads `[service]` from the file
`AGENT_WAKE_CONFIG` names, else `agent-wake/agent-wake.toml` under the user config directory
(`XDG_CONFIG_HOME`, else `~/.config`; `%APPDATA%` on Windows). A missing file or table means
the service is enabled in `machine` mode for the `wake` action.

```toml
[service]
enabled = true              # default false when the table is present
mode = "machine"            # "machine", "session" or "both"
boot = false
actions = ["wake"]          # any of "wake", "launch", "restart", no repeats
systemd_unit = "agent-wake.service"
launchd_label = "agent-wake"
```

An unknown key or a wrongly typed value disables the whole table, with the reason
`unknown-key:service.<key>` or `malformed:service.<key>`. `enabled = false` gives
`wake-sidecar-disabled`. The LaunchAgent's plist is looked up in `LAUNCH_AGENTS_DIR`, else
`~/Library/LaunchAgents`. Without `--host`, `show` reports this machine's network name.

A host that embeds agent-wake replaces the file config by registering entry points in the
group `agent_wake.service`. `provider` names a callable returning
`(host, ServiceConfig, ServiceUnits)`, and `session-watch` names a callable `(host, slug) -> int`
that runs the session watcher. If two distributions register one name, the command refuses
to start and names both. In Python, `agent_wake.service` holds `load_service`, `show`, `ensure`
and `main`.

The golden outputs in
[`tests/contract/service_port/`](tests/contract/service_port/manifest.json) are the contract.
A consumer can test against a fake `agent-wake` that prints those files.

## Fallback and client adapters

`fallback run` holds one lock under the state root. It prints a JSON snapshot on startup.
A competing runner exits 0 silently. `fallback status` prints the same snapshot on demand.
Each session reports its event path, whether fallback is active, its surfaces in order, and
an explanation when coverage is unavailable. A session with no configured channel provider is
uncovered even if a delivery surface exists. Coverage reports configured routes; it does not
prove that a provider can currently read a channel or that delivery has succeeded. Both commands take `--config PATH` and use
the same config path selection as `service`. Invalid config or duplicate registrations exit
2. State or watcher failures exit 1.

```toml
[fallback]
providers = ["mail"]             # Entry point supplied by a host distribution
queued_max_s = 60
# health_reader = "file"        # Default

[fallback.sessions.inbox]
client = "codex"
thread_id = "example-thread"

[fallback.sessions.claude-worker]
client = "claude"
pane = "%1"

[fallback.sessions.agy-worker]
client = "agy"
pane = "%2"

[fallback.clients.codex]
queue_command = ["example-queue", "--stdin"]
# next_adapter = "host-pane"    # Optional registered adapter, tried after the queue

[fallback.clients.claude]
# Optional command/hook delivery surface (stdin receives the wake prompt):
# deliver_command = ["claude-wake-hook"]
# Optional tmux settings when delivering to a session's `pane`:
# tmux_bin = "tmux"
# expected_commands = ["claude"]

[fallback.clients.agy]
# Optional command delivery surface and durable idempotency receipts (default true):
# deliver_command = ["agy-wake-hook"]
# receipts = true
# tmux_bin = "tmux"

# Optional pause read at startup. Remove it or let the deadline pass to resume.
# [fallback.pause]
# owner = "operator"
# reason = "maintenance"
# until = "2030-01-01T00:00:00Z"
```

Each entry point in `agent_wake.clients`, `agent_wake.channel_providers` or
`agent_wake.health_readers` is a factory accepting `(options, state_root)`. The options
come from `[fallback.<group>.<name>]`, where `<group>` is `clients`,
`channel_providers` or `health_readers`. Factories return a `ClientAdapter`,
`ChannelProvider` or `EventPathReader`, respectively. Adapter surfaces have stable,
unique names per session. A host may supply a `PaneDriver` to `PaneSurface`.
The built-in `no_surface` adapter explicitly leaves a client uncovered.

The Codex adapter appends the session's thread ID as one argument and sends a short list
of pending item references to standard input. The configured command must enqueue without
starting a model turn. Exit 0 means queued, and standard output may supply one opaque
reference for the journal. Acceptance holds the item until a delivery receipt arrives or
`queued_max_s` elapses. On expiry, fallback tries subsequent surfaces. A durable intent
also prevents a restart from running the queue command twice for the same item. An
interrupted invocation gets the same grace period before advancing.

The default health reader looks at `sessions/<slug>/health.json` under the state root.
It expects `{"schema":"agent-wake/health/1","event_path":{"state":"healthy"}}` and
treats missing, unreadable, future-dated, or more than 300-second-old evidence as
`unknown`. The producer must refresh health evidence while it is alive, for example
by including a changing observation timestamp in each atomic record. The runner
arms the evidence expiry even when no other event arrives, and watches those files and
the state's `fallback-notify/` directory. Host providers and custom health readers
publish a filesystem notification there when their inputs change, for example by
atomically publishing a new doorbell file. With every event path healthy, the runner
makes no channel or delivery calls. On an unhealthy path it reads
providers at startup, after notifications, at an armed queue or pause deadline,
and at least every 30 seconds while providers are configured. This bounded rescan
recovers new items if a filesystem notification is missed.

Providers return `agent-wake/item/1` records with a stable source and item ID and
offset-aware timestamps. `ChannelRead.next_cursor` must be JSON-serializable. The
runner persists it after journaling the observations. A successful read with a
cursor gap records the gap and schedules a rescan from the reset cursor. Failed
reads leave their existing cursor intact and are retried while fallback is active.

The append-only `sessions/<slug>/journal.jsonl` holds observations, delivery results
and fallback transitions. Use `Journal.append` to record a `delivered` receipt from
the event path with the same `source` and `item_id` in its `detail`. Keep these
identifiers stable across paths so the receipt
suppresses later fallback delivery. Journal causes and queue references should be safe
to retain in local diagnostics.

## Mail between hosts

Sessions on several hosts can send each other messages through one PostgreSQL table. Install it
with the extra: `agent-wake[mail]`.

```sh
$ agent-wake send --to bob@host-b --subject "schema change landed" --work < note.txt
3f2a9c1e-5b0d-4c47-9a55-0d6c1f6f2b11 bob@host-b
```

| Exit of `send` | Meaning |
|---|---|
| 0 | Stored. Prints an id and address for each recipient, and says so if a session is not running. |
| 2 | Refused, with the reason and the known sessions on that host. |
| 3 | Not confirmed after 30 seconds. Prints "not sent", or "it may be stored" if the connection died in the commit. Sending again with the printed `--id` never makes a second copy. |

One `agent-wake receive` runs on each host. It hands every waiting message to its session
and marks it delivered once the text is in that session's own conversation. A second one
for the same host waits until the first has ended.

A message can arrive more than once, always with the same id. The receiver hands it over
again when the session was idle for a minute without a trace of it, or when Claude Code was
started again. The client may still hold the first copy: a Codex session that a person
interrupted with Esc does. The text tells the session that a known id is the same message.

When several messages wait for one session, they go in as one text: a line with their number,
then each message with its own id, reply line and done line. Work goes first, then the rest,
oldest first in each group. A text holds at most 50 messages and about 120 kB; the rest go in
the next one. Each message is still marked delivered on its own. If a text of several is
refused, blocked by a prompt hook or lost, its messages are then handed over one by one. Codex
keeps its queue on disk, so there a stored text that did not run is started again as it was.

A message which is refused four times, or which a prompt hook blocks, does not hold up the
others. `agent-wake sent` shows the reason. A session may have 5 texts that it has not shown;
mail that arrives meanwhile collects for the next one. Claude Code silently drops texts that
come too fast, so after a start the receiver gives a session one text every 2.5 seconds, and
up to 25 at once after a quiet minute.

| Command | What it does |
|---|---|
| `agent-wake session up NAME --client CLIENT --pid PID [--session-id ID]` | Written by whatever launches a session. The session counts as running while that process lives. |
| `agent-wake session retire NAME` | Closes a name for new mail. Refuses, with a list, while mail still waits for it. |
| `agent-wake sessions --json` | Lists every host's sessions with their state, start time, and host's last receiver activity. |
| `agent-wake inbox [--all]`, `agent-wake sent` | A session's messages, with their text if `--json` is given. The session's name comes from `AGENT_WAKE_SESSION` or `--name`. |
| `agent-wake send ... --replaces ID` | Closes your older message `ID` to the same session. Repeatable. |
| `agent-wake done ID [--result TEXT]` | The session has handled the message. |
| `agent-wake close ID --reason TEXT` | Finishes a message that cannot be delivered. |
| `agent-wake health` | For each host: whether its receiver is connected, and its oldest waiting and held message. Exits 1 if any host is late. |

Claude Code is reached through the message socket of its session, and needs
`"crossSessionInbound": "accept"` in the user settings if it skips permission prompts. Codex
is reached through `codex queue` and its app server.
A T3 Code thread is reached through `t3 thread send`: register it with `--client t3`,
the T3 server's process id and `--session-id <thread>`.
That command waits for a running turn to end. For a thread that Claude runs, mail that
arrives during a turn goes through the Claude process's own message socket instead, so it is
read between two steps.

agy has no socket or queue, so a line is typed into it by a command that you name under
`[agy]`. The line points at a file with the whole message, and the message counts as
delivered once agy's own conversation log shows the line as typed input. For several messages
the line points at one file that holds them all. Without a command,
mail for agy sessions waits and `agent-wake sent` says why.

To set it up:

1. Create a database named `mail`, and run
   [`schema.sql`](src/agent_wake/mail/schema.sql) in it as a superuser.
   Rerun the same script to upgrade an existing mail database. The receiver records its
   activity when it connects, when it writes, and every five minutes while idle.
2. Add one login per host. The login decides which host a sender is, so it cannot be faked:

   ```sql
   CREATE ROLE mail_host_a LOGIN IN ROLE mail_host;
   ALTER ROLE mail_host_a SET statement_timeout = '10s';
   ALTER ROLE mail_host_a SET idle_in_transaction_session_timeout = '10s';
   INSERT INTO mail.hosts (host, login) VALUES ('host-a', 'mail_host_a');
   ```

   Keep both timeouts. They free a message id that a broken connection still holds.
3. On each host, add the `agent-wake` service to `~/.pg_service.conf`, like
   [this example](examples/pg_service.conf), and run `agent-wake receive`.

`agent-wake/mail.toml` in the user's config folder is optional:

```toml
database = "service=agent-wake"   # any libpq connection string

[codex]
command = ["codex"]
# app_server = "~/.codex/app-server-control/app-server-control.sock"

[claude]
# home = "~/.claude"

[agy]
command = ["my-typist", "--session", "{name}", "--text-file", "{line_file}"]
# typed_codes = [0]     # exit codes after which the line may have been typed
# timeout_s = 90
# home = "~/.gemini/antigravity-cli"
```

### Mail between two groups of hosts

Two groups of hosts, each with its own database and no network path between them, can
exchange mail through a private git repository. One `agent-wake exchange` runs in each group.
A sender does nothing different: the far group's hosts and sessions are rows in its own
database, so `send --to`, `sent` and `health` work as for any host. `send --urgent` asks the
exchanger not to wait for its next sweep.

Each group writes only its own branch, `from/<group>`, and reads only the other one. The
exchanger sweeps every 15 minutes, commits only when there is something to write, and every
5 minutes looks whether the other branch has moved. Urgent pushes are at least 60 seconds
apart. A push that fails leaves the rows waiting.

Only these cross, each with exactly the listed fields:

| Kind | Fields | When |
|---|---|---|
| `message` | `id`, `from`, `to`, `subject`, `body`, `reply_to`, `work`, `created` | When there is one |
| `ack` | `id`, `delivered`, `finished`, `result` | When it changed |
| `sessions` | `host`, `name`, `client`, `state` | When the list changed, at most once an hour |
| `alive` | `time`, `version` | At most once an hour |

The stored message gets its creation time where it arrives, and `--origin` does not cross.
Above 150 of its own commits in 24 hours, an exchanger stops writing `sessions` and `alive`
and says so in its log. It removes its own day folders after 30 days in an ordinary commit;
the history of the repository keeps them.

**The content check.** Before items are written, and before `send` stores a message for a far
host, your `check` command reads a JSON list on standard input, one entry for each item:

```json
[{"kind": "message", "from": "ann@host-a", "to": ["bob@host-c"], "item": {"subject": "..."}}]
```

It prints a list of the same length and exits 0. Each answer is `{"allowed": true}`, or
`{"allowed": false, "reason": "...", "final": true}`. Only `"allowed": true` lets an item go: a
missing, failing, slow or unreadable check, or an empty answer, means nothing is sent.

`send` reports a refusal at once with its reason, and stores nothing. A message refused at the
exchanger with `final` is closed there: `agent-wake sent` shows `closed, not delivered` with
the reason, and it is not tried again. Without `final` the message keeps waiting with the
reason, is judged again at each sweep, and counts as late until the check allows it or
`agent-wake close` ends it on the exchanger's host. A `result` refused with `final` is
replaced by a fixed note, so that the delivery is still reported.

In `agent-wake/mail.toml` every host of a group that sends to the far one has:

```toml
[exchange]
far_group = "beta"                # without it the exchange is off
far_hosts = ["host-c"]
check = ["my-content-check"]
# check_timeout_s = 60
```

The host that runs `agent-wake exchange` also has:

```toml
[exchange]
# ... the keys above; far_hosts may be left out
group = "alpha"
repository = "git@example.com:team/exchange.git"
# sweep_s = 900
# look_s = 300
# urgent_gap_s = 60

[exchange.logins]                 # one database login for each far host
host-c = "service=agent-wake-host-c"
```

Add each far host to `mail.hosts` with a login of its own, used only by the exchanger, and
set `late_after = '45 minutes'`. While the exchanger is connected, the far host counts as
having a receiver. `health` shows it late when the exchanger is not running, or mail for a
running session there has waited longer than that. A far group that has stopped is noticed
only once mail for it waits.

A sign of life counts only when its time is within two hours, so an old one does not make a
stopped group look alive. At most 100 acks that pass go in one commit, and an ack that may
never go is judged once for as long as the exchanger runs.

A second exchanger of a group waits for the first to end. Everything read from the other
branch is treated as untrusted data: a file that is not as described is reported and skipped.
Nothing is checked out, and git runs without a shell and with hooks off.

## The Pi door

`src/agent_wake/clients/pi_door.ts` is a Pi extension that lets a program on the same host hand
an idle Pi session a message, without typing into its terminal. It runs on Linux and macOS.
Set `AGENT_WAKE_SESSION` to the session's launch name (letters, digits, `_` and `-`) and load
the file:

```sh
AGENT_WAKE_SESSION=session-a pi --extension pi_door.ts
```

The session listens on `${XDG_STATE_HOME:-~/.local/state}/agent-wake/pi/session-a.sock`, mode
0600. Without the variable, or in Pi's print and JSON modes, the extension does nothing. If a
running session already uses the name, the new one shows an error and opens its door once the
name is free. A socket path longer than the system allows (107 bytes on Linux, 103 on macOS) is
refused.

Each connection carries one JSON line and gets one back within five seconds, without waiting for
the model:

```sh
$ echo '{"id":"msg-1","text":"The build finished."}' | nc -U .../agent-wake/pi/session-a.sock
{"accepted":true,"reason":"started","session_id":"01a2ab0e-..."}
```

| `accepted` | `reason` | Meaning |
|---|---|---|
| true | `started` | The session was idle and starts a turn with the text |
| true | `queued` | The session is busy. The door holds the text and starts a turn for it later |
| true | `duplicate` | The door holds this id, or this session already has it; nothing was sent |
| false | `full` | Five messages are already waiting. Send it again later |
| false | `invalid-json`, `invalid-id`, `invalid-text`, `too-large`, `timeout`, `pi-error` | Nothing was sent |

The door gives Pi one message at a time, each as its own turn, and only while Pi is idle. A
turn stopped with Escape is followed by the next waiting message. Control characters other
than newline and tab are removed from the text, because the terminal would obey them. The text
is given to the model as a message and never runs as a Pi command.

`session_id` is Pi's id for the session. The message is in that session's transcript as a
`custom_message` entry with `customType` `agent-wake` and the id in `details.id`. That entry is
the proof of delivery. Waiting messages are only in memory, so they are gone after `/new`,
`/reload` or an exit, and the sender sends them again. An id is known per Pi session: after
`/new`, a message already delivered to the old session is delivered to the new one if it is
sent again.

## The intake record contract, `agent-wake/intake/1`

Hooks raise lifecycle events by dropping one small file into an intake directory, which
`agent_wake.sources.watch.IntakeSource` watches. The format is version 1 and stays byte for
byte stable.

A record is one line of at most 512 bytes, ending in a single newline:

```text
1 <kind> <session_id> <slug> <epoch>[ <args>]
```

| Field | Pattern | Meaning |
|---|---|---|
| `1` | literal | The format version. |
| `kind` | `[A-Za-z0-9_-]+` | The event kind, such as `stop`, `user-prompt` or `poke`. |
| `session_id` | `[A-Za-z0-9_-]+` | The client's own session id. |
| `slug` | `[A-Za-z0-9][A-Za-z0-9_-]*` | The session the event is for. |
| `epoch` | `[0-9]+` | Seconds since the epoch when the fact happened. |
| `args` | `[A-Za-z0-9_=,:-]+` | Optional comma-separated metadata: `turn=N`, `seq=N` (up to 18 digits each) and `trigger=auto` or `trigger=manual`. |

The source reads a record into an `Event` with `source` = kind, `revision` = epoch,
`observed_at` = epoch, a session target of slug and session id, `requires_action` true only
for `poke`, `turn_generation` from `turn=`, `lifecycle_sequence` from `seq=` and
`disposition_hint` from `trigger=`. Its key is the digest of the session id, kind, epoch and
args, so a repeated record is the same event.

A producer writes a record in one of two ways: it closes a complete file in the directory,
or it renames a completed staging file into it. Names that start with `.` are ignored. A
file whose name ends in `.poke-batch` instead holds JSON, `{"schema": 1, "rows": [...]}`, of
at most 1 MiB, where every row is a `poke` record line for a different session.

The source claims a record by renaming it to `.claimed-<uuid>.<name>` before reading it, and
deletes it only after the event has been handed off durably. A producer may write a new
record under the same public name at any time. An invalid record moves to `rejected/`, and a
record left incomplete and unchanged for 60 seconds is quarantined there too.

## Python API

| Module | What it holds |
|---|---|
| `agent_wake.events` | `Event`, `write_record`, `digest`, `sync_directory` and the lifecycle kind sets. |
| `agent_wake.targets` | `SessionRef` and the `SessionTarget`, `RoleTarget`, `AssigneeTarget` and `MachineTarget` selectors. |
| `agent_wake.deadlines` | `DeadlineSet` and `PersistentDeadlineSet`, one-shot deadlines armed only by an event. |
| `agent_wake.sources.watch` | `IntakeSource`, `native_watch` and `WatchUnavailable`. |
| `agent_wake.source`, `agent_wake.route` | The `EventSource`, `DoorbellHandler` and `Route` extension contracts. |
| `agent_wake.waiting` | `wait_readable`, `wait_handles`, `ReadableWaiter`, `WakeSignal` and `WatchFd`. |
| `agent_wake.liveness` | `pid_state` and `pid_alive`, which never signal the pid on any OS. |
| `agent_wake.config` | `resolve` and the threshold readers for the layered dispatch config. |
| `agent_wake.restore_pack` | The packed cache of ledger rows a restart reads first. |
| `agent_wake.service` | `ServiceConfig`, `ServiceUnits`, `load_service`, `show`, `ensure` and `main` for the wake service. |
| `agent_wake.items`, `agent_wake.journal` | `Item`, `JournalLine` and `Journal` for pending work and delivery evidence. |
| `agent_wake.clients` | `ClientAdapter`, `ClientInfo`, `Surface`, `Delivery`, `PaneDriver`, `Readiness`, `PaneSurface` and `NoSurfaceAdapter`. |
| `agent_wake.clients.codex` | `CodexAdapter` and `CodexQueueSurface`. |
| `agent_wake.fallback` | `ChannelProvider`, `ChannelRead`, `EventPathReader`, `FileEventPathReader` and `Pause`. |

### Dispatch config

`agent_wake.config.resolve(profile)` reads a tracked TOML profile, then a per-user overlay,
then the file an environment variable names, each layer over the last. The overlay is
`agent-wake/wake-dispatch.toml` under the user config directory (`XDG_CONFIG_HOME`, else
`~/.config`; `%APPDATA%` on Windows), and the variable is `AGENT_WAKE_DISPATCH_CONFIG`. A host
that embeds agent-wake passes its own with `overlay_name=` and `environment_variable=`. The
overlay may set only `[dispatch]`, `[producers]`, `[cutover]` and `[event_wake]` keys from a
fixed list, and a bad overlay raises `ValueError("invalid-wake-overlay")` without echoing its
contents. [`examples/agent-wake.toml`](examples/agent-wake.toml) is a template profile holding
every default.

## Releasing

Bump `version` in `pyproject.toml`, merge it, then push a tag `v` plus that version. The
release workflow checks that the tag matches the version, runs the whole ci workflow on the
tagged commit, builds the wheel and sdist with `uv build`, checks their names, and attaches
both to a GitHub Release. Nothing signs the tag or the release.

The same workflow publishes those files to PyPI through trusted publishing once the
repository variable `PYPI_PUBLISH` is `true`. Until the `agent-wake` project and its trusted
publisher are registered on PyPI, leave the variable unset and that job is skipped.

## Licence

Apache-2.0. See [LICENSE](LICENSE).


## Idle-agent backlog pickup

Register the built-in `pickup` channel provider to prompt idle sessions when ready work is
available, with exponential backoff (`first_after_seconds`, then `repeat_minutes` doubling up
to `backoff_cap_minutes`):

```toml
[fallback]
providers = ["pickup"]

[fallback.channel_providers.pickup]
state_command = ["my-backlog-cli", "state"]
first_after_seconds = 120
repeat_minutes = 15
backoff_cap_minutes = 60
```

`state_command` is invoked with `--session <slug>@<host> --snapshot fallback --json` and
returns JSON with `admitted` (boolean) and `workable.count` (integer). When no work is
admitted, the backoff counter resets automatically.
