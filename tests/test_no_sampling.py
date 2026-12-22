"""No module in the package waits by sampling: every wait is a native readiness wait.

``forbidden_nodes`` rejects renamed sampling waits (sleep, poll, timed waits and joins,
timed queue reads) and interval or timer configuration. The only waits allowed are the
kernel waits inside ``wait_readable`` and ``wait_handles``.
"""

import ast
from pathlib import Path

import pytest

import agent_wake

PACKAGE = Path(agent_wake.__file__).resolve().parent
DEADLINE_WAIT_ARGS = 2
NATIVE_WAITS = {
    "wait_readable": {
        "selector.select(0 if always else timeout)",
        "threading.Event().wait(timeout)",
    },
    "wait_handles": {"connection.wait(unique, timeout)"},
}


def _callee(node, aliases):
    if isinstance(node, (ast.Name, ast.Attribute)) and ast.unparse(node) in aliases:
        return aliases[ast.unparse(node)]
    if isinstance(node, ast.Call):
        return _callee(node.func, aliases) + "()"
    if isinstance(node, ast.Attribute):
        return _callee(node.value, aliases) + "." + node.attr
    name = node.id if isinstance(node, ast.Name) else ast.unparse(node)
    return aliases.get(name, name)


def _aliases(tree, module_aliases=None):
    aliases = dict(module_aliases or {})
    for node in ast.walk(tree):
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            for alias in node.names:
                prefix = (
                    node.module + "."
                    if isinstance(node, ast.ImportFrom) and node.module
                    else ""
                )
                aliases[alias.asname or alias.name] = prefix + alias.name
    bindings = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign):
            bindings.extend((target, node.value) for target in node.targets)
        elif isinstance(node, ast.AnnAssign) and node.value is not None:
            bindings.append((node.target, node.value))
    # Resolve chains independently of AST traversal order. Keep the analysis
    # conservative when a name has several possible runtime bindings.
    for _ in range(len(bindings) + 1):
        for target, value in bindings:
            if isinstance(target, (ast.Name, ast.Attribute)) and isinstance(
                value, (ast.Name, ast.Attribute)
            ):
                aliases[ast.unparse(target)] = _callee(value, aliases)
    return aliases


def _child_completion(node, aliases, function):
    """Recognize completion bounds on one locally spawned child, never retries."""
    if (
        function is None
        or not isinstance(node.func, ast.Attribute)
        or node.func.attr not in {"communicate", "wait"}
        or not isinstance(node.func.value, ast.Name)
    ):
        return False
    nodes = list(ast.walk(function))
    if any(
        isinstance(item, (ast.For, ast.AsyncFor, ast.While, ast.comprehension))
        for item in nodes
    ):
        return False
    name = node.func.value.id
    stores = [
        item
        for item in nodes
        if isinstance(item, ast.Name)
        and isinstance(item.ctx, ast.Store)
        and item.id == name
    ]
    if not stores and isinstance(function, (ast.FunctionDef, ast.AsyncFunctionDef)):
        return any(
            arg.arg == name
            and arg.annotation is not None
            and _callee(arg.annotation, aliases) == "subprocess.Popen"
            for arg in function.args.args + function.args.kwonlyargs
        )
    return len(stores) == 1 and any(
        isinstance(item, ast.Assign)
        and item.targets == stores
        and isinstance(item.value, ast.Call)
        and _callee(item.value.func, aliases) == "subprocess.Popen"
        for item in nodes
    )


def _unix_socket_bound(node, aliases, function, parents):
    """Recognize a one-shot timeout on one local AF_UNIX socket, never retries."""
    if (
        function is None
        or not isinstance(node.func, ast.Attribute)
        or node.func.attr != "settimeout"
        or not isinstance(node.func.value, ast.Name)
    ):
        return False
    nodes = list(ast.walk(function))
    if any(isinstance(item, (ast.For, ast.AsyncFor, ast.While)) for item in nodes):
        return False
    cursor = node
    while cursor in parents:
        cursor = parents[cursor]
        if isinstance(
            cursor,
            (
                ast.For,
                ast.AsyncFor,
                ast.While,
                ast.comprehension,
                ast.GeneratorExp,
                ast.ListComp,
                ast.SetComp,
                ast.DictComp,
            ),
        ):
            return False
    name = node.func.value.id
    bindings = [
        item.context_expr
        for with_node in nodes
        if isinstance(with_node, ast.With)
        for item in with_node.items
        if isinstance(item.optional_vars, ast.Name) and item.optional_vars.id == name
    ] + [
        item.value
        for item in nodes
        if isinstance(item, ast.Assign)
        and any(
            isinstance(target, ast.Name) and target.id == name
            for target in item.targets
        )
    ]
    return (
        len(bindings) == 1
        and isinstance(bindings[0], ast.Call)
        and _callee(bindings[0].func, aliases) == "socket.socket"
        and bool(bindings[0].args)
        and _callee(bindings[0].args[0], aliases) == "socket.AF_UNIX"
    )


def _enclosing_function(node, parents):
    parent = parents.get(node)
    while parent is not None and not isinstance(
        parent, (ast.FunctionDef, ast.AsyncFunctionDef)
    ):
        parent = parents.get(parent)
    return parent


def _native_wait(node, parents):
    parent = _enclosing_function(node, parents)
    return (
        parent is not None
        and parent.name in NATIVE_WAITS
        and ast.unparse(node) in NATIVE_WAITS[parent.name]
        and not _repeated_reference(node, parents)
    )


def _sampling_call(node, aliases, parents, *, repeated=False):
    name = _callee(node.func, aliases)
    leaf = name.rsplit(".", 1)[-1]
    parent = _enclosing_function(node, parents)
    if _native_wait(node, parents):
        return False
    # A one-shot child execution bound is not a readiness retry. Its caller
    # still participates in this graph, including any actual sleep/wait helper.
    if not repeated and (
        name == "subprocess.run"
        or _child_completion(node, aliases, parent)
        or _unix_socket_bound(node, aliases, parent, parents)
    ):
        return False
    if (
        leaf == "join"
        and isinstance(node.func, ast.Attribute)
        and isinstance(node.func.value, ast.Constant)
        # A str or bytes literal's join concatenates; it never waits on a thread.
        and isinstance(node.func.value.value, (str, bytes))
    ):
        return False
    if leaf in {"sleep", "poll", "wait_for", "settimeout", "select"} or (
        repeated and name == "subprocess.run"
    ):
        return True
    if leaf == "wait":
        deadline_wait = (
            name == "self.wait"
            and parent is not None
            and parent.name == "step"
            and len(node.args) == DEADLINE_WAIT_ARGS
            and ast.unparse(node.args[1]) == "timeout"
            and not node.keywords
        )
        return bool(node.args or node.keywords) and not deadline_wait
    return (
        any(keyword.arg == "timeout" for keyword in node.keywords)
        or (leaf in {"join", "result", "communicate"} and bool(node.args))
        or (leaf in {"get", "put"} and "queue" in name.lower() and len(node.args) > 1)
    )


def _repeated_reference(node, parents):
    while node in parents:
        node = parents[node]
        if isinstance(node, ast.While) or (
            isinstance(node, (ast.For, ast.AsyncFor, ast.comprehension))
            and isinstance(node.iter, ast.Call)
            and ast.unparse(node.iter.func) == "range"
        ):
            return True
    return False


def _event_boundary(tree):
    # The dispatcher blocks on OS readiness or an armed deadline before servicing
    # another batch. Repetition of that event pump is not repetition of a probe.
    return any(
        isinstance(node, ast.Call)
        and ast.unparse(node.func) == "self.wait"
        and len(node.args) == DEADLINE_WAIT_ARGS
        and ast.unparse(node.args[1]) == "timeout"
        and not node.keywords
        and any(
            isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef))
            and item.name == "step"
            for item in ast.walk(tree)
        )
        for node in ast.walk(tree)
    )


def _repeated_functions(tree, aliases, parents):
    functions = {
        node.name: node
        for node in ast.walk(tree)
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
    }
    repeated_functions = set()
    for _ in range(len(functions) + 1):
        for name, function in functions.items():
            if _event_boundary(function):
                continue
            for call in (
                node for node in ast.walk(function) if isinstance(node, ast.Call)
            ):
                callee = _callee(call.func, aliases).rsplit(".", 1)[-1]
                if callee in functions and (
                    name in repeated_functions or _repeated_reference(call, parents)
                ):
                    repeated_functions.add(callee)
    return repeated_functions


def forbidden_nodes(code, module_aliases=None, *, configuration=True, repeated=False):
    """Reject renamed sampling waits and interval/timer configuration artifacts."""
    tree = ast.parse(code)
    parents = {
        child: parent
        for parent in ast.walk(tree)
        for child in ast.iter_child_nodes(parent)
    }
    aliases = _aliases(tree, module_aliases)
    repeated_functions = _repeated_functions(tree, aliases, parents)
    bad = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            parent = _enclosing_function(node, parents)
            in_repetition = (
                repeated
                or _repeated_reference(node, parents)
                or (parent is not None and parent.name in repeated_functions)
            )
            if _sampling_call(node, aliases, parents, repeated=in_repetition):
                bad.append(node.lineno)
        identifier = (
            node.id
            if isinstance(node, ast.Name)
            else node.attr
            if isinstance(node, ast.Attribute)
            else node.arg
            if isinstance(node, (ast.arg, ast.keyword))
            else None
        )
        if configuration and identifier and "interval" in identifier.lower():
            bad.append(node.lineno)
        if isinstance(node, (ast.Name, ast.Attribute)) and _callee(
            node, aliases
        ).rsplit(".", 1)[-1] in {"sleep", "poll", "wait_for"}:
            call = parents.get(node)
            if not (
                isinstance(call, ast.Call)
                and call.func is node
                and _native_wait(call, parents)
            ):
                bad.append(node.lineno)
        if (
            configuration
            and isinstance(node, ast.Constant)
            and isinstance(node.value, str)
        ):
            if any(
                word in node.value
                for word in ("interval", "OnCalendar", "StartInterval", ".timer")
            ):
                bad.append(node.lineno)
    return bad


@pytest.mark.parametrize(
    "code",
    [
        "import time as renamed; renamed.sleep(1)",
        "from time import sleep as pause; pause(1)",
        "x = 'poll_interval_s'",
        "unit = 'wake.timer'",
        "renamed_event.wait(timeout=0.2)",
        "import time; pause = time.sleep; pause(1)",
        "import time; pause = time.sleep; again = pause; again(1)",
        "poll_interval_s = 1",
        "import select; sample = select.select; sample([], [], [], 0.2)",
        "def wait_readable():\n while True: selector.select(timeout)",
        "def _poll_readable():\n for _ in range(2): select.poll()",
        "import threading; sample = threading.Event().wait; sample(0.2)",
        "import threading; threading.Event().wait(timeout=0.2)",
        "import queue; queue.Queue().get(timeout=0.2)",
        "import time; pause, = (time.sleep,); pause(1)",
        "import time; pause = time.sleep; pause = print; pause(1)",
        "import threading; sample = threading.Event().wait; again = sample; again(0.2)",
        "import time; holder.pause = time.sleep; holder.pause(1)",
        "def read(poll_interval_s=1): pass",
        "self.poll_interval_s = 1",
        "def retry():\n proc = subprocess.Popen(['git'])\n while True: proc.communicate(timeout=0.2)",
        "def retry():\n proc = subprocess.Popen(['git'])\n for _ in range(2): proc.wait(timeout=0.2)",
        "def sample():\n proc = subprocess.Popen(['git'])\n proc.poll()",
        "def sample():\n proc = subprocess.Popen(['git'])\n proc = event\n proc.wait(timeout=0.2)",
        "def sample(proc):\n proc.wait(timeout=0.2)",
        "def sample():\n proc = subprocess.Popen(['git', 'ls-remote'])\n proc.communicate(timeout=1)\ndef caller():\n while True: sample()",
        "def sample():\n subprocess.run(['git', 'ls-remote'])\ndef bridge():\n sample()\ndef caller():\n while True: bridge()",
    ],
)
def test_no_loop_guard_can_fail(code):
    assert forbidden_nodes(code)


@pytest.mark.parametrize("loop", ["while True", "for _ in range(2)"])
def test_no_loop_guard_rejects_direct_repeated_subprocess_probe(loop):
    assert forbidden_nodes(
        f"def caller():\n {loop}:\n  subprocess.run(['git', 'ls-remote'])"
    )


@pytest.mark.parametrize("method", ["communicate", "wait"])
def test_no_loop_guard_allows_one_shot_child_completion(method):
    code = f"def run():\n proc = subprocess.Popen(['git'])\n proc.{method}(timeout=1)"
    assert not forbidden_nodes(code)


def test_no_loop_guard_allows_completing_a_child_passed_in_as_a_popen():
    stop = "def stop(proc: subprocess.Popen):\n proc.communicate(timeout=1)"
    assert not forbidden_nodes(stop)
    assert forbidden_nodes("def stop(proc):\n proc.communicate(timeout=1)")
    assert forbidden_nodes(
        "def stop(proc: subprocess.Popen):\n while True:\n  proc.wait(timeout=1)"
    )


def test_no_loop_guard_allows_one_shot_unix_socket_bound():
    one_shot = (
        "import socket\n"
        "def probe(path):\n"
        " with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as conn:\n"
        "  conn.settimeout(1)\n"
        "  conn.connect(path)\n"
    )
    assert not forbidden_nodes(one_shot)
    assert forbidden_nodes(
        "import socket\n"
        "def probe(host):\n"
        " with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as conn:\n"
        "  conn.settimeout(1)\n"
        "  conn.connect(host)\n"
    )
    assert forbidden_nodes("def probe(conn):\n conn.settimeout(1)")
    assert forbidden_nodes(
        "import socket\n"
        "def probe(path):\n"
        " while True:\n"
        "  with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as conn:\n"
        "   conn.settimeout(1)\n"
    )
    assert forbidden_nodes(
        "import socket\n"
        "def probe(path):\n"
        " for _ in range(3):\n"
        "  with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as conn:\n"
        "   conn.settimeout(1)\n"
    )


@pytest.mark.parametrize("literal", ['""', "b''"])
def test_no_loop_guard_allows_a_literal_join_but_not_a_thread_join(literal):
    assert not forbidden_nodes(f"payload = {literal}.join(parts)")
    assert forbidden_nodes("worker.join(1)")


def test_package_has_no_sampling_waits():
    paths = sorted(PACKAGE.rglob("*.py"))
    assert paths
    for path in paths:
        assert not forbidden_nodes(path.read_text(encoding="utf-8")), path
