"""A short conversation with the Codex app server, over its Unix socket."""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path

#: The whole conversation, connecting included.
PATIENCE_S = 5


def ask(path: Path, conversation):
    """Return ``await conversation(call)``, where ``call(method, params)`` is one request."""
    from websockets.asyncio.client import unix_connect

    async def run():
        async with (
            asyncio.timeout(PATIENCE_S),
            unix_connect(
                os.path.realpath(
                    path
                ),  # The path is a link; its target is short enough.
                uri="ws://localhost/",
                max_size=None,
                close_timeout=0.1,
            ) as server,
        ):
            count = 0

            async def call(method, params):
                nonlocal count
                count += 1
                request = {"id": count, "method": method, "params": params}
                await server.send(json.dumps(request))
                async for raw in server:
                    answer = json.loads(raw)
                    if answer.get("id") == count and "method" not in answer:
                        if "error" in answer:
                            raise RuntimeError(answer["error"].get("message"))
                        return answer["result"]
                raise ConnectionError("the app server closed the connection")

            client = {"name": "agent-wake", "version": "1"}
            await call("initialize", {"clientInfo": client})
            await server.send('{"method":"initialized"}')
            return await conversation(call)

    return asyncio.run(run())
