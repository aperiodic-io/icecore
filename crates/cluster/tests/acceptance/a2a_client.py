"""A caller of an agent, as the A2A Python SDK's client runs it, against the service's
gateway's `/a2a/<agent>` (features/a2a.feature).

Arguments: the agent's URL, the tenant's token, then what to do:
- `stream <message id>`: sends the message streaming and prints `event <json>` for each event.
  When the stream breaks it prints `broken`, resubscribes to the task until it can, prints
  `resubscribed` once it is back, and prints the rest of the events. Then it prints
  `task <json>`, the task as `GetTask` reads it.
- `send <message id>`: sends the message without waiting for its task, again and again until
  it is answered. Prints `tries <n>`, then `task <json>`.
- `cancel <task id>` and `get <task id>`: print `task <json>`.
"""
import asyncio
import json
import sys

import httpx
from a2a.client import ClientConfig, ClientFactory
from a2a.types.a2a_pb2 import (
    CancelTaskRequest,
    GetTaskRequest,
    Message,
    Part,
    Role,
    SendMessageRequest,
    SubscribeToTaskRequest,
)
from google.protobuf.json_format import MessageToDict


def say(word, value=None):
    line = word if value is None else f"{word} {json.dumps(MessageToDict(value))}"
    print(line, flush=True)


async def connect(url, token, streaming):
    http = httpx.AsyncClient(
        headers={"Authorization": f"Bearer {token}"},
        timeout=httpx.Timeout(10, read=60),
    )
    config = ClientConfig(httpx_client=http, streaming=streaming, polling=not streaming)
    # (the card's answer may be lost too: asked for until it comes)
    for _ in range(100):
        try:
            return await ClientFactory(config).create_from_url(url)
        except Exception:
            await asyncio.sleep(0.1)
    raise SystemExit("no card")


async def main(url, token, what, arg):
    client = await connect(url, token, streaming=what == "stream")
    message = Message(message_id=arg, role=Role.ROLE_USER, parts=[Part(text="hello")])
    if what == "stream":
        task = None
        try:
            async for event in client.send_message(SendMessageRequest(message=message)):
                task = task or event.task.id
                say("event", event)
        except Exception:
            say("broken")
            for _ in range(600):
                try:
                    back = False
                    async for event in client.subscribe(SubscribeToTaskRequest(id=task)):
                        say("event", event)
                        if not back:
                            back = True
                            say("resubscribed")
                    break
                except Exception:
                    if back:
                        raise
                    await asyncio.sleep(0.1)
        say("task", await client.get_task(GetTaskRequest(id=task)))
    elif what == "send":
        for tries in range(1, 20):
            try:
                async for event in client.send_message(SendMessageRequest(message=message)):
                    say(f"tries {tries}")
                    say("task", event.task)
                return
            except Exception:
                await asyncio.sleep(0.1)
        raise SystemExit("never answered")
    elif what == "cancel":
        say("task", await client.cancel_task(CancelTaskRequest(id=arg)))
    elif what == "get":
        say("task", await client.get_task(GetTaskRequest(id=arg)))
    await client.close()


asyncio.run(main(*sys.argv[1:5]))
