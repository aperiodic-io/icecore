// An agent's MCP client with the Tasks extension: the official SDK (`@modelcontextprotocol/client`)
// and its Tasks package (`@modelcontextprotocol/ext-tasks`), as features/mcp.feature drives them.
//
//   node tasks.mjs start <url> <token> <stream> <timeout_ms>
//     calls `wait` on <stream>, which the gateway runs as a task, hands the task off (prints its
//     reference, as an agent stores it durably) and goes: its connection drops.
//   node tasks.mjs resume <url> <token> <reference>
//     a new client, from the reference: the task's outcome, printed as JSON.
import { Client, StreamableHTTPClientTransport } from "@modelcontextprotocol/client";
import { createTaskSessionFromClient } from "@modelcontextprotocol/ext-tasks/client";

const [mode, url, token, ...rest] = process.argv.slice(2);
const auth = { Authorization: `Bearer ${token}` };
const framing = {
  protocolVersion: "2026-07-28",
  clientInfo: { name: "icecore-acceptance", version: "1" },
  clientCapabilities: { extensions: { "io.modelcontextprotocol/tasks": {} } },
};

// The 2026-07-28 requests, as the Tasks package frames them: one POST each, with the headers the
// revision asks for.
let sent = 0;
async function rawDispatch(request) {
  const name = request.params?.name ?? request.params?.taskId ?? request.params?.uri;
  const headers = {
    ...auth,
    "Content-Type": "application/json",
    Accept: "application/json, text/event-stream",
    "MCP-Protocol-Version": framing.protocolVersion,
    "Mcp-Method": request.method,
    ...(name === undefined ? {} : { "Mcp-Name": String(name) }),
  };
  // (the package hands over the method and its params; the envelope is the transport's)
  const body = JSON.stringify({ jsonrpc: "2.0", id: ++sent, ...request });
  const r = await fetch(url, { method: "POST", headers, body });
  return await r.json();
}

async function session() {
  // the 2026-07-28 revision, pinned: the client connects by `server/discover`, and fails if the
  // gateway does not speak it
  const client = new Client(
    { name: "icecore-acceptance", version: "1" },
    { versionNegotiation: { mode: { pin: framing.protocolVersion } }, capabilities: framing.clientCapabilities },
  );

  await client.connect(
    new StreamableHTTPClientTransport(new URL(url), { requestInit: { headers: auth } }),
  );
  return createTaskSessionFromClient(client, {
    endpointId: "icecore-acceptance",
    rawDispatch,
    v2RequestFraming: framing,
  });
}

const s = await session();
if (mode === "start") {
  const [stream, timeout] = rest;
  const execution = await s.callTool("wait", { stream, timeout_ms: Number(timeout) });
  let reference;
  await execution.handoff((r) => {
    reference = r;
  });
  console.log(JSON.stringify(reference));
} else {
  const execution = await s.resumeTask(JSON.parse(rest[0]));
  const outcome = await execution.result();
  console.log(JSON.stringify(outcome));
}
await s.close();
process.exit(0);
