"""Two users' agent runs, exported by the OpenTelemetry Python SDK over OTLP/HTTP (protobuf,
gzip) to `<endpoint>/v1/traces` and `/v1/logs`: what the design notes's examples are run
against (features/export-cluster.feature, query_docs.py). Its ids, users, models, tokens and
durations are the page's, so the page's queries run as printed.

- Conversation `support-42` of user `user-7`, trace 4bf92f3577b34da6a3ce929d0e0e4736: an
  `invoke_agent` span (with its calls' usage, summed), a chat call, a tool call (`run_tests`), a chat call sending the
  conversation so far, and a log record of that call's reply (`gen_ai.choice`).
- Conversation `support-43` of user `user-9`: a chat call that fails (429), its retry, a tool
  call (`read_file`).

Arguments: the endpoint, the tenant's token. Exits 1 if an export failed.
"""
import json
import sys
import time

from opentelemetry._logs import LogRecord
from opentelemetry.exporter.otlp.proto.http import Compression
from opentelemetry.exporter.otlp.proto.http._log_exporter import OTLPLogExporter
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk._logs import LoggerProvider
from opentelemetry.sdk._logs.export import BatchLogRecordProcessor, LogRecordExportResult
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor, SpanExportResult
from opentelemetry.sdk.trace.id_generator import RandomIdGenerator
from opentelemetry.trace import Status, StatusCode, set_span_in_context

endpoint, token = sys.argv[1:3]
failed = []
headers = {"authorization": f"Bearer {token}"}
TRACE = 0x4BF92F3577B34DA6A3CE929D0E0E4736


class Spans(OTLPSpanExporter):
    def export(self, spans):
        r = super().export(spans)
        if r != SpanExportResult.SUCCESS:
            failed.append("spans")
        return r


class Logs(OTLPLogExporter):
    def export(self, batch):
        r = super().export(batch)
        if r != LogRecordExportResult.SUCCESS:
            failed.append("logs")
        return r


class Ids(RandomIdGenerator):
    """The first trace is the page's; the others random."""

    first = True

    def generate_trace_id(self):
        if Ids.first:
            Ids.first = False
            return TRACE
        return super().generate_trace_id()


resource = Resource.create({"service.name": "support-agent"})
tracer_provider = TracerProvider(resource=resource, id_generator=Ids())
tracer_provider.add_span_processor(
    BatchSpanProcessor(
        Spans(endpoint=f"{endpoint}/v1/traces", headers=headers, timeout=60, compression=Compression.Gzip)
    )
)
logger_provider = LoggerProvider(resource=resource)
logger_provider.add_log_record_processor(
    BatchLogRecordProcessor(
        Logs(endpoint=f"{endpoint}/v1/logs", headers=headers, timeout=60, compression=Compression.Gzip)
    )
)
tracer = tracer_provider.get_tracer("agent")
logger = logger_provider.get_logger("agent")
MS = 1_000_000
t0 = time.time_ns() - 60_000 * MS  # (a minute ago: every span ends before it is sent)


def text(role, content):
    return {"role": role, "parts": [{"type": "text", "content": content}]}


def span(name, parent, start_ms, ms, attrs, error=None):
    """A span of `ms` milliseconds from `start_ms` after t0; ended with `error` if one."""
    ctx = set_span_in_context(parent) if parent else None
    s = tracer.start_span(name, context=ctx, start_time=t0 + start_ms * MS, attributes=attrs)
    if error:
        s.set_status(Status(StatusCode.ERROR, error))
    return s, t0 + (start_ms + ms) * MS


def chat(parent, conv, user, start_ms, ms, model, tokens, inp, out, error=None):
    attrs = {
        "gen_ai.conversation.id": conv,
        "gen_ai.operation.name": "chat",
        "gen_ai.provider.name": "openai" if model.startswith("gpt") else "anthropic",
        "gen_ai.request.model": model,
        "gen_ai.input.messages": json.dumps(inp),
        "user.id": user,
    }
    if tokens:
        attrs["gen_ai.usage.input_tokens"], attrs["gen_ai.usage.output_tokens"] = tokens
    if out:
        attrs["gen_ai.output.messages"] = json.dumps(out)
    if error:
        attrs["error.type"] = "rate_limited"
    return span(f"chat {model}", parent, start_ms, ms, attrs, error)


def tool(parent, conv, user, start_ms, ms, name):
    attrs = {
        "gen_ai.conversation.id": conv,
        "gen_ai.operation.name": "execute_tool",
        "gen_ai.tool.name": name,
        "user.id": user,
    }
    return span(f"execute_tool {name}", parent, start_ms, ms, attrs)


def end(pair):
    s, at = pair
    s.end(end_time=at)


# support-42, user-7: the page's trace
system = text("system", "You are a support agent for the checkout service.")
ask = text("user", "The checkout test is failing on main. Can you fix it?")
plan = text("assistant", "I will run the tests first.")
ran = text("tool", "1 failed: test_checkout_total (expected 42.00, got 41.99)")
fix = text("assistant", "Fixed the rounding in checkout_total; the tests pass.")
c = "support-42"
root, root_end = span(
    "invoke_agent support-agent", None, 0, 9000,
    # (an agent's span may carry its calls' usage, summed: no total counts it twice)
    {
        "gen_ai.conversation.id": c, "gen_ai.operation.name": "invoke_agent", "user.id": "user-7",
        "gen_ai.usage.input_tokens": 2600, "gen_ai.usage.output_tokens": 200,
    },
)
end(chat(root, c, "user-7", 100, 1200, "gpt-5", (1200, 80), [system, ask], [plan]))
end(tool(root, c, "user-7", 1400, 3000, "run_tests"))
last, last_end = chat(root, c, "user-7", 4500, 2400, "gpt-5", (1400, 120), [system, ask, plan, ran], [fix])
logger.emit(
    LogRecord(
        timestamp=t0 + 6900 * MS,
        context=set_span_in_context(last),
        event_name="gen_ai.choice",
        body={"index": 0, "finish_reason": "stop", "message": {"role": "assistant", "content": "Fixed the rounding in checkout_total; the tests pass."}},
    )
)
last.end(end_time=last_end)
root.end(end_time=root_end)

# support-43, user-9: a call that fails, its retry and a tool call
c = "support-43"
system = text("system", "You are a support agent for the billing service.")
ask = text("user", "Why was I charged twice?")
read = text("assistant", "Let me read the invoice log.")
root, root_end = span(
    "invoke_agent support-agent", None, 20000, 6000,
    {
        "gen_ai.conversation.id": c, "gen_ai.operation.name": "invoke_agent", "user.id": "user-9",
        "gen_ai.usage.input_tokens": 900, "gen_ai.usage.output_tokens": 60,
    },
)
end(chat(root, c, "user-9", 20100, 300, "claude-sonnet-4-5", None, [system, ask], None, "429 Too Many Requests"))
end(chat(root, c, "user-9", 21000, 1600, "claude-sonnet-4-5", (900, 60), [system, ask], [read]))
end(tool(root, c, "user-9", 22700, 200, "read_file"))
root.end(end_time=root_end)

tracer_provider.shutdown()
logger_provider.shutdown()
sys.exit(1 if failed else 0)
