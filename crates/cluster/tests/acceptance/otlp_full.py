"""All of a GenAI call, as the OpenTelemetry Python SDK exports it over OTLP/HTTP (protobuf,
gzip): a span with attributes beyond the GenAI ones, an event and a link, and a log record of
the call's reply written in the span (`gen_ai.choice`, its content in the body; no conversation
of its own: that is the span's, as the SDKs write it), to
`<endpoint>/v1/traces` and `<endpoint>/v1/logs` (features/otlp.feature,
features/export-cluster.feature).

Arguments: the endpoint, the tenant's token, the conversation, and optionally the service (its
resource's `service.name`). Prints `span <id>`, `trace <id>` and `link <trace id>`; exits 1 if
an export failed (the exporters retry 429, 503 and a lost answer themselves, within their
timeout).
"""
import json
import sys

from opentelemetry import trace
from opentelemetry._logs import LogRecord
from opentelemetry.exporter.otlp.proto.http import Compression
from opentelemetry.exporter.otlp.proto.http._log_exporter import OTLPLogExporter
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk._logs import LoggerProvider
from opentelemetry.sdk._logs.export import BatchLogRecordProcessor, LogRecordExportResult
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor, SpanExportResult

endpoint, token, conversation = sys.argv[1], sys.argv[2], sys.argv[3]
service = sys.argv[4] if len(sys.argv) > 4 else None
failed = []
headers = {"authorization": f"Bearer {token}"}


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


resource = Resource.create({"service.name": service}) if service else Resource.create()
tracer_provider = TracerProvider(resource=resource)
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

with tracer.start_as_current_span("retrieve") as earlier:
    link = earlier.get_span_context()
with tracer.start_as_current_span(
    "chat gpt-5", links=[trace.Link(link, {"why": "context"})]
) as s:
    s.set_attributes(
        {
            "gen_ai.conversation.id": conversation,
            "gen_ai.operation.name": "chat",
            "gen_ai.provider.name": "openai",
            "gen_ai.request.model": "gpt-5",
            "gen_ai.usage.input_tokens": 3,
            "gen_ai.usage.output_tokens": 5,
            "gen_ai.input.messages": json.dumps(
                [{"role": "user", "parts": [{"type": "text", "content": "hello"}]}]
            ),
            "server.address": "api.openai.com",
            "app.user.tier": "gold",
            "app.retries": 2,
        }
    )
    s.add_event("app.cache.miss", {"key": "k-1"})
    logger.emit(
        LogRecord(
            event_name="gen_ai.choice",
            body={"index": 0, "finish_reason": "stop", "message": {"role": "assistant", "content": "reply"}},
        )
    )
    ctx = s.get_span_context()
    print("span", format(ctx.span_id, "016x"), flush=True)
    print("trace", format(ctx.trace_id, "032x"), flush=True)
    print("link", format(link.trace_id, "032x"), flush=True)
tracer_provider.shutdown()
logger_provider.shutdown()
sys.exit(1 if failed else 0)
