"""A conversation's model calls, exported by the OpenTelemetry Python SDK's OTLP/HTTP exporter
(protobuf, gzip) as an agent would (features/export-cluster.feature): each call's span sends
the conversation so far as its input messages (a system prompt, then each user turn and reply)
and its reply as its output, as GenAI instrumentations do.

Arguments: the endpoint, the tenant's token, the conversation, how many calls, the service.
Prints each call's span id, in order; exits 1 if an export failed.
"""
import json
import sys
import time

from opentelemetry.exporter.otlp.proto.http import Compression
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor, SpanExportResult

endpoint, token, conversation, n, service = sys.argv[1:6]
failed = []


class Exporter(OTLPSpanExporter):
    def export(self, spans):
        r = super().export(spans)
        if r != SpanExportResult.SUCCESS:
            failed.append(len(spans))
        return r


def text(role, content):
    return {"role": role, "parts": [{"type": "text", "content": content}]}


exporter = Exporter(
    endpoint=endpoint,
    headers={"authorization": f"Bearer {token}"},
    timeout=60,
    compression=Compression.Gzip,
)
provider = TracerProvider(resource=Resource.create({"service.name": service}))
provider.add_span_processor(
    BatchSpanProcessor(exporter, max_export_batch_size=8, schedule_delay_millis=20)
)
tracer = provider.get_tracer("agent")
history = [text("system", "You are a careful coding agent. " * 20)]
for i in range(int(n)):
    history.append(text("user", f"step {i}: run the tests and fix what fails"))
    reply = text("assistant", f"step {i}: the tests ran; {i} failures fixed")
    with tracer.start_as_current_span("chat gpt-5") as s:
        s.set_attributes(
            {
                "gen_ai.conversation.id": conversation,
                "gen_ai.operation.name": "chat",
                "gen_ai.request.model": "gpt-5",
                "gen_ai.input.messages": json.dumps(history),
                "gen_ai.output.messages": json.dumps([reply]),
            }
        )
        print(format(s.get_span_context().span_id, "016x"), flush=True)
    history.append(reply)
    time.sleep(0.01)
provider.shutdown()
sys.exit(1 if failed else 0)
