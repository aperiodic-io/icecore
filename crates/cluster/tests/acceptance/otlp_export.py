"""An agent's GenAI spans, exported by the OpenTelemetry Python SDK's OTLP/HTTP exporter
(protobuf, gzip) as it would to any collector (features/otlp.feature).

Arguments: the endpoint, the tenant's token, the conversation, how many spans, and optionally
the service (its resource's `service.name`). Prints each
span's id as it ends, then `trace <id>` of one span of no conversation; exits 1 if an export
failed (the exporter retries 429 and 503 itself, within its timeout).
"""
import json
import sys
import time

from opentelemetry.exporter.otlp.proto.http import Compression
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor, SpanExportResult

endpoint, token, conversation, n = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4])
# (and, optionally, the service: its resource's `service.name`)
service = sys.argv[5] if len(sys.argv) > 5 else None
failed = []


class Exporter(OTLPSpanExporter):
    def export(self, spans):
        r = super().export(spans)
        if r != SpanExportResult.SUCCESS:
            failed.append(len(spans))
        return r


exporter = Exporter(
    endpoint=endpoint,
    headers={"authorization": f"Bearer {token}"},
    timeout=60,
    compression=Compression.Gzip,
)
resource = Resource.create({"service.name": service}) if service else Resource.create()
provider = TracerProvider(resource=resource)
provider.add_span_processor(
    BatchSpanProcessor(exporter, max_export_batch_size=8, schedule_delay_millis=20)
)
tracer = provider.get_tracer("agent")
for i in range(n):
    with tracer.start_as_current_span("chat gpt-5") as s:
        s.set_attributes(
            {
                "gen_ai.conversation.id": conversation,
                "gen_ai.operation.name": "chat",
                "gen_ai.provider.name": "openai",
                "gen_ai.request.model": "gpt-5",
                "gen_ai.usage.input_tokens": i,
                "gen_ai.usage.output_tokens": 2 * i,
                "gen_ai.input.messages": json.dumps(
                    [{"role": "user", "parts": [{"type": "text", "content": f"turn {i}"}]}]
                ),
                "gen_ai.output.messages": json.dumps(
                    [{"role": "assistant", "parts": [{"type": "text", "content": f"reply {i}"}]}]
                ),
                "server.address": "api.openai.com",
            }
        )
        print(format(s.get_span_context().span_id, "016x"), flush=True)
    time.sleep(0.01)
with tracer.start_as_current_span("execute_tool") as s:
    s.set_attribute("gen_ai.operation.name", "execute_tool")
    print("trace", format(s.get_span_context().trace_id, "032x"), flush=True)
provider.shutdown()
sys.exit(1 if failed else 0)
