# Server-side OpenTelemetry and Langfuse OTLP export

Foundry Stream Lab supports exporting distributed traces to **OpenTelemetry
Collector**, **Langfuse (v3 OTLP `/api/public/otel`)**, or **Azure Monitor**
purely on the **server side** — without weakening browser CSP, without adding
unschemaed Kafka keys, and without capturing prompt or response bodies.

## Hard security and contract invariants

| Boundary | Enforcement in this repository |
| --- | --- |
| **Browser CSP** | `ApiVerticle` enforces `connect-src 'self'`. The dashboard never accepts or calls external OTLP/Langfuse URLs and never holds OTLP credentials. |
| **Kafka schema** | [`docs/contracts/telemetry-event-v1.schema.json`](contracts/telemetry-event-v1.schema.json) sets `"additionalProperties": false`. OTLP export runs out-of-band on the JVM / Collector / Python smoke tool and never injects unschemaed keys into `foundry.telemetry.v1`. |
| **Privacy boundary** | Prompt and response content capture stays disabled (`OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT=false`), baggage propagation stays off, HTTP auth headers are not captured, and raw deployment/endpoint identifiers stay out of Kafka/SSE/API payloads. |

## Option A: OpenTelemetry Java Agent + loopback Collector (recommended)

Running a loopback-bound OpenTelemetry Collector (`127.0.0.1:4318`) lets you
attach zero-code JVM instrumentation to `foundry-stream-lab.jar` and enforce
defense-in-depth attribute scrubbing before any span leaves localhost.

1. Start the OpenTelemetry Collector with the sanitized pipeline template:

   ```bash
   otelcol-contrib --config docs/profiles/otel-collector-config.example.yaml
   ```

   By default the template routes spans only to the local `debug` exporter so
   nothing leaves your machine until you explicitly enable `otlphttp/langfuse`.

2. Download the official OpenTelemetry Java Agent JAR
   (`opentelemetry-javaagent.jar`) from the OpenTelemetry releases page, load the
   server-side environment template, and launch the gateway:

   ```bash
   set -a && source docs/profiles/otel-langfuse.env.example && set +a

   JAVA_TOOL_OPTIONS="-javaagent:/path/to/opentelemetry-javaagent.jar" \
   AI_PROVIDER=simulated \
   EVENT_TRANSPORT=kafka \
   KAFKA_BOOTSTRAP_SERVERS=localhost:9092 \
   java -jar app/target/foundry-stream-lab.jar
   ```

3. To forward scrubbed traces from the Collector to **Langfuse**, export your
   Langfuse OTLP endpoint and Basic auth token in the Collector shell (never in
   git or browser code) and add `otlphttp/langfuse` to `service.pipelines.traces.exporters`:

   ```bash
   export LANGFUSE_OTLP_ENDPOINT="http://127.0.0.1:3000/api/public/otel"
   export LANGFUSE_BASIC_AUTH="$(printf '%s:%s' "$LANGFUSE_PUBLIC_KEY" "$LANGFUSE_SECRET_KEY" | base64)"
   ```

## Option B: Direct server-side Langfuse OTLP export

If you prefer sending spans directly from the JVM agent to a self-hosted
loopback Langfuse instance (`http://127.0.0.1:3000/api/public/otel`) or
Langfuse Cloud (`https://cloud.langfuse.com/api/public/otel` or
`https://us.cloud.langfuse.com/api/public/otel`), set the standard OTLP
variables in the gateway process environment only:

```bash
set -a && source docs/profiles/otel-langfuse.env.example && set +a

export OTEL_EXPORTER_OTLP_ENDPOINT="http://127.0.0.1:3000/api/public/otel"
export OTEL_EXPORTER_OTLP_PROTOCOL="http/protobuf"
export OTEL_EXPORTER_OTLP_HEADERS="Authorization=Basic $(printf '%s:%s' "$LANGFUSE_PUBLIC_KEY" "$LANGFUSE_SECRET_KEY" | base64)"

JAVA_TOOL_OPTIONS="-javaagent:/path/to/opentelemetry-javaagent.jar" \
java -jar app/target/foundry-stream-lab.jar
```

Review [`docs/profiles/otel-langfuse.env.example`](profiles/otel-langfuse.env.example)
before enabling cloud egress and confirm `OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT=false`
remains set.

## Option C: Microsoft Foundry managed tracing (Azure Monitor)

For live Microsoft Foundry runs, [`tools/foundry/live_smoke.py`](../tools/foundry/live_smoke.py)
exports OpenTelemetry spans to the project-connected Application Insights
workspace via `DefaultAzureCredential` with prompt/response content recording
and baggage propagation disabled before instrumentation is imported. See
[docs/foundry.md#managed-tracing](foundry.md#managed-tracing) for the exact
command and verification notes.
