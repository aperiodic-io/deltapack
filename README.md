# Deltapack

**Keep every LLM prompt at ~1% of the storage. Byte-exact, ~100× smaller, and any single record reads back in milliseconds.**

Every step of an AI agent run re-logs the entire conversation so far. A 200-step run writes your system prompt and tool schemas 200 times, its first tool output 199 times, and its second 198 times. Most of what sits in your gateway logs, trace store, or audit archive is copies of bytes you already stored.

```
what your logs normally write                       what Deltapack writes

span 1  [system][tools][turn 1]                     [system][tools][turn 1]
span 2  [system][tools][turn 1][turn 2]             + [turn 2]
span 3  [system][tools][turn 1][turn 2][turn 3]     + [turn 3]
```

Deltapack stores each record as a lossless delta against the recent record it overlaps with most, so every turn costs roughly its new bytes. On 7,343 OpenTelemetry GenAI spans from 300 public SWE-agent runs (16 traces running concurrently, 337 MB of raw JSON lines):

| Stored as | Size | Ratio |
|---|---:|---:|
| zstd-1 in 1 MiB blocks, arrival order (how a column store compresses) | 34.6 MB | 9.7× |
| Per-trace message deduplication + zstd-1 blocks | 14.6 MB | 23× |
| **Deltapack (one record per span)** | **3.2 MB** | **105×** |

Block compressors fall short here because they only see one block at a time. With 16 agents running in parallel, the previous turn of a prompt usually lands in an earlier block, and long contexts outgrow a block altogether. Deltapack matches each record directly against recent records, regardless of size.

At ~100× compression, a terabyte of raw spans fits in under 10 GB. You can stop sampling traces, stop truncating prompts, and still pull any single request back out in milliseconds.

## What you can do with it

- **Reproduce production failures.** For requests recorded by `deltapack server --record-dir`, `deltapack log get` writes the exact request bytes sent to the provider so you can replay or inspect what the model actually saw.
- **Pull any trace on demand.** `deltapack log show --trace <id>` outputs every span in a trace as clean JSON lines, with prompts and attributes already decoded from OTLP protobuf or JSON.
- **Build eval and fine-tuning sets from real traffic.** Pipe `deltapack log show --since 7d ~/deltapack/*.dpk` into `jq`, DuckDB, or pandas. Every prompt and tool result is intact: nothing sampled out, nothing cut off at a size limit.
- **Keep audit trails without the storage bill.** Retain full records as long as compliance requires (`--keep-days`), or hand each closed file to S3/GCS with `--on-rotate`, at ~1% of the raw footprint.
- **Measure savings on your own traffic.** Run `deltapack log estimate` on an existing JSONL export before deploying, or `deltapack log stats` on live recordings.

## Try it in 60 seconds

With `deltapack` and `jq` on your `PATH` (and port 4318 free), this posts three turns of an agent trace as an OTLP exporter would, then reads them back:

```bash
rm -rf ./deltapack
deltapack collect --record-dir ./deltapack > /dev/null 2>&1 &
sleep 1
system=$(printf 'You are a careful coding agent. %.0s' {1..200})
history=""
for turn in 1 2 3; do
  history="$history step $turn."
  curl -s -o /dev/null http://127.0.0.1:4318/v1/traces -H 'content-type: application/json' -d '{"resourceSpans":[{
    "resource":{"attributes":[{"key":"service.name","value":{"stringValue":"demo-agent"}}]},
    "scopeSpans":[{"spans":[{"traceId":"4bf92f3577b34da6a3ce929d0e0e4736","spanId":"000000000000000'$turn'",
    "name":"chat","attributes":[{"key":"gen_ai.prompt","value":{"stringValue":"'"$system$history"'"}}]}]}]}]}'
done
deltapack log stats ./deltapack/*.dpk
deltapack log show --trace 4bf92f3577b34da6a3ce929d0e0e4736 ./deltapack/*.dpk |
  jq -c '{record, name, service: .resource["service.name"], ends: .attributes["gen_ai.prompt"][-24:]}'
kill %1
```

```
3 records, 20166 bytes in 760 on disk (26.5x)	./deltapack/1795474283580-31119-000000.dpk
{"record":0,"name":"chat","service":"demo-agent","ends":"l coding agent.  step 1."}
{"record":1,"name":"chat","service":"demo-agent","ends":" agent.  step 1. step 2."}
{"record":2,"name":"chat","service":"demo-agent","ends":" step 1. step 2. step 3."}
```

Each turn re-sends the full prompt; each record after the first stores only the new turn.

## Quick start: drop it in with one environment variable

If your agent, framework, or gateway already emits OpenTelemetry, you don't need to change a line of code. Start the collector, point your OTLP exporter at it, and every span and log record lands on your disk.

```bash
cargo install deltapack-cli
```

Other ways to install:
- **Docker:** `ghcr.io/aperiodic-io/deltapack`
- **Python CLI:** `pip install deltapack-cli`
- **Homebrew (macOS & Linux):** `brew tap aperiodic-io/deltapack https://github.com/aperiodic-io/deltapack && brew install deltapack` (`--HEAD` until the first release)
- **Prebuilt Linux binaries:** static musl binaries (`x86_64` and `aarch64`) on the [releases page](https://github.com/aperiodic-io/deltapack/releases) from the next release onward. Note that musl's allocator is slower under heavy multi-thread load; for maximum throughput, build with `cargo` or run the Docker image.

Start the collector:

```bash
deltapack collect --record-dir ~/deltapack        # OTLP/HTTP on 127.0.0.1:4318, OTLP/gRPC on :4317
```

Point your exporter at it:

```bash
export OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318
export OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf   # or grpc, with http://127.0.0.1:4317
```

Run your agent as usual, then inspect what was recorded:

```bash
deltapack log stats ~/deltapack/*.dpk       # per file: records, raw bytes, bytes on disk, ratio
```

```bash
deltapack log show ~/deltapack/*.dpk        # one JSON line per span or log record
```

Use `log ls` to list individual records and `log unpack` to restore them byte for byte ([Reading it back](#reading-it-back)).

`collect` accepts OTLP traces, logs, and metrics over HTTP or gRPC (protobuf or JSON, compressed with gzip, deflate, brotli, zstd, or snappy, or uncompressed). It stays completely out of your LLM call path: unset the env var and Deltapack is out of the picture.

### Turn on prompt capture

Most OpenTelemetry SDKs omit prompt content by default until you opt in. Here are the flags for the most common tools:

**Claude Code** exports the full Messages API request, conversation history included:

```bash
export CLAUDE_CODE_ENABLE_TELEMETRY=1 OTEL_LOGS_EXPORTER=otlp
export OTEL_LOG_RAW_API_BODIES=1 CLAUDE_CODE_OTEL_CONTENT_MAX_LENGTH=67108864
```

**Python apps** (OpenAI, Anthropic, LangChain, LlamaIndex, CrewAI, …) using the official OpenTelemetry GenAI instrumentations with no code changes:

```bash
pip install opentelemetry-distro opentelemetry-exporter-otlp-proto-http opentelemetry-instrumentation-genai-openai
```

```bash
OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT=span_only OTEL_LOGS_EXPORTER=otlp opentelemetry-instrument python app.py
```

**Other tools** (combine each setting with the endpoint variables above):

| Tool | Content flag |
|---|---|
| Gemini CLI | `"telemetry": {"enabled": true, "otlpProtocol": "grpc", "otlpEndpoint": "http://127.0.0.1:4317", "logPrompts": true}` in `.gemini/settings.json` |
| GitHub Copilot CLI | `OTEL_INSTRUMENTATION_GENAI_CAPTURE_CONTENT=SPAN_ONLY` |
| VS Code Copilot | `github.copilot.chat.otel.enabled` and `github.copilot.chat.otel.captureContent` set to `true` |
| Goose | `OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT=true` |
| OpenLLMetry (Traceloop) | content is on by default; set `TRACELOOP_BASE_URL=http://127.0.0.1:4318` |
| OpenInference (Arize) | content is on by default |
| Vercel AI SDK | inputs and outputs are recorded by default |
| LiteLLM proxy | `callbacks: ["otel"]`; prompts are on by default |
| Microsoft Agent Framework | `ENABLE_SENSITIVE_DATA=true` |
| Semantic Kernel (Python) | `SEMANTICKERNEL_EXPERIMENTAL_GENAI_ENABLE_OTEL_DIAGNOSTICS_SENSITIVE=true` |

See [docs/integrations.md](docs/integrations.md) for copy-paste setups across 125+ tools: coding agents, SDKs, agent frameworks, gateways, cloud platform logs (Bedrock, Azure, Vertex AI), telemetry pipelines, inference servers, and observability backends. It also documents whether each tool's OTel export carries the full request, messages, prompts only, or no content at all.

### Keep your existing observability backend

Put Deltapack in front of the tracing backend you already use. Every batch is stored locally first, then forwarded as received with headers intact (headers are never written to disk). Your SaaS backend can sample, truncate, or expire spans to control costs while you keep every span in full.

```bash
deltapack collect --record-dir ~/deltapack --forward https://cloud.langfuse.com/api/public/otel
```

```bash
export OTEL_EXPORTER_OTLP_HEADERS="Authorization=Basic $(echo -n "$LANGFUSE_PUBLIC_KEY:$LANGFUSE_SECRET_KEY" | base64 -w0)"
```

| Backend | `--forward` | `OTEL_EXPORTER_OTLP_HEADERS` |
|---|---|---|
| Langfuse | `https://cloud.langfuse.com/api/public/otel` | `Authorization=Basic <base64 pk:sk>` |
| Arize Phoenix | `http://<host>:6006` | `Authorization=Bearer <key>` |
| LangSmith | `https://api.smith.langchain.com/otel` | `x-api-key=<key>` |
| Honeycomb | `https://api.honeycomb.io` | `x-honeycomb-team=<key>` |
| Grafana Cloud | `https://otlp-gateway-<zone>.grafana.net/otlp` | `Authorization=Basic <base64 instance:token>` |
| An OpenTelemetry Collector | `http://<host>:4318` | as configured |

More backends are listed in [docs/integrations.md](docs/integrations.md#forwarding-to-an-observability-backend).
`--forward` targets an OTLP/HTTP endpoint. Incoming gRPC exports are translated to OTLP/HTTP protobuf automatically, and backend HTTP errors are mapped back to gRPC status codes (429 and 502–504 become `UNAVAILABLE`, so exporters retry cleanly). This also lets gRPC-only exporters feed HTTP-only backends like Langfuse. gRPC arrives as cleartext HTTP/2 (`insecure`), so place a TLS proxy in front if exposed off-host.

## Integrations

Click any tool for its copy-paste setup in [docs/integrations.md](docs/integrations.md). Hover a name to see what its OpenTelemetry export carries; for tools that omit prompts over OTel, the guide configures the recording proxy instead.

<!-- integrations:start: generated from docs/integrations.md's headings -->
**LLM gateways**

<table>
<tr><td width="25%"><a href="docs/integrations.md#litellm-proxy" title="Over OTel: payload logs"><img src="https://avatars.githubusercontent.com/u/121462774?s=40" width="20" height="20" alt=""> LiteLLM</a></td><td width="25%"><a href="docs/integrations.md#kong-ai-gateway" title="Over OTel: payload logs"><img src="https://avatars.githubusercontent.com/u/962416?s=40" width="20" height="20" alt=""> Kong AI Gateway</a></td><td width="25%"><a href="docs/integrations.md#portkey-open-source-gateway" title="Over OTel: no export"><img src="https://avatars.githubusercontent.com/u/131141116?s=40" width="20" height="20" alt=""> Portkey</a></td><td width="25%"><a href="docs/integrations.md#apache-apisix" title="Over OTel: payload logs"><img src="https://avatars.githubusercontent.com/u/47359?s=40" width="20" height="20" alt=""> Apache APISIX</a></td></tr>
<tr><td width="25%"><a href="docs/integrations.md#bifrost" title="Over OTel: messages"><img src="https://avatars.githubusercontent.com/u/139708451?s=40" width="20" height="20" alt=""> Bifrost</a></td><td width="25%"><a href="docs/integrations.md#tensorzero" title="Over OTel: unverified"><img src="https://avatars.githubusercontent.com/u/148420822?s=40" width="20" height="20" alt=""> TensorZero</a></td><td width="25%"><a href="docs/integrations.md#agentgateway" title="Over OTel: messages"><img src="https://avatars.githubusercontent.com/u/208695296?s=40" width="20" height="20" alt=""> agentgateway</a></td><td width="25%"><a href="docs/integrations.md#envoy-ai-gateway-agent-router" title="Over OTel: messages"><img src="https://avatars.githubusercontent.com/u/314453756?s=40" width="20" height="20" alt=""> Envoy AI Gateway</a></td></tr>
<tr><td width="25%"><a href="docs/integrations.md#higress" title="Over OTel: fields only"><img src="https://avatars.githubusercontent.com/u/116630909?s=40" width="20" height="20" alt=""> Higress</a></td><td width="25%"><a href="docs/integrations.md#traefik-hub-ai-gateway" title="Over OTel: messages"><img src="https://avatars.githubusercontent.com/u/14280338?s=40" width="20" height="20" alt=""> Traefik Hub</a></td><td width="25%"><a href="docs/integrations.md#openrouter" title="Over OTel: messages"><img src="https://avatars.githubusercontent.com/u/139423088?s=40" width="20" height="20" alt=""> OpenRouter</a></td><td width="25%"><a href="docs/integrations.md#cloudflare-ai-gateway" title="Over OTel: messages"><img src="https://avatars.githubusercontent.com/u/314135?s=40" width="20" height="20" alt=""> Cloudflare AI Gateway</a></td></tr>
<tr><td width="25%"><a href="docs/integrations.md#helicone" title="Over OTel: no export"><img src="https://avatars.githubusercontent.com/u/114524975?s=40" width="20" height="20" alt=""> Helicone</a></td><td width="25%"><a href="docs/integrations.md#vercel-ai-gateway" title="Over OTel: metadata only"><img src="https://avatars.githubusercontent.com/u/14985020?s=40" width="20" height="20" alt=""> Vercel AI Gateway</a></td><td width="25%"><a href="docs/integrations.md#mlflow-ai-gateway" title="Over OTel: unverified"><img src="https://avatars.githubusercontent.com/u/39938107?s=40" width="20" height="20" alt=""> MLflow AI Gateway</a></td><td width="25%"></td></tr>
</table>

**Coding agents**

<table>
<tr><td width="25%"><a href="docs/integrations.md#claude-code" title="Over OTel: full request"><img src="https://avatars.githubusercontent.com/u/76263028?s=40" width="20" height="20" alt=""> Claude Code</a></td><td width="25%"><a href="docs/integrations.md#claude-agent-sdk" title="Over OTel: full request"><img src="https://avatars.githubusercontent.com/u/76263028?s=40" width="20" height="20" alt=""> Claude Agent SDK</a></td><td width="25%"><a href="docs/integrations.md#gemini-cli" title="Over OTel: messages"><img src="https://avatars.githubusercontent.com/u/161781182?s=40" width="20" height="20" alt=""> Gemini CLI</a></td><td width="25%"><a href="docs/integrations.md#qwen-code" title="Over OTel: messages"><img src="https://avatars.githubusercontent.com/u/141221163?s=40" width="20" height="20" alt=""> Qwen Code</a></td></tr>
<tr><td width="25%"><a href="docs/integrations.md#github-copilot-cli" title="Over OTel: messages"><img src="https://avatars.githubusercontent.com/u/9919?s=40" width="20" height="20" alt=""> GitHub Copilot CLI</a></td><td width="25%"><a href="docs/integrations.md#vs-code-copilot-chat" title="Over OTel: messages"><img src="https://avatars.githubusercontent.com/u/9919?s=40" width="20" height="20" alt=""> VS Code Copilot</a></td><td width="25%"><a href="docs/integrations.md#goose" title="Over OTel: messages"><img src="https://avatars.githubusercontent.com/u/271095942?s=40" width="20" height="20" alt=""> Goose</a></td><td width="25%"><a href="docs/integrations.md#openai-codex-cli" title="Over OTel: prompts only"><img src="https://avatars.githubusercontent.com/u/14957082?s=40" width="20" height="20" alt=""> Codex CLI</a></td></tr>
<tr><td width="25%"><a href="docs/integrations.md#openhands" title="Over OTel: unverified"><img src="https://avatars.githubusercontent.com/u/225919603?s=40" width="20" height="20" alt=""> OpenHands</a></td><td width="25%"><a href="docs/integrations.md#kilo-code" title="Over OTel: unverified"><img src="https://avatars.githubusercontent.com/u/201822503?s=40" width="20" height="20" alt=""> Kilo Code</a></td><td width="25%"><a href="docs/integrations.md#cline-and-roo-code" title="Over OTel: metadata only"><img src="https://avatars.githubusercontent.com/u/184127137?s=40" width="20" height="20" alt=""> Cline</a></td><td width="25%"><a href="docs/integrations.md#cline-and-roo-code" title="Over OTel: no OTel"><img src="https://avatars.githubusercontent.com/u/211522643?s=40" width="20" height="20" alt=""> Roo Code</a></td></tr>
<tr><td width="25%"><a href="docs/integrations.md#opencode" title="Over OTel: no OTel"><img src="https://avatars.githubusercontent.com/u/66570915?s=40" width="20" height="20" alt=""> OpenCode</a></td><td width="25%"><a href="docs/integrations.md#aider" title="Over OTel: no OTel"><img src="https://avatars.githubusercontent.com/u/172139148?s=40" width="20" height="20" alt=""> Aider</a></td><td width="25%"><a href="docs/integrations.md#continue" title="Over OTel: no OTel"><img src="https://avatars.githubusercontent.com/u/127876214?s=40" width="20" height="20" alt=""> Continue</a></td><td width="25%"><a href="docs/integrations.md#swe-agent-and-mini-swe-agent" title="Over OTel: no OTel"><img src="https://avatars.githubusercontent.com/u/166046056?s=40" width="20" height="20" alt=""> SWE-agent</a></td></tr>
<tr><td width="25%"><a href="docs/integrations.md#crush" title="Over OTel: no OTel"><img src="https://avatars.githubusercontent.com/u/57376114?s=40" width="20" height="20" alt=""> Crush</a></td><td width="25%"><a href="docs/integrations.md#pi" title="Over OTel: no OTel"><img src="https://avatars.githubusercontent.com/u/207902832?s=40" width="20" height="20" alt=""> Pi</a></td><td width="25%"><a href="docs/integrations.md#zed" title="Over OTel: no OTel"><img src="https://avatars.githubusercontent.com/u/79345384?s=40" width="20" height="20" alt=""> Zed</a></td><td width="25%"></td></tr>
</table>

**Personal and autonomous agents**

<table>
<tr><td width="25%"><a href="docs/integrations.md#openclaw" title="Over OTel: messages"><img src="https://avatars.githubusercontent.com/u/252820863?s=40" width="20" height="20" alt=""> OpenClaw</a></td><td width="25%"><a href="docs/integrations.md#hermes-agent" title="Over OTel: messages"><img src="https://avatars.githubusercontent.com/u/134168893?s=40" width="20" height="20" alt=""> Hermes Agent</a></td><td width="25%"><a href="docs/integrations.md#nanobot" title="Over OTel: no OTel"><img src="https://avatars.githubusercontent.com/u/118165258?s=40" width="20" height="20" alt=""> nanobot</a></td><td width="25%"><a href="docs/integrations.md#open-interpreter" title="Over OTel: prompts only"><img src="https://avatars.githubusercontent.com/u/163192481?s=40" width="20" height="20" alt=""> Open Interpreter</a></td></tr>
<tr><td width="25%"><a href="docs/integrations.md#letta" title="Over OTel: unverified"><img src="https://avatars.githubusercontent.com/u/177780362?s=40" width="20" height="20" alt=""> Letta</a></td><td width="25%"><a href="docs/integrations.md#agent-zero" title="Over OTel: no OTel"><img src="https://avatars.githubusercontent.com/u/216033749?s=40" width="20" height="20" alt=""> Agent Zero</a></td><td width="25%"><a href="docs/integrations.md#openmanus" title="Over OTel: no OTel"><img src="https://avatars.githubusercontent.com/u/198047230?s=40" width="20" height="20" alt=""> OpenManus</a></td><td width="25%"><a href="docs/integrations.md#autogpt" title="Over OTel: no OTel"><img src="https://avatars.githubusercontent.com/u/130738209?s=40" width="20" height="20" alt=""> AutoGPT</a></td></tr>
</table>

**Agent workflow platforms**

<table>
<tr><td width="25%"><a href="docs/integrations.md#n8n" title="Over OTel: messages (Agents feature)"><img src="https://avatars.githubusercontent.com/u/45487711?s=40" width="20" height="20" alt=""> n8n</a></td><td width="25%"><a href="docs/integrations.md#dify" title="Over OTel: messages"><img src="https://avatars.githubusercontent.com/u/127165244?s=40" width="20" height="20" alt=""> Dify</a></td><td width="25%"><a href="docs/integrations.md#langflow" title="Over OTel: messages"><img src="https://avatars.githubusercontent.com/u/85702467?s=40" width="20" height="20" alt=""> Langflow</a></td><td width="25%"><a href="docs/integrations.md#flowise" title="Over OTel: messages"><img src="https://avatars.githubusercontent.com/u/128289781?s=40" width="20" height="20" alt=""> Flowise</a></td></tr>
<tr><td width="25%"><a href="docs/integrations.md#open-webui" title="Over OTel: metadata only"><img src="https://avatars.githubusercontent.com/u/158137808?s=40" width="20" height="20" alt=""> Open WebUI</a></td><td width="25%"><a href="docs/integrations.md#librechat" title="Over OTel: metadata only"><img src="https://avatars.githubusercontent.com/u/110412045?s=40" width="20" height="20" alt=""> LibreChat</a></td><td width="25%"><a href="docs/integrations.md#anythingllm" title="Over OTel: no OTel"><img src="https://avatars.githubusercontent.com/u/134426827?s=40" width="20" height="20" alt=""> AnythingLLM</a></td><td width="25%"><a href="docs/integrations.md#activepieces" title="Over OTel: unverified"><img src="https://avatars.githubusercontent.com/u/99494700?s=40" width="20" height="20" alt=""> Activepieces</a></td></tr>
<tr><td width="25%"><a href="docs/integrations.md#rivet" title="Over OTel: no OTel"><img src="https://avatars.githubusercontent.com/u/20408767?s=40" width="20" height="20" alt=""> Rivet</a></td><td width="25%"></td><td width="25%"></td><td width="25%"></td></tr>
</table>

**SDKs and agent frameworks**

<table>
<tr><td width="25%"><a href="docs/integrations.md#opentelemetry-genai-instrumentations-python" title="Over OTel: messages"><img src="https://avatars.githubusercontent.com/u/49998002?s=40" width="20" height="20" alt=""> OpenTelemetry GenAI</a></td><td width="25%"><a href="docs/integrations.md#openllmetry-traceloop" title="Over OTel: messages"><img src="https://avatars.githubusercontent.com/u/125419530?s=40" width="20" height="20" alt=""> OpenLLMetry</a></td><td width="25%"><a href="docs/integrations.md#openinference-arize" title="Over OTel: messages"><img src="https://avatars.githubusercontent.com/u/59858760?s=40" width="20" height="20" alt=""> OpenInference</a></td><td width="25%"><a href="docs/integrations.md#langfuse-sdk" title="Over OTel: messages"><img src="https://avatars.githubusercontent.com/u/134601687?s=40" width="20" height="20" alt=""> Langfuse</a></td></tr>
<tr><td width="25%"><a href="docs/integrations.md#langsmith-langchain-langgraph" title="Over OTel: messages"><img src="https://avatars.githubusercontent.com/u/126733545?s=40" width="20" height="20" alt=""> LangSmith</a></td><td width="25%"><a href="docs/integrations.md#pydantic-logfire-and-pydantic-ai" title="Over OTel: messages"><img src="https://avatars.githubusercontent.com/u/110818415?s=40" width="20" height="20" alt=""> Pydantic AI, Logfire</a></td><td width="25%"><a href="docs/integrations.md#langchain-and-langgraph" title="Over OTel: messages"><img src="https://avatars.githubusercontent.com/u/126733545?s=40" width="20" height="20" alt=""> LangChain, LangGraph</a></td><td width="25%"><a href="docs/integrations.md#llamaindex" title="Over OTel: messages"><img src="https://avatars.githubusercontent.com/u/130722866?s=40" width="20" height="20" alt=""> LlamaIndex</a></td></tr>
<tr><td width="25%"><a href="docs/integrations.md#openai-agents-sdk" title="Over OTel: messages"><img src="https://avatars.githubusercontent.com/u/14957082?s=40" width="20" height="20" alt=""> OpenAI Agents SDK</a></td><td width="25%"><a href="docs/integrations.md#vercel-ai-sdk" title="Over OTel: messages"><img src="https://avatars.githubusercontent.com/u/14985020?s=40" width="20" height="20" alt=""> Vercel AI SDK</a></td><td width="25%"><a href="docs/integrations.md#mastra" title="Over OTel: messages"><img src="https://avatars.githubusercontent.com/u/149120496?s=40" width="20" height="20" alt=""> Mastra</a></td><td width="25%"><a href="docs/integrations.md#crewai" title="Over OTel: messages"><img src="https://avatars.githubusercontent.com/u/170677839?s=40" width="20" height="20" alt=""> CrewAI</a></td></tr>
<tr><td width="25%"><a href="docs/integrations.md#autogen" title="Over OTel: unverified"><img src="https://avatars.githubusercontent.com/u/6154722?s=40" width="20" height="20" alt=""> AutoGen</a></td><td width="25%"><a href="docs/integrations.md#microsoft-agent-framework" title="Over OTel: messages"><img src="https://avatars.githubusercontent.com/u/6154722?s=40" width="20" height="20" alt=""> Microsoft Agent Framework</a></td><td width="25%"><a href="docs/integrations.md#semantic-kernel" title="Over OTel: messages"><img src="https://avatars.githubusercontent.com/u/6154722?s=40" width="20" height="20" alt=""> Semantic Kernel</a></td><td width="25%"><a href="docs/integrations.md#spring-ai" title="Over OTel: messages"><img src="https://avatars.githubusercontent.com/u/317776?s=40" width="20" height="20" alt=""> Spring AI</a></td></tr>
<tr><td width="25%"><a href="docs/integrations.md#strands-agents" title="Over OTel: messages"><img src="https://avatars.githubusercontent.com/u/209155962?s=40" width="20" height="20" alt=""> Strands Agents</a></td><td width="25%"><a href="docs/integrations.md#google-adk" title="Over OTel: messages"><img src="https://avatars.githubusercontent.com/u/1342004?s=40" width="20" height="20" alt=""> Google ADK</a></td><td width="25%"><a href="docs/integrations.md#smolagents" title="Over OTel: messages"><img src="https://avatars.githubusercontent.com/u/25720743?s=40" width="20" height="20" alt=""> smolagents</a></td><td width="25%"><a href="docs/integrations.md#haystack" title="Over OTel: messages"><img src="https://avatars.githubusercontent.com/u/51827949?s=40" width="20" height="20" alt=""> Haystack</a></td></tr>
<tr><td width="25%"><a href="docs/integrations.md#dspy-agno" title="Over OTel: messages"><img src="https://avatars.githubusercontent.com/u/3046006?s=40" width="20" height="20" alt=""> DSPy</a></td><td width="25%"><a href="docs/integrations.md#dspy-agno" title="Over OTel: messages"><img src="https://avatars.githubusercontent.com/u/104874993?s=40" width="20" height="20" alt=""> Agno</a></td><td width="25%"><a href="docs/integrations.md#langchain4j-genkit" title="Over OTel: no OTel"><img src="https://avatars.githubusercontent.com/u/132277850?s=40" width="20" height="20" alt=""> LangChain4j</a></td><td width="25%"><a href="docs/integrations.md#langchain4j-genkit" title="Over OTel: no OTel"><img src="https://avatars.githubusercontent.com/u/1335026?s=40" width="20" height="20" alt=""> Genkit</a></td></tr>
</table>

**Telemetry pipelines**

<table>
<tr><td width="25%"><a href="docs/integrations.md#opentelemetry-collector" title="Over OTel: tee"><img src="https://avatars.githubusercontent.com/u/49998002?s=40" width="20" height="20" alt=""> OpenTelemetry Collector</a></td><td width="25%"><a href="docs/integrations.md#grafana-alloy" title="Over OTel: tee"><img src="https://avatars.githubusercontent.com/u/7195757?s=40" width="20" height="20" alt=""> Grafana Alloy</a></td><td width="25%"><a href="docs/integrations.md#fluent-bit" title="Over OTel: tee"><img src="https://avatars.githubusercontent.com/u/859518?s=40" width="20" height="20" alt=""> Fluent Bit</a></td><td width="25%"><a href="docs/integrations.md#vector" title="Over OTel: tee"><img src="https://avatars.githubusercontent.com/u/16866914?s=40" width="20" height="20" alt=""> Vector</a></td></tr>
<tr><td width="25%"><a href="docs/integrations.md#logstash" title="Over OTel: tee"><img src="https://avatars.githubusercontent.com/u/6764390?s=40" width="20" height="20" alt=""> Logstash</a></td><td width="25%"></td><td width="25%"></td><td width="25%"></td></tr>
</table>

**Cloud platform logs**

<table>
<tr><td width="25%"><a href="docs/integrations.md#aws-bedrock" title="Over OTel: invocation logs"><img src="https://avatars.githubusercontent.com/u/2232217?s=40" width="20" height="20" alt=""> AWS Bedrock</a></td><td width="25%"><a href="docs/integrations.md#azure-api-management-azure-openai" title="Over OTel: LLM logs"><img src="https://avatars.githubusercontent.com/u/6844498?s=40" width="20" height="20" alt=""> Azure API Management</a></td><td width="25%"><a href="docs/integrations.md#google-vertex-ai" title="Over OTel: request-response logs"><img src="https://avatars.githubusercontent.com/u/2810941?s=40" width="20" height="20" alt=""> Google Vertex AI</a></td><td width="25%"></td></tr>
</table>
<!-- integrations:end -->

## Deploy it

- **Docker Compose:** [deploy/docker-compose.yml](deploy/docker-compose.yml) runs `deltapack collect` in front of Arize Phoenix: exporters send to `localhost:4318`, Phoenix displays the traces, and Deltapack retains every span in full for 30 days.
- **Kubernetes:** [deploy/k8s/deltapack.yaml](deploy/k8s/deltapack.yaml) deploys an unprivileged `StatefulSet` (read-only root filesystem, persistent volume for recordings) behind a `Service` on `4318`/`4317`, with Prometheus metrics on `9464`.

CI tests both on every pull request: the Compose stack against a live Phoenix instance, and the Kubernetes manifest on a `kind` cluster.

## Other ways in

OpenTelemetry covers most stacks. If yours doesn't use OTel (or omits prompts over OTel), you have four other options:

| What you have | Use | What changes in your stack |
|---|---|---|
| A gateway with an HTTP log plugin (Kong, LiteLLM) | [`deltapack collect`](#as-your-gateways-log-sink) | one plugin setting |
| A tool that omits prompts over OTel, or has no OTel export | [`deltapack server --record-dir`](#as-a-recording-proxy) | the provider base URL |
| Existing JSONL files of spans or request logs | [`deltapack log pack`](#on-files-you-already-have) | nothing |
| A custom ingest service, script, or notebook | [the Rust, Python, Go, or TypeScript library](#embedded-in-rust-or-python) | a few lines of code |

Every route writes the same `.dpk` (DPK1) files, and [`deltapack log`](#reading-it-back) and all language libraries read them all.

### As your gateway's log sink

Anything that can `POST` a JSON log entry can send directly to `deltapack collect`. You choose the path, and Deltapack records it alongside each entry.

```bash
deltapack collect --record-dir /var/log/deltapack
```

**LiteLLM:** enable the `generic_api` callback and set `GENERIC_LOGGER_ENDPOINT=http://deltapack-collect:4318/litellm`.

```yaml
litellm_settings:
  callbacks: ["generic_api"]
```

**Kong AI Gateway:** enable payload logging on `ai-proxy` and forward entries with `http-log`. Agent prompts often exceed Kong's default size limits, so raise `max_request_body_size` and set `KONG_NGINX_HTTP_CLIENT_BODY_BUFFER_SIZE=16m` (if Kong spills a body to a temp file, it returns HTTP 400 `"request body doesn't contain valid prompts"`).

```yaml
plugins:
  - name: ai-proxy
    config:
      max_request_body_size: 16777216
      logging: { log_payloads: true, log_statistics: true }
      # route_type, auth, model: as you have them
  - name: http-log
    config:
      http_endpoint: http://deltapack-collect:4318/kong
      content_type: application/json
```

### As a recording proxy

For tools whose OTel export omits prompts (Codex CLI, Cline, Aider, OpenCode), gateways with no log export (Portkey), or cases where you want the exact bytes sent to the model provider, run `deltapack server` as a recording proxy. Each request body is flushed to disk before being forwarded upstream, so your archive is an exact record of what the model was asked. Recording is fail-open: if a disk write fails, Deltapack logs the error, increments a metric, and still forwards the request.

```bash
deltapack server --upstream https://api.anthropic.com --record-dir /var/log/deltapack
```

```bash
ANTHROPIC_BASE_URL=http://127.0.0.1:8080 claude
```

API keys pass straight through to the upstream. HTTP headers are never written to disk.

**WebSocket sessions** (realtime and voice APIs) are supported too: the server upgrades the connection upstream (`ws://` or `wss://` matching `--upstream`), preserving headers and subprotocols, and records each text or binary frame as its own entry (`WS>` outbound, `WS<` inbound; `deltapack log ls` lists them in order). Refused handshakes return the upstream status; unreachable upstreams return `502`, or `504` after 30 s. Individual messages are capped at `--max-body`. The server pings clients every 30 s and closes sessions silent for 75 s.

### On files you already have

Already have JSONL exports of spans, gateway logs, or eval runs? Pack them into `.dpk` before shipping to object storage and keep ~1% of the bytes:

```bash
deltapack log pack spans.dpk --window 32 < exported-spans.jsonl
```

```bash
deltapack log unpack spans.dpk | cmp - exported-spans.jsonl    # silent: every byte matches
```

Set `--window` to roughly the number of concurrent traces or conversations interleaved in the file (default `16`).

### Embedded in Rust or Python

**Rust:** `deltapack::log::Writer` appends records; `deltapack::log::Reader` indexes and reads them back.

```rust
let mut log = deltapack::log::Writer::new(std::io::BufWriter::new(file), 16)?; // window
log.append(b"2026-11-20T14:15:00Z trace=ab12", body)?;                         // meta, body
```

**Python** ([python/](python/README.md)): read and write `.dpk` files directly from an ingest pipeline or notebook. Both `append` and reads release the GIL.

```python
import deltapack

with deltapack.Writer("spans.dpk", window=16) as w:
    w.append(span_bytes, meta=b"trace=ab12")

for meta, body in deltapack.Reader("/var/log/deltapack/1763650000000-4242-000000.dpk"):
    ...

import pandas as pd                                   # decoded spans, matching `log show`
spans = pd.DataFrame(deltapack.Reader("/var/log/deltapack/1763650000000-4242-000000.dpk").spans())
spans.to_parquet("spans.parquet")
```

**Go** ([go/](go/README.md)) includes both a reader/writer and an OpenTelemetry Collector exporter that writes `.dpk` files directly from a Collector pipeline. **TypeScript** ([ts/](ts/README.md)) provides a zero-dependency Node reader.

`pip install deltapack-cli` installs the standalone `deltapack` CLI binary via its own wheel ([python/cli/](python/cli/)).

### Reading it back

```bash
deltapack log ls /var/log/deltapack/1763650000000-4242-000000.dpk       # index, base, stored bytes, meta
```

```bash
deltapack log get /var/log/deltapack/1763650000000-4242-000000.dpk 17 > request-17.json
```

`log get` restores a single record byte for byte (for proxy recordings, the exact body the provider received, ready to replay). `log unpack` restores every record. Both `collect` and `server` tag each record's metadata with its Unix timestamp (ms), HTTP method, path, content type, and any remaining encoding; `collect` also indexes the trace IDs of each OTLP trace or log batch.

`log show` outputs JSON lines: one line per span or log record for OTLP exports (protobuf or JSON) with attributes decoded to plain JSON, or the full `body` for non-OTLP records. Each line includes the source file, record index, and receive timestamp.

```bash
deltapack log show --trace 4bf92f3577b34da6a3ce929d0e0e4736 ~/deltapack/*.dpk     # one trace, every span
```

```bash
deltapack log show --since 2h ~/deltapack/*.dpk | jq -r 'select(.name == "chat") | .attributes["gen_ai.request.model"]'
```

```bash
duckdb -c "SELECT name, count(*) FROM read_json('spans.jsonl') GROUP BY name"   # after: deltapack log show … > spans.jsonl
duckdb -c "COPY (SELECT * FROM read_json('spans.jsonl')) TO 'spans.parquet'"     # Parquet, for any warehouse
```

`--trace` skips batches whose metadata doesn't contain that trace ID. Trace IDs must be hex (per OTLP/JSON); spans with base64 trace IDs still appear in unfiltered output, but `--trace` won't match them. `--since` and `--until` accept Unix milliseconds or relative durations (`90s`, `15m`, `2h`, `7d`).

Filter by span or resource attributes with `--attr KEY=VALUE` (repeat the flag to AND multiple conditions). Numbers match by value (`1` matches `1.0`); arrays and objects match exact JSON:

```bash
deltapack log show --attr gen_ai.request.model=gpt-4o --attr session.id=s-42 ~/deltapack/*.dpk
```

**Link from your tracing UI to full prompts:** when your observability backend truncates long payloads, enable `--read-listen` so the collector serves complete traces on demand (works great with Grafana data links, Langfuse, or Datadog custom links: `http://deltapack:4319/v1/traces/${traceId}`):

```bash
deltapack collect --record-dir ~/deltapack --read-listen 127.0.0.1:4319
curl -s http://127.0.0.1:4319/v1/traces/4bf92f3577b34da6a3ce929d0e0e4736 | jq .name
```

Reads scan the record directory with at most 4 concurrent requests (`503` above that) and cap responses at `--max-body` (`413` above that; use `log show` for larger traces). `--read-token-file` is global across all tenants (any holder can pass `?tenant=`, including `_none` and `_other`), so issue it only to trusted readers.

**Check your compression ratio** with `stats` (per-file and total; unreadable files are reported on stderr and cause a non-zero exit after summarizing the rest):

```bash
deltapack log stats ~/deltapack/*.dpk
```

**Estimate savings before deploying** by piping existing JSONL into `estimate` (nothing is written to disk):

```bash
deltapack log estimate --usd-per-gb 0.10 < exported-spans.jsonl
```

## What you can rely on

- **Byte-exact, verified on read.** Every record stores the SHA-256 hash of its original body and checks it when read. Corruption returns an error, never silent bad bytes.
- **Millisecond random access.** Pull any single record on its own (64 ms on the SWE-agent benchmark) without unpacking the file. Delta chain depth is strictly bounded.
- **Crash-safe appends.** A crash loses at most the single record mid-write. Everything written before it stays intact and readable, and each record is flushed before its request proceeds.
- **Self-contained rotation and retention.** Files rotate at `--rotate-bytes` (default 1 GiB), and restarts always open a fresh file instead of mutating old ones. Use `--keep-bytes` and `--keep-days` for automatic cleanup, or `--on-rotate` to ship closed files to object storage. Only one process can record to a directory at a time (locked on startup, with a warning on filesystems that don't support directory locks).
- **No leaked credentials.** Compressed payloads (gzip, deflate, brotli, zstd, snappy) are decoded before delta-encoding so compression sees the real content. HTTP headers — and therefore API keys — are never written to disk.
- **Fail-open in production.** Recording never takes your traffic down: a failed disk write increments `deltapack_record_failures_total` and forwards the request anyway.
- **Small, open file format.** No proprietary database or lock-in: just Zstandard frames behind a few varints, specified in [SPEC.md §7](SPEC.md#7-dpk1-a-log-of-bodies-stored-as-deltas).

### Measured end to end

300 public SWE-agent runs (16 traces in flight), sent by the OpenTelemetry Python SDK's OTLP exporter (protobuf + gzip) through `collect` into real backends:

| Pipeline | What arrived | Stored |
|---|---|---:|
| SDK → `collect --forward` → Langfuse 3.227 | all 7,643 spans, in both Langfuse and Deltapack | **3.26 MB** of DPK1 for 338.6 MB of protobuf (104×). Langfuse itself stored 31.6 MiB in ClickHouse (ZSTD(3)) plus 356 MB of raw events in S3 |
| SDK → `collect --forward` → OpenTelemetry Collector 0.115 | all 7,343 chat spans, matching span IDs at both ends | 2.63 MB for 338.5 MB (129×) |
| SDK over gRPC (gzip) → `collect --forward` → OpenTelemetry Collector 0.115 (OTLP/HTTP) | all 7,343 chat spans | 3.28 MB for 338.6 MB (103×) |
| 12 conversations, 4 concurrent → Kong 3.9 `ai-proxy` → `http-log` → `collect` | all 329 log entries with full message lists | 325 KB for 16.8 MB of Kong logs (52×) |

CI tests Deltapack against real container images of **LiteLLM** 1.110, **Kong** 3.9, and **Portkey** 1.15 on every pull request ([tests/gateways/](tests/gateways/test_gateways.py)).

### What it is not

- **Not a query engine.** `log show` filters by trace, time, and attributes, then streams JSON lines to `jq`, DuckDB, or pandas. Keep your observability backend for search and dashboards, and use Deltapack for the complete, un-truncated archive behind them.
- **Not a general-purpose log compressor.** The ~100× ratios come from workloads where each record repeats earlier ones (LLM prompts, agent traces, gateway payload logs). On unrelated logs, expect roughly zstd-level compression.
- **Not a multi-gigabyte-per-second firehose on one core.** Writing one record per span runs at ~12 MB/s per core because each span is tested against several candidate bases. OTLP batches typically delta against the previous batch in a single encode.
- **Unencrypted by default.** Without `--key-file` or `--key-dir`, `.dpk` files store bodies in the clear — protect them like any other prompt log, and use per-tenant directories (`--tenant-header`) when individual tenants must be deletable on their own.

## How it works

When a new record arrives, Deltapack matches it to the same session's previous record (by DPD1 base hash, OTLP trace IDs, or conversation prefix, falling back to a 16-record sliding window with at most 4 slow-path encodes). It records pointers to the unchanged prefix and suffix of the best matching base, then compresses only the new turn into a single Zstandard frame using the whole base as its reference (DPD1 v2, so content repeated from earlier in the conversation is still deduplicated). Stored records use compact DPK1 v3/v4 deltas that omit the redundant base hash while still verifying every rebuilt body by SHA-256. Records with no useful base are stored whole. To keep random-access reads fast, the writer starts a fresh base before any read chain would exceed 64 records or 1 GiB of reconstruction work, and `Reader::scan` drops each base as soon as its last dependent is rebuilt.

## The same codec on the wire: DPD1

The same delta that shrinks logs on disk can shrink requests over the network. Agents that re-upload multi-megabyte conversations on every turn can send each call as a delta against the previous one; `deltapack server` rebuilds the exact request body before forwarding it to the provider. A 6 MiB request adding one turn crosses the wire in 141 bytes. `deltapack client` and `deltapack server` add this with no code changes (negotiating DPD1 v2 automatically via `dpd1-version: 2`), or you can embed the Rust library directly. Full details in [docs/dpd1.md](docs/dpd1.md).

## Proxy reference

**`deltapack server`**: DPD1 in front of an HTTP API.

| Flag | Env | Default | |
|---|---|---|---|
| `--upstream` | `DELTAPACK_UPSTREAM` | (required) | The API to forward to. Its path is kept: `https://gw/x` + `/v1/messages` → `https://gw/x/v1/messages`. |
| `--listen` | `DELTAPACK_LISTEN` | `0.0.0.0:8080` | |
| `--store-bytes` | `DELTAPACK_STORE_BYTES` | 1 GiB | Memory for kept bases, all tenants together. The least recently used goes first. |
| `--ttl-seconds` | `DELTAPACK_TTL_SECONDS` | 1800 | A base unused this long is dropped. |
| `--max-body` | `DELTAPACK_MAX_BODY` | 64 MiB | The largest body kept or rebuilt. |
| `--scope-header` | `DELTAPACK_SCOPE_HEADERS` | `authorization,x-api-key` | The headers that identify a tenant. Bases never cross them. |
| `--metrics` | `DELTAPACK_METRICS` | off | Prometheus text at `http://<addr>/metrics`, on its own port. |
| `--record-dir` | `DELTAPACK_RECORD_DIR` | off | Store every request body forwarded in a new DPK1 file here. Requests are then buffered (up to `--max-body`). |
| `--record-window` | `DELTAPACK_RECORD_WINDOW` | 4096 | Max records back a new one may delta against (keyed by session; unkeyed scans the last 16). |
| `--rotate-bytes` | `DELTAPACK_ROTATE_BYTES` | 1 GiB | Start a new file once one reaches this size. |
| `--keep-bytes` | `DELTAPACK_KEEP_BYTES` | off | Delete the oldest closed files while the directory holds more than this. |
| `--keep-days` | `DELTAPACK_KEEP_DAYS` | off | Delete closed files last written more than this many days ago (checked at start, at each new file, and hourly). |
| `--on-rotate` | `DELTAPACK_ON_ROTATE` | off | Run this with `sh -c` once a file is closed, its path as `$1`: `'aws s3 mv "$1" s3://bucket/deltapack/'`. It should move or delete the file. One runs at a time, in order; wrap a slow one in `timeout`. Retention keeps a file until its command succeeds; files left from an earlier run, or whose command failed, get it again at start. |
| `--tenant-header` | `DELTAPACK_TENANT_HEADER` | off | Record each request in the directory of the tenant this header names (`acme/` in the record directory; `_none` when absent, `_invalid` for a name with anything but lowercase letters, digits, `.`, `_`, `-`, one starting with `.` or `_`, or a header given twice), each with its own files, lock, retention and `--on-rotate`. Each tenant holds two file descriptors and up to two threads, and `--keep-bytes` applies to each. Set it at a gateway that authenticates the tenant. |
| `--max-tenants` | `DELTAPACK_MAX_TENANTS` | 256 | Tenants given a directory of their own; any more share `_other` (with `--key-dir`, any more are not recorded). |
| `--key-file` | `DELTAPACK_KEY_FILE` | off | Seal every record with this key, a file of 64 hex digits (`openssl rand -hex 32`): bodies are unreadable without it (`deltapack log --key-file … show`). Each record's meta (time, method, path, trace ids) stays readable. |
| `--key-dir` | `DELTAPACK_KEY_DIR` | off | With `--tenant-header`: seal each tenant's records with its own key, `DIR/<tenant>.key`. Delete a tenant's key and its records are unreadable everywhere, copies included (the running collector keeps the key it read until it restarts). A tenant without a key, or one past `--max-tenants`, is not recorded: refused with 503 when there is no `--forward`, counted in `deltapack_unrecorded_total`. |
| `--read-listen` | `DELTAPACK_READ_LISTEN` | off | Serve `GET /v1/traces/{trace id}`: the trace's spans and log records as JSON lines, prompts whole (`?since=2h`; `?tenant=` with `--tenant-header`). Off a loopback address it needs `--read-token-file`. |
| `--read-token-file` | `DELTAPACK_READ_TOKEN_FILE` | off | A file holding the token a reader must send as `Authorization: Bearer …`. |

**`deltapack collect`**: a log sink that stores what is posted to it in DPK1 ([above](#quick-start-drop-it-in-with-one-environment-variable)).

| Flag | Env | Default | |
|---|---|---|---|
| `--record-dir` | `DELTAPACK_RECORD_DIR` | (required) | The new DPK1 file goes here. |
| `--forward` | `DELTAPACK_FORWARD` | none | The backend each request is sent on to: as received, or a gRPC Export as OTLP/HTTP protobuf. Without one, each is acknowledged. |
| `--listen` | `DELTAPACK_LISTEN` | `127.0.0.1:4318,127.0.0.1:4317` | Where to listen; each address takes OTLP/HTTP and OTLP/gRPC. On loopback: whoever reaches it can fill the disk. In a container, `0.0.0.0:4318,0.0.0.0:4317` on a private network. |
| `--record-window` | `DELTAPACK_RECORD_WINDOW` | 4096 | Max records back a new one may delta against (keyed by trace id; unkeyed scans the last 16). |
| `--rotate-bytes` | `DELTAPACK_ROTATE_BYTES` | 1 GiB | Start a new file once one reaches this size. Every file reads on its own. |
| `--keep-bytes` | `DELTAPACK_KEEP_BYTES` | off | Delete the oldest closed files while the directory holds more than this. |
| `--keep-days` | `DELTAPACK_KEEP_DAYS` | off | Delete closed files last written more than this many days ago (checked at start, at each new file, and hourly). |
| `--on-rotate` | `DELTAPACK_ON_ROTATE` | off | Run this with `sh -c` once a file is closed, its path as `$1`: `'aws s3 mv "$1" s3://bucket/deltapack/'`. It should move or delete the file. One runs at a time, in order; wrap a slow one in `timeout`. Retention keeps a file until its command succeeds; files left from an earlier run, or whose command failed, get it again at start. |
| `--tenant-header` | `DELTAPACK_TENANT_HEADER` | off | Record each request in the directory of the tenant this header names (`acme/` in the record directory; `_none` when absent, `_invalid` for a name with anything but lowercase letters, digits, `.`, `_`, `-`, one starting with `.` or `_`, or a header given twice), each with its own files, lock, retention and `--on-rotate`. Each tenant holds two file descriptors and up to two threads, and `--keep-bytes` applies to each. Set it at a gateway that authenticates the tenant. |
| `--max-tenants` | `DELTAPACK_MAX_TENANTS` | 256 | Tenants given a directory of their own; any more share `_other` (with `--key-dir`, any more are not recorded). |
| `--key-file` | `DELTAPACK_KEY_FILE` | off | Seal every record with this key, a file of 64 hex digits (`openssl rand -hex 32`): bodies are unreadable without it (`deltapack log --key-file … show`). Each record's meta (time, method, path, trace ids) stays readable. |
| `--key-dir` | `DELTAPACK_KEY_DIR` | off | With `--tenant-header`: seal each tenant's records with its own key, `DIR/<tenant>.key`. Delete a tenant's key and its records are unreadable everywhere, copies included (the running collector keeps the key it read until it restarts). A tenant without a key, or one past `--max-tenants`, is not recorded: refused with 503 when there is no `--forward`, counted in `deltapack_unrecorded_total`. |
| `--read-listen` | `DELTAPACK_READ_LISTEN` | off | Serve `GET /v1/traces/{trace id}`: the trace's spans and log records as JSON lines, prompts whole (`?since=2h`; `?tenant=` with `--tenant-header`). Off a loopback address it needs `--read-token-file`. |
| `--read-token-file` | `DELTAPACK_READ_TOKEN_FILE` | off | A file holding the token a reader must send as `Authorization: Bearer …`. |
| `--max-body` | `DELTAPACK_MAX_BODY` | 64 MiB | The largest body stored, after decoding; larger ones are answered 413. |
| `--forward-max-body` | `DELTAPACK_FORWARD_MAX_BODY` | off | Split an OTLP export larger than this (decoded) into exports that fit before forwarding it: by resource, then scope, then span, each part keeping its resource and scope. For backends with a body limit (New Relic 1 MB, Datadog 15 MiB). The record holds the whole export. Parts go in order; if one is refused after others were taken, the exporter's retry sends those again. |
| `--metrics` | `DELTAPACK_METRICS` | off | |

**`deltapack client`**: for tools you cannot change. They post plain requests to it, and it sends
deltas on.

| Flag | Env | Default | |
|---|---|---|---|
| `--upstream` | `DELTAPACK_UPSTREAM` | (required) | The `deltapack server` to send to. |
| `--listen` | `DELTAPACK_LISTEN` | `127.0.0.1:8787` | |
| `--bases` | `DELTAPACK_BASES` | 8 | Confirmed bases remembered: about one per conversation in flight. |
| `--max-body` | `DELTAPACK_MAX_BODY` | 64 MiB | |
| `--metrics` | `DELTAPACK_METRICS` | off | |

### Metrics

| Metric | |
|---|---|
| `deltapack_server_deltas_total`, `deltapack_server_delta_bytes_total`, `deltapack_server_rebuilt_bytes_total` | Deltas received, their bytes on the wire, and the bytes they rebuilt to. |
| `deltapack_server_kept_total`, `deltapack_server_store_bytes` | Bodies kept, and memory held now. |
| `deltapack_server_refused_total` | Deltas refused (unknown base, corrupt, too large). The client resent each in full. |
| `deltapack_client_requests_total`, `deltapack_client_deltas_total`, `deltapack_client_resent_total` | Requests, how many went as deltas, and how many were resent in full. |
| `deltapack_client_body_bytes_total`, `deltapack_client_wire_bytes_total` | Request bytes, and what was sent for them. Their ratio is your saving. |
| `deltapack_recorded_total`, `deltapack_recorded_body_bytes_total`, `deltapack_recorded_file_bytes_total` | Records stored (`--record-dir`, `collect`), their bytes, and the bytes of the files holding them. Their ratio is the storage saving. |
| `deltapack_record_failures_total` | Records that could not be written (disk full, I/O error). The request was still forwarded; the next record goes to a new file. |
| `deltapack_rotate_command_failures_total` | `--on-rotate` commands that exited non-zero or could not start. The file stays in the directory, kept from retention, and gets the command again at the next start. |

## FAQ

**Can I redact prompts before they are stored?** Not inside Deltapack: storing the exact request bytes is what makes replay lossless. Redact upstream where the spans are emitted (most OTel instrumentations expose a capture hook), or restrict access to the `.dpk` files just as you would for raw request logs.

**Can the files be encrypted at rest?** Yes. Pass `--key-file` to seal every record's body with ChaCha20-Poly1305 ([SPEC.md](SPEC.md#sealed-files-versions-2-and-4)), or `--key-dir` to give each tenant its own key so deleting a tenant's key renders their records unreadable everywhere (including backups). Read sealed files with `deltapack log --key-file KEY …` or `deltapack.Reader(path, key=…)`. Record metadata remains unencrypted for indexing.

**My observability backend already compresses data. Why add Deltapack?** Column stores and general-purpose compressors only see one block at a time, so previous turns of a prompt usually sit in a different block. In our end-to-end benchmark above, Langfuse stored 31.6 MiB in ClickHouse (`ZSTD(3)`) plus 356 MB of raw events in S3 for the exact same traces Deltapack kept in 3.26 MB. Keep your backend for search and dashboards, and use Deltapack for the full prompt archive.

**Can one collector serve multiple tenants?** Yes. Pass `--tenant-header x-tenant` to isolate each tenant into its own subdirectory, with independent files, retention, and `--on-rotate` hooks. Always set this header at an authenticating gateway rather than trusting the client. Because individual records cannot be deleted from the middle of a delta chain without rewriting downstream records, per-tenant directories (and optional `--key-dir`) make tenant deletion straightforward.

**What happens if the collector goes down?** OTLP exporters retry briefly and then drop batches, meaning neither Deltapack nor the `--forward` backend receives them. If your primary backend must stay independent of Deltapack, export to it directly and send a second exporter — or an OpenTelemetry Collector tee ([docs/integrations.md](docs/integrations.md#opentelemetry-collector)) — to `deltapack collect`. If the downstream backend goes down instead, Deltapack still records each batch before forwarding (and exporter retries are recorded again).

## Status

**0.1.** The wire format (DPD1 v1 and v2) and file format (DPK1 v1–v4, all readable across versions) are stable across 0.x. The Rust library, both proxies, `collect`, Python DPK1 bindings, Go reader/writer + OTel Collector exporter, and TypeScript reader are complete and tested. Not built yet: DPD1 client bindings outside Rust, and a shared base store across multiple `deltapack server` replicas (use sticky routing; see [Deploying](docs/dpd1.md#deploying)).

## Development

[AGENTS.md](AGENTS.md) is how changes are made here: test first.

```bash
cargo test --workspace --all-features           # unit, property, integration and acceptance tests
cargo test -p deltapack-cli --test acceptance   # the proxies as processes (cli/tests/acceptance/features/)
cargo kani --lib                                # the codec's proofs (Kani 0.68)
cd fuzz && cargo +nightly fuzz run delta        # or roundtrip
cargo mutants                                   # every mutant must be caught (.cargo/mutants.toml)
```

| Layer | What it checks |
|---|---|
| Unit and property tests (`src/*.rs`) | Wire layout, every refusal path, any base and target round-tripping, corruption never rebuilding a wrong body, the store's budget and LRU, base choice across interleaved conversations. |
| Integration (`tests/integration.rs`) | Client and server layer together, in process: what the handler receives, tenant isolation, limits. |
| Acceptance (`cli/tests/acceptance/`) | Both proxies as real processes, with a byte-counting relay between them, against a recording upstream: byte-exact forwarding, streamed responses, wire size, server restarts, API keys, plain clients, corrupt deltas. |
| Formal (`cargo kani`) | Over all inputs of bounded size: varints are canonical and round-trip; `parse` never panics and accepts only headers that fit; no header can make `apply`'s slicing go out of bounds; prefix and suffix scans are the longest and never overrun. |
| Fuzzing (`fuzz/`) | Any bytes as a delta against any base, and any base and target round-tripping, under libFuzzer. |
| Mutation (`cargo mutants`) | Every mutant in a pull request's diff must fail a test. |

CI runs all of these on pull requests ([.github/workflows/ci.yml](.github/workflows/ci.yml)),
with every mutant and longer fuzzing on demand ([nightly.yml](.github/workflows/nightly.yml), run from the
Actions tab; its schedule is commented out). A `vX.Y.Z` tag publishes the crate, the image, and
a GitHub release ([release.yml](.github/workflows/release.yml)).

## License

Apache-2.0. See [LICENSE](LICENSE).
