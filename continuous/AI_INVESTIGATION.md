# P1 evidence-grounded investigation

## Local use

The evidence API remains loopback-only. To enable genuine local inference, run Ollama with an installed local model and start the API with:

```bash
WORKBENCH_OLLAMA_MODEL=qwen3:8b python3 -B continuous/api.py
npm --prefix frontend run dev
```

Run the commands in separate terminals. The workbench discovers the configured model and offers an explicit deterministic development mode in Carbon AI Chat. Starting the API without the environment variable keeps deterministic mode. An unavailable provider produces an error and leaves mode selection available. No cloud provider is configured by this implementation.

The model connector only addresses the local Ollama endpoint and cloud-suffixed model names are excluded. No credential is required by the local model. The host has 36 GiB of unified memory. The original Q4 Llama 3 download was 4.7 GB and the Qwen3 8B download is 5.2 GB. Inference also needs runtime memory for context, activations and caches.

## Provider assessment

Illustrative hosted cost per investigation turn assumes 3,000 total input and 500 output tokens across planning and synthesis, excluding retries, hosted tool charges and caching. Hosted quality was not tested with the workbench corpus.

| Option | Tool and response support | Cost and decision |
|---|---|---|
| Local Ollama, Llama 3 8B | Completion with schema-constrained output. The installed model reports completion-only capability, so this service dispatches validated model-selected tools itself. | No per-token fee. Initial benchmark evidence is retained. Llama 3 missed multiple reading and citation checks. |
| Local Ollama, Qwen3 8B | Ollama publishes native tools support. P1 uses the common schema-constrained planning and response interface for portability. | No per-token fee. Selected for the local workbench and tested against the actual capture. |
| OpenAI GPT-5.4 mini | Function calling and structured outputs. Adjustable reasoning effort. | $0.75/$4.50 per million input/output tokens, about $0.0045 for the illustrative turn. No authorized app key or billing grant was verified. |
| Anthropic Claude Haiku 4.5 | Client tool use and structured output. Suitable as a fast hosted baseline to compare against local evidence tests. | $1/$5 per million input/output tokens, about $0.0055 for the illustrative turn. No authorized app key or billing grant was verified. |
| Google Gemini 3.8 Flash | Function calling and structured responses are available in the Gemini API. | Published November 2026 standard rates of $0.75/$3.75 per million, about $0.0041 for this turn. A free tier has separate eligibility, quotas, and data-use terms. No authorized key or tier was verified. |

Desktop ChatGPT, Claude and Codex access does not establish authorization or credit for application API use. Hosted integration requires a separately approved account, model, data-sharing scope, and budget. App credentials remain server-side.

[Ollama structured outputs](https://docs.ollama.com/capabilities/structured-outputs) · [Qwen3 8B](https://ollama.com/library/qwen3:8b) · [OpenAI model pricing](https://developers.openai.com/api/docs/models/gpt-5.4-mini) · [Anthropic pricing](https://platform.claude.com/docs/en/about-claude/pricing) · [Gemini pricing](https://ai.google.dev/gemini-api/docs/pricing) · [ChatGPT and API billing](https://help.openai.com/en/articles/9039756-managing-billing-for-chatgpt-and-the-api-platform)

## Service contract

- `GET /api/investigation/provider` returns the configured mode and model identifier. This describes configuration, and availability is tested when a turn runs.
- `POST /api/investigation` accepts the question, run ID, revision, pipeline, section, selected incident, resource and record coordinates, plus up to three prior turn summaries. It pins the capture before planning and checks it again before returning evidence. Requests for a superseded revision of the same run return 409.
- The service emits newline-delimited JSON phases for evidence retrieval and synthesis, then a validated result or error. A model plans over eight allowlisted read-only evidence tools. The service dispatches only those tools, adds clearly relevant retrievals when necessary, and synthesizes the answer through the provider’s schema-constrained completion interface.
- Supporting and conflicting evidence references must come from retrieved objects. The API writes canonical labels, facts, and UI navigation targets from the capture. The browser checks targets against the pinned capture before rendering. Model prose is shown as interpretation, and alternative hypotheses are shown as unverified.
- The read tools access captured pipeline state, Kafka records, exact Flink SQL excerpts, incident facts, continuous output, matching bounded replay, dependency metadata and limitations. They do not execute SQL, re-query brokers, alter pipelines or issue approvals.

The model receives a projected record with approved structured fields. Free-form event types stay in the evidence inspector. The API enforces the synthetic-impact disclosure for requests for measured production impact. It has no access to shell tools, credentials or arbitrary network targets. Cancellation aborts the browser request and prevents late results from rendering. A model call already executing can continue until it finishes or reaches the server HTTP timeout. Reference validation guarantees that cited evidence exists and links to the correct snapshot. It does not establish every inference in model-authored prose.

## Verification commands

```bash
python3 -B continuous/test_investigation.py
WORKBENCH_OLLAMA_MODEL=qwen3:8b python3 -B continuous/evaluate_investigation.py
WORKBENCH_SCREENSHOT_DIR=/tmp/confluent-p1-regression npm --prefix frontend run test:browser
npm --prefix frontend run test:model-browser
```

The genuine model evaluation records model responses, evidence links, assertions and elapsed time. The injection case uses an in-memory copy of the record with an injected payload string and real inference. The deterministic service tests use scripted responses for schema, stale-revision and scope checks. The browser model test uses real local inference, then intercepts one request to verify provider-failure messaging and fallback selection.
