# P0 investigation workspace

This local-only React, TypeScript, Vite, Carbon React and Carbon AI Chat frontend uses the existing read-only Python evidence API. The default view opens the last verified continuous capture. The separate bounded replay is available under Resolution. The assistant uses a deterministic development adapter defined behind the InvestigationProvider interface.

## Local startup

From the workbench root, run this in one terminal:

```bash
python3 -B continuous/api.py
```

Then run the frontend in another terminal:

```bash
npm --prefix frontend ci --ignore-scripts
npm --prefix frontend run dev
```

Open http://127.0.0.1:5173/. Vite proxies `/api` and SSE to the local Python service. Docker is optional for browsing the archived results. Follow the Phase 2 guide in [continuous/README.md](../continuous/README.md) to produce a fresh local capture. Stop either server with Ctrl+C in its terminal.

## Verification

With the two local servers running, run:

```bash
npm --prefix frontend run build
npm --prefix frontend run test:browser
```

The browser suite uses installed Chrome. It reads the actual local Python API, tests disconnect and reconnect, and uses isolated browser interceptions for missing data and an injected newer revision. It saves desktop screenshots to [evidence/frontend](../evidence/frontend/). The zoom check uses a 720 CSS-pixel viewport rendered at twice the pixel density to exercise 200% desktop reflow.

The API provides archived observations and captured job states. The workspace can explain and navigate evidence and show verified historical validation. Sandbox execution, approvals, real downstream telemetry and a model provider are outside P0.

## Component stories

Run `npm --prefix frontend run storybook` to browse the timeline and record inspector, continuous and bounded results, missing evidence, and a selectable stale assistant context. Storybook reads the checked-in capture as story data and includes the Carbon theme and accessibility panel.

## P0.1 capture navigation

Overview prioritizes the captured discrepancy and its provenance. Pipelines shows the observed Kafka and Flink resources with a separately marked synthetic downstream dependency. Investigations shares selection across the step chart, Kafka timeline, inspector and assistant. Activity lists only events backed by the selected capture or bounded replay. The assistant panel can be resized on desktop with its separator and the left/right arrow keys.

Resolution compares the captured processing logic and preserves each full executed statement and SHA-256. Remediation selectors describe tradeoffs and prior verification. The archived 60/90 bounded result remains distinct from the 65/95 continuous result.

The browser suite captures six desktop views under evidence/frontend and covers navigation, chart and topology selection, assistant prompt rendering and evidence links, and responsive layout.

## P1 local model

Run the existing API with `WORKBENCH_OLLAMA_MODEL=qwen3:8b` to use locally installed Ollama inference. The assistant mode selector retains deterministic development mode. See [P1 architecture, costs and verification](../continuous/AI_INVESTIGATION.md).
