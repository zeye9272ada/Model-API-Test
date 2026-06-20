# API Parameter Tester

A web-based tool for testing which parameters an OpenAI-compatible API proxy supports. Select parameters, send requests, and inspect the raw request/response JSON to determine support.

Supports 11 parameters: `temperature`, `top_p`, `max_tokens`, `stream`, `presence_penalty`, `frequency_penalty`, `response_format` (json_object), `user`, `thinking`, `enable_thinking`, `reasoning_effort`.

## Quick Start

### Option 1: Python

```bash
pip install fastapi uvicorn jinja2 httpx
python main.py
# Open http://localhost:8000
```

### Option 2: Standalone EXE (Windows)

Download `apitester.exe` from [Releases](../../releases), double-click to run. Opens on `http://localhost:8000`. No Python required.

## Features

- **Individual mode** — one request per enabled parameter to isolate which ones the target accepts
- **Combined mode** — all enabled parameters in a single request
- **Baseline comparison** — always runs a no-parameter request first as a control
- **Real-time streaming display** — SSE tokens rendered in a chat bubble as they arrive
- **Raw JSON panel** — expandable section showing complete request/response for each test
- **Built-in mock API** — demo the tool without a real endpoint at `/mock/v1/chat/completions`

## How It Works

```
Browser (SSE)  ←→  FastAPI backend  ←→  Target API
                       ↑
              POST /api/test/start
              GET  /api/test/{id}/events
```

1. Fill in the target API URL, key, and model name on the left sidebar
2. Toggle parameters on/off and set their test values
3. Click **Run Tests** — the backend sends a baseline request, then one per enabled parameter
4. Results stream in via SSE: each parameter gets its own tab with a chat view and raw JSON

The tool does **not** decide if a parameter is supported — it shows you the evidence and you judge.

## Project Structure

```
├── main.py              # FastAPI app: routes, SSE session manager, test engine, built-in mock API
├── templates/
│   └── index.html       # Frontend: config panel, chat UI, parameter grid, EventSource client
├── LICENSE
└── README.md
```

Zero external frontend dependencies — the HTML file contains all CSS and JS inline.

## Built-in Mock API

`POST /mock/v1/chat/completions` — echoes received parameters in the response so you can verify the tool works. Supports streaming (SSE chunks) and non-streaming. Pre-filled as the default target URL.

## License

MIT
