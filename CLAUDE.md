# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project overview

A two-file web tool for testing which parameters an OpenAI-compatible API proxy supports. Users fill in credentials, select parameters, and see request/response dumps with a chat-style UI for streaming output. Human judgment decides if a parameter is supported — the tool just records and displays.

## Architecture

```
browser (EventSource SSE)  ←→  FastAPI backend  ←→  target API (httpx)
         ↑                           ↑
    index.html                   main.py
```

**Backend (`main.py`):** FastAPI app. Three routes — `GET /` serves the page, `POST /api/test/start` creates a session and fires off background tests, `GET /api/test/{id}/events` streams results back via SSE. The test runner sends a baseline request (no params), then one request per enabled parameter (individual mode) or one combined request.

**Frontend (`templates/index.html`):** Single HTML file with all CSS/JS inline. Zero external dependencies. Left sidebar for config, right side for chat-bubble output with per-parameter tabs. Communicates with backend exclusively through EventSource (SSE). Includes a lightweight inline Markdown renderer — no `marked.js` CDN.

**Session/SSE queue (`sessions: dict[str, asyncio.Queue]`):** A session starts when the frontend calls `/api/test/start`. That endpoint creates an `asyncio.Queue`, stores it in the global `sessions` dict, then fires `asyncio.create_task(run_tests(...))`. The background task pushes events into the queue. When the frontend opens `/api/test/{id}/events`, it REUSES the same queue — it does NOT create a new one. Both endpoints share one queue per session, so no events are lost.

## SSE event protocol

Events pushed via the queue (one JSON object per `data:` line):

| Event type | When | Key fields |
|---|---|---|
| `baseline` | After no-param request completes | `request`, `response_json`, `response_text`, `error` |
| `test_start` | Before a parameter's request is sent | `parameter`, `value`, `request` |
| `chunk` | Streaming: each token from the target API | `parameter`, `content`, `chunk_type` (`"content"` or `"reasoning"`) |
| `test_done` | After a parameter's request completes | `parameter`, `response_json`, `response_text`, `error` |
| `done` | All tests finished | — |
| `error` | Fatal error in the test runner | `parameter`, `message` |

## Running

```bash
# One-time setup
pip install fastapi uvicorn jinja2 httpx

# Start (uses Python 3.12 from Windows AppData)
/c/Users/hodwa/AppData/Local/Programs/Python/Python312/python main.py
# → http://localhost:8000
```

The page comes pre-filled with the built-in mock API (`http://localhost:8000/mock/v1/chat/completions`). Stream is enabled by default. Click "Run Tests" to see a demo.

## Built-in mock API

`POST /mock/v1/chat/completions` — mimics an OpenAI-compatible endpoint. Echoes back every parameter it received in the response text so you can verify parameter forwarding. Supports both streaming (SSE chunks with configurable delay) and non-streaming. Delay controlled via the `user` field: `"fast"` (0.3s, default), `"normal"` (1s), `"slow"` (3s), `"none"` (0s).

## Proxy behavior

`_is_localhost(url)` checks whether the target URL points to localhost/127.0.0.1/private IPs. For localhost, `httpx.AsyncClient` gets `proxy=None` to bypass the system proxy. For external URLs, httpx reads `HTTP_PROXY`/`HTTPS_PROXY` env vars normally.

## Key constraints

- No test framework, no build step, no lint config. It's two flat files.
- DO NOT add external CDN dependencies to the frontend — the page must work offline.
- The `sessions` queue must never be overwritten; `stream_events` reuses the queue from `start_test`.
- Stream toggle checkbox is handled via `checkedAttr` in the JS template string — `stream` is the only param defaulted to `checked`.
