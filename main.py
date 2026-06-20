import asyncio
import json
import sys
import time
import uuid
from pathlib import Path
from typing import Any

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import StreamingResponse
from fastapi.templating import Jinja2Templates

app = FastAPI()
if getattr(sys, "frozen", False):
    templates_dir = Path(sys._MEIPASS) / "templates"  # type: ignore[attr-defined]
else:
    templates_dir = Path(__file__).parent / "templates"
templates = Jinja2Templates(directory=str(templates_dir))

sessions: dict[str, asyncio.Queue] = {}


def coerce_value(param_name: str, raw: Any) -> Any:
    if param_name in ("temperature", "top_p", "presence_penalty", "frequency_penalty"):
        return float(raw)
    if param_name == "max_tokens":
        return int(raw)
    if param_name in ("stream", "thinking", "enable_thinking"):
        if isinstance(raw, bool):
            return raw
        return str(raw).lower() == "true"
    if param_name == "response_format":
        if isinstance(raw, str):
            return json.loads(raw)
        return raw
    if param_name in ("user", "reasoning_effort"):
        return str(raw)
    return raw


def build_request_body(config: dict, extra_params: dict[str, Any]) -> dict:
    body: dict[str, Any] = {"model": config["model"], "messages": []}
    if config.get("system_prompt", "").strip():
        body["messages"].append({"role": "system", "content": config["system_prompt"].strip()})
    body["messages"].append({"role": "user", "content": config["user_message"]})
    for key, value in extra_params.items():
        body[key] = value
    return body


async def session_send(session_id: str, event: dict) -> None:
    q = sessions.get(session_id)
    if q:
        await q.put(event)


def _extract_text(resp_body: Any) -> str:
    try:
        return resp_body["choices"][0]["message"]["content"]
    except (KeyError, IndexError, TypeError):
        return ""


def _is_localhost(url: str) -> bool:
    from urllib.parse import urlparse
    host = urlparse(url).hostname or ""
    return host in ("localhost", "127.0.0.1", "::1") or host.startswith("192.168.") or host.startswith("10.")


async def _http_request(config: dict, request_body: dict) -> tuple[int, Any, str | None]:
    headers = {"Authorization": f"Bearer {config['api_key']}", "Content-Type": "application/json"}
    timeout = httpx.Timeout(60.0, connect=10.0)
    client_kwargs: dict[str, Any] = {"timeout": timeout}
    if _is_localhost(config["base_url"]):
        client_kwargs["proxy"] = None
    try:
        async with httpx.AsyncClient(**client_kwargs) as client:
            resp = await client.post(config["base_url"], json=request_body, headers=headers)
            try:
                body = resp.json()
            except Exception:
                body = resp.text
            error = None if resp.is_success else f"HTTP {resp.status_code}"
            return resp.status_code, body, error
    except httpx.TimeoutException:
        return 0, None, "Request timed out"
    except httpx.ConnectError as e:
        return 0, None, f"Connection failed: {e}"
    except Exception as e:
        return 0, None, str(e)


async def run_baseline(session_id: str, config: dict) -> None:
    request_body = build_request_body(config, {})
    status_code, resp_body, error_msg = await _http_request(config, request_body)
    await session_send(session_id, {
        "type": "baseline",
        "parameter": "__baseline__",
        "value": None,
        "status_code": status_code,
        "request": request_body,
        "response_json": resp_body,
        "response_text": _extract_text(resp_body) if resp_body else "",
        "error": error_msg,
    })


async def run_non_streaming(session_id: str, config: dict, request_body: dict,
                            param_name: str, param_value: Any) -> None:
    await session_send(session_id, {
        "type": "test_start",
        "parameter": param_name,
        "value": _serializable(param_value),
        "request": request_body,
    })
    status_code, resp_body, error_msg = await _http_request(config, request_body)
    await session_send(session_id, {
        "type": "test_done",
        "parameter": param_name,
        "value": _serializable(param_value),
        "status_code": status_code,
        "request": request_body,
        "response_json": resp_body,
        "response_text": _extract_text(resp_body) if resp_body else "",
        "error": error_msg,
    })


async def run_streaming(session_id: str, config: dict, request_body: dict,
                        param_name: str, param_value: Any) -> None:
    headers = {"Authorization": f"Bearer {config['api_key']}", "Content-Type": "application/json"}
    timeout = httpx.Timeout(120.0, connect=15.0)
    full_text = ""
    reasoning_text = ""
    raw_events: list[str] = []
    status_code = 0
    error_msg = None

    await session_send(session_id, {
        "type": "test_start",
        "parameter": param_name,
        "value": _serializable(param_value),
        "request": request_body,
    })

    client_kwargs: dict[str, Any] = {"timeout": timeout}
    if _is_localhost(config["base_url"]):
        client_kwargs["proxy"] = None
    try:
        async with httpx.AsyncClient(**client_kwargs) as client:
            async with client.stream("POST", config["base_url"], json=request_body, headers=headers) as resp:
                status_code = resp.status_code
                if not resp.is_success:
                    body = await resp.aread()
                    raw_events.append(body.decode(errors="replace"))
                    error_msg = f"HTTP {status_code}"
                else:
                    async for line in resp.aiter_lines():
                        raw_events.append(line)
                        if not line.startswith("data: "):
                            continue
                        data_str = line[6:].strip()
                        if data_str == "[DONE]":
                            break
                        try:
                            chunk = json.loads(data_str)
                        except json.JSONDecodeError:
                            continue
                        choices = chunk.get("choices", [])
                        if choices:
                            delta = choices[0].get("delta", {})
                            content = delta.get("content", "")
                            reasoning = delta.get("reasoning_content", "")
                            if reasoning:
                                reasoning_text += reasoning
                                await session_send(session_id, {
                                    "type": "chunk",
                                    "parameter": param_name,
                                    "content": reasoning,
                                    "chunk_type": "reasoning",
                                })
                            if content:
                                full_text += content
                                await session_send(session_id, {
                                    "type": "chunk",
                                    "parameter": param_name,
                                    "content": content,
                                    "chunk_type": "content",
                                })
    except httpx.TimeoutException:
        error_msg = "Request timed out"
    except httpx.ConnectError as e:
        error_msg = f"Connection failed: {e}"
    except Exception as e:
        error_msg = str(e)

    await session_send(session_id, {
        "type": "test_done",
        "parameter": param_name,
        "value": _serializable(param_value),
        "status_code": status_code,
        "request": request_body,
        "response_json": "\n".join(raw_events),
        "response_text": full_text,
        "reasoning_text": reasoning_text,
        "error": error_msg,
    })


def _serializable(v: Any) -> Any:
    if isinstance(v, dict):
        return {k: _serializable(v2) for k, v2 in v.items()}
    if isinstance(v, (list, tuple)):
        return [_serializable(x) for x in v]
    if isinstance(v, bool):
        return v
    if isinstance(v, (int, float)):
        return v
    return str(v)


async def run_tests(session_id: str, config: dict) -> None:
    try:
        # Run baseline first (quick, no streaming)
        await run_baseline(session_id, config)

        mode = config.get("mode", "individual")
        params_config = config.get("parameters", {})

        enabled: dict[str, Any] = {}
        for name, pc in params_config.items():
            if pc.get("enabled"):
                enabled[name] = coerce_value(name, pc["value"])

        if not enabled:
            await session_send(session_id, {"type": "error", "parameter": "__system__",
                                            "message": "No parameters enabled"})
            return

        if mode == "individual":
            for param_name, param_value in enabled.items():
                request_body = build_request_body(config, {param_name: param_value})
                if param_name == "stream" and param_value is True:
                    await run_streaming(session_id, config, request_body, param_name, param_value)
                else:
                    await run_non_streaming(session_id, config, request_body, param_name, param_value)
        else:
            request_body = build_request_body(config, enabled)
            param_summary = ", ".join(f"{k}={v}" for k, v in enabled.items())
            if enabled.get("stream") is True:
                await run_streaming(session_id, config, request_body, param_summary, dict(enabled))
            else:
                await run_non_streaming(session_id, config, request_body, param_summary, dict(enabled))
    except Exception as e:
        await session_send(session_id, {"type": "error", "parameter": "__system__", "message": str(e)})
    finally:
        await session_send(session_id, {"type": "done"})


# ═══════════════════════════════════════════════════════════════════
# Mock API for self-testing (so you can verify without a real API)
# ═══════════════════════════════════════════════════════════════════

MOCK_DELAYS = {"none": 0, "fast": 0.3, "normal": 1.0, "slow": 3.0}


@app.post("/mock/v1/chat/completions")
async def mock_chat(request: Request):
    body = await request.json()
    stream = body.get("stream", False)
    model = body.get("model", "mock")
    delay_key = body.get("user", "fast")
    delay = MOCK_DELAYS.get(delay_key, 0.3)

    messages = body.get("messages", [])
    user_msg = ""
    for m in messages:
        if m.get("role") == "user":
            user_msg = m.get("content", "")
            break

    # Build a response that echoes which params were received
    param_info = []
    for key in ["temperature", "top_p", "max_tokens", "presence_penalty",
                "frequency_penalty", "stream", "response_format", "user",
                "thinking", "enable_thinking", "reasoning_effort"]:
        if key in body:
            val = body[key]
            param_info.append(f"- `{key}` = `{json.dumps(val)}`")

    if stream:
        async def mock_stream():
            await asyncio.sleep(delay)
            # First chunk
            yield "data: " + json.dumps({
                "id": f"mock-{uuid.uuid4().hex[:8]}",
                "object": "chat.completion.chunk",
                "created": int(time.time()),
                "model": model,
                "choices": [{"index": 0, "delta": {"role": "assistant"}, "finish_reason": None}],
            }) + "\n\n"

            chunks = [
                f"Hello! I'm a mock response from model `{model}`.\n\n",
                f"Your message was: _{user_msg}_\n\n",
                "**Parameters received:**\n" + "\n".join(param_info) + "\n\n",
                "_Streaming is working correctly._ ",
            ]
            for chunk_text in chunks:
                await asyncio.sleep(0.15)
                yield "data: " + json.dumps({
                    "id": f"mock-{uuid.uuid4().hex[:8]}",
                    "object": "chat.completion.chunk",
                    "created": int(time.time()),
                    "model": model,
                    "choices": [{"index": 0, "delta": {"content": chunk_text}, "finish_reason": None}],
                }) + "\n\n"

            # Final chunk
            yield "data: " + json.dumps({
                "id": f"mock-{uuid.uuid4().hex[:8]}",
                "object": "chat.completion.chunk",
                "created": int(time.time()),
                "model": model,
                "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
            }) + "\n\n"
            yield "data: [DONE]\n\n"

        return StreamingResponse(mock_stream(), media_type="text/event-stream",
                                 headers={"Cache-Control": "no-cache"})
    else:
        await asyncio.sleep(delay)
        content = (
            f"Hello! I'm a mock non-streaming response.\n\n"
            f"Your message: {user_msg}\n\n"
            f"**Parameters received:**\n" + "\n".join(param_info)
        )
        return {
            "id": f"mock-{uuid.uuid4().hex[:8]}",
            "object": "chat.completion",
            "created": int(time.time()),
            "model": model,
            "choices": [{
                "index": 0,
                "message": {"role": "assistant", "content": content},
                "finish_reason": "stop",
            }],
        }


# ═══════════════════════════════════════════════════════════════════
# Routes
# ═══════════════════════════════════════════════════════════════════

@app.get("/")
def index(request: Request):
    return templates.TemplateResponse(request, "index.html")


@app.post("/api/test/start")
async def start_test(request: Request):
    config = await request.json()
    session_id = uuid.uuid4().hex[:12]
    queue: asyncio.Queue = asyncio.Queue()
    sessions[session_id] = queue
    # Start tests in background — events will be buffered in the queue
    # until the frontend connects and starts draining it
    asyncio.create_task(run_tests(session_id, config))
    return {"session_id": session_id}


@app.get("/api/test/{session_id}/events")
async def stream_events(session_id: str):
    # Reuse the queue created by start_test (do NOT create a new one)
    queue = sessions.get(session_id)
    if queue is None:
        # Frontend connected before start_test? Unlikely but handle gracefully
        queue = asyncio.Queue()
        sessions[session_id] = queue

    async def event_generator():
        try:
            while True:
                event = await queue.get()
                yield f"data: {json.dumps(event, ensure_ascii=False)}\n\n"
                if event["type"] in ("done",):
                    break
        except asyncio.CancelledError:
            pass
        finally:
            sessions.pop(session_id, None)

    return StreamingResponse(event_generator(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
