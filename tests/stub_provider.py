"""Reusable loopback fake HTTP provider for v4.1 execution and fault-injection tests."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable
from decimal import Decimal
from typing import Any

import httpx

from meridian.execution.spending_gateway import (
    OperationRequest,
    ProviderResponse,
    ProviderUsage,
    cache_write_reservation_multiplier,
    prepare_request_payload,
)

OnRequestHook = Callable[[dict[str, Any]], Awaitable[None]]


class StubHttpServer:
    """Minimal asyncio HTTP/1.1 loopback server on ``127.0.0.1:<ephemeral_port>``."""

    def __init__(
        self,
        *,
        on_request: OnRequestHook | None = None,
        status_code: int = 200,
        usage: dict[str, Any] | None = None,
        provider_status: str = "completed",
        disconnect_stream: bool = False,
    ) -> None:
        self.on_request = on_request
        self.status_code = status_code
        self.usage = usage or {"prompt_tokens": 100, "completion_tokens": 50}
        self.provider_status = provider_status
        self.disconnect_stream = disconnect_stream
        self.request_count = 0
        self.last_payload: dict[str, Any] | None = None
        self._server: asyncio.AbstractServer | None = None
        self.port = 0

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}/v1/chat/completions"

    async def __aenter__(self) -> StubHttpServer:
        self._server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        sock = self._server.sockets[0]
        self.port = int(sock.getsockname()[1])
        return self

    async def __aexit__(self, *_: object) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            header_bytes = await reader.readuntil(b"\r\n\r\n")
            header_text = header_bytes.decode("latin-1")
            content_length = 0
            for line in header_text.split("\r\n")[1:]:
                if line.lower().startswith("content-length:"):
                    content_length = int(line.split(":", 1)[1].strip())
            body_bytes = await reader.readexactly(content_length) if content_length else b"{}"
            payload = json.loads(body_bytes.decode("utf-8"))
            self.request_count += 1
            self.last_payload = payload
            if self.on_request is not None:
                await self.on_request(payload)
            if self.disconnect_stream:
                writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\r\n")
                writer.write(b'data: {"choices":[{"delta":{"content":"hi"}}]}\n\n')
                await writer.drain()
                writer.close()
                await writer.wait_closed()
                return
            resp_obj = {
                "id": f"req-{self.request_count}",
                "status": self.provider_status,
                "model": payload.get("model", "stub-model"),
                "choices": [{"message": {"role": "assistant", "content": "stub ok"}}],
                "usage": self.usage,
            }
            resp_body = json.dumps(resp_obj).encode("utf-8")
            reason = "OK" if self.status_code == 200 else "ERROR"
            writer.write(
                f"HTTP/1.1 {self.status_code} {reason}\r\n"
                "Content-Type: application/json\r\n"
                f"Content-Length: {len(resp_body)}\r\n"
                "Connection: close\r\n\r\n".encode("latin-1")
                + resp_body
            )
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()


class StubProviderAdapter:
    """Single-attempt adapter speaking to ``StubHttpServer`` with ``max_retries=0``."""

    def __init__(
        self,
        server: StubHttpServer,
        *,
        adapter_name: str = "fake",
        price_per_token: Decimal = Decimal("0.001"),
        strictly_pinned_5m: bool = False,
    ) -> None:
        self.adapter_name = adapter_name
        self._server = server
        self._price_per_token = price_per_token
        self._strictly_pinned_5m = strictly_pinned_5m

    async def send(
        self,
        request: OperationRequest,
        *,
        stream: bool = False,
        on_chunk: Callable[[dict[str, Any]], Awaitable[None]] | None = None,
    ) -> ProviderResponse:
        payload = prepare_request_payload(
            {"model": request.model, "messages": [{"role": "user", "content": "ping"}]},
            max_output_tokens=request.max_output_tokens,
            stream=stream,
        )
        transport = httpx.AsyncHTTPTransport(retries=0)
        async with httpx.AsyncClient(transport=transport, timeout=5.0, trust_env=False) as client:
            if stream:
                async with client.stream("POST", self._server.url, json=payload) as resp:
                    chunks = [line async for line in resp.aiter_lines() if line.startswith("data:")]
                return ProviderResponse(
                    usage=ProviderUsage(
                        input_tokens=None,
                        output_tokens=None,
                        stream_usage_complete=False,
                        provider_status="incomplete",
                    ),
                    body={"chunks": chunks},
                    http_status=resp.status_code,
                    latency_ms=1,
                )
            resp = await client.post(self._server.url, json=payload)
            data = resp.json()
            usage_map = data.get("usage") or {}
            return ProviderResponse(
                usage=ProviderUsage(
                    input_tokens=usage_map.get("prompt_tokens"),
                    output_tokens=usage_map.get("completion_tokens"),
                    provider_request_id=data.get("id"),
                    provider_status=data.get("status"),
                    stream_usage_complete=True,
                ),
                body=data,
                http_status=resp.status_code,
                latency_ms=1,
            )

    def compute_max_usd(self, request: OperationRequest) -> Decimal:
        mult = cache_write_reservation_multiplier(
            request.cache_ttl, strictly_pinned_5m=self._strictly_pinned_5m
        )
        return request.max_usd * mult

    def compute_actual_usd(self, usage: ProviderUsage, pricing_version: str) -> Decimal:
        tokens = (usage.input_tokens or 0) + (usage.output_tokens or 0)
        return Decimal(tokens) * self._price_per_token
