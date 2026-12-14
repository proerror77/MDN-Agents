from __future__ import annotations

import http.client
import json
import time
import urllib.parse
from dataclasses import dataclass
from typing import Any, Callable, Iterator

from .errors import MdnAgentError, MdnValidationError


@dataclass(frozen=True)
class SseFrame:
    event: str
    data: str
    event_id: str | None = None
    retry_ms: int | None = None


def parse_sse_lines(lines: Iterator[str]) -> Iterator[SseFrame]:
    """Parses SSE text lines into discrete frames."""
    event = "message"
    event_id: str | None = None
    retry_ms: int | None = None
    data_lines: list[str] = []

    def flush() -> SseFrame | None:
        nonlocal event, event_id, retry_ms, data_lines
        if not data_lines and event_id is None and event == "message":
            return None
        frame = SseFrame(
            event=event,
            data="\n".join(data_lines),
            event_id=event_id,
            retry_ms=retry_ms,
        )
        event = "message"
        event_id = None
        retry_ms = None
        data_lines = []
        return frame

    for raw_line in lines:
        line = raw_line.rstrip("\r\n")
        if line == "":
            frame = flush()
            if frame and frame.data:
                yield frame
            continue
        if line.startswith(":"):
            continue
        if ":" in line:
            field_name, raw_val = line.split(":", 1)
            if raw_val.startswith(" "):
                raw_val = raw_val[1:]
        else:
            field_name, raw_val = line, ""

        if field_name == "event":
            event = raw_val or "message"
        elif field_name == "id":
            if "\x00" not in raw_val:
                event_id = raw_val
        elif field_name == "data":
            data_lines.append(raw_val)
        elif field_name == "retry":
            try:
                parsed = int(raw_val)
                if parsed >= 0:
                    retry_ms = parsed
            except ValueError:
                pass

    trailing = flush()
    if trailing and trailing.data:
        yield trailing


def stream_sse_session_events(
    *,
    base_url: str,
    session_id: str,
    headers_factory: Callable[[dict[str, str]], dict[str, str]],
    after_seq: int | None = None,
    last_event_id: str | None = None,
    reconnect: bool = True,
    max_reconnects: int = 5,
    reconnect_delay_sec: float = 0.05,
    timeout_sec: float = 30.0,
    stop_when: Callable[[dict[str, Any]], bool] | None = None,
) -> Iterator[dict[str, Any]]:
    """
    Streams durable SessionEvent objects from `GET /api/sessions/{id}/stream`
    using stdlib `http.client`, with automatic reconnect via `?after_seq=` and
    `Last-Event-ID` plus monotonic sequence deduplication.
    """
    trimmed_session_id = session_id.strip() if isinstance(session_id, str) else ""
    if not trimmed_session_id or trimmed_session_id in (".", ".."):
        raise MdnValidationError(f"Invalid session_id path segment '{session_id}'")
    cursor_seq = after_seq
    current_last_id = (
        last_event_id if last_event_id is not None else (str(after_seq) if after_seq is not None else None)
    )
    attempts = 0
    base_delay = reconnect_delay_sec
    delay = base_delay
    parsed_base = urllib.parse.urlparse(base_url)

    while True:
        query_params: dict[str, str] = {}
        if cursor_seq is not None:
            query_params["after_seq"] = str(cursor_seq)
        base_path = parsed_base.path.rstrip("/")
        path = f"{base_path}/api/sessions/{urllib.parse.quote(session_id, safe='')}/stream"
        if query_params:
            path = f"{path}?{urllib.parse.urlencode(query_params)}"

        extra_headers: dict[str, str] = {
            "Accept": "text/event-stream",
            "Cache-Control": "no-cache",
        }
        if current_last_id is not None:
            extra_headers["Last-Event-ID"] = current_last_id
        headers = headers_factory(extra_headers)

        conn: http.client.HTTPConnection | None = None
        try:
            if parsed_base.scheme == "https":
                conn = http.client.HTTPSConnection(
                    parsed_base.hostname or "127.0.0.1",
                    parsed_base.port or 443,
                    timeout=timeout_sec,
                )
            else:
                conn = http.client.HTTPConnection(
                    parsed_base.hostname or "127.0.0.1",
                    parsed_base.port or 80,
                    timeout=timeout_sec,
                )
            conn.request("GET", path, headers=headers)
            resp = conn.getresponse()

            if resp.status >= 300:
                raw_err = resp.read().decode("utf-8", errors="replace")
                retryable = resp.status >= 500 or resp.status == 429
                if reconnect and retryable and attempts < max_reconnects:
                    attempts += 1
                    time.sleep(delay)
                    delay = min(delay * 2, 5.0)
                    continue
                raise MdnAgentError(
                    f"SSE stream failed with HTTP {resp.status}: {raw_err}",
                    status=resp.status,
                    code=f"HTTP_{resp.status}",
                    body=raw_err,
                    retryable=retryable,
                )

            def _line_iter() -> Iterator[str]:
                while True:
                    raw = resp.readline()
                    if not raw:
                        break
                    yield raw.decode("utf-8", errors="replace")

            for frame in parse_sse_lines(_line_iter()):
                if frame.retry_ms is not None:
                    base_delay = frame.retry_ms / 1000.0
                    delay = base_delay
                if frame.event_id is not None:
                    current_last_id = frame.event_id
                try:
                    ev = json.loads(frame.data)
                except json.JSONDecodeError as exc:
                    raise MdnAgentError(
                        f"Failed to parse SSE JSON frame: {exc}",
                        code="SSE_PARSE_ERROR",
                        body=frame.data,
                        retryable=False,
                    ) from exc

                if (
                    not isinstance(ev, dict)
                    or isinstance(ev.get("seq"), bool)
                    or not isinstance(ev.get("seq"), int)
                ):
                    raise MdnAgentError(
                        "SSE frame payload missing integer 'seq'",
                        code="SSE_PARSE_ERROR",
                        body=ev,
                        retryable=False,
                    )

                seq = int(ev["seq"])
                if cursor_seq is not None and seq <= cursor_seq:
                    continue
                cursor_seq = seq
                current_last_id = str(seq)
                attempts = 0
                if frame.retry_ms is None:
                    delay = base_delay

                yield ev

                if stop_when is not None and stop_when(ev):
                    return

        except MdnAgentError:
            raise
        except (OSError, http.client.HTTPException) as exc:
            if reconnect and attempts < max_reconnects:
                attempts += 1
                time.sleep(delay)
                delay = min(delay * 2, 5.0)
                continue
            raise MdnAgentError(
                f"SSE network error: {exc}",
                code="SSE_NETWORK_ERROR",
                retryable=True,
            ) from exc
        finally:
            if conn is not None:
                try:
                    conn.close()
                except OSError:
                    pass

        if not reconnect or attempts >= max_reconnects:
            return
        attempts += 1
        time.sleep(delay)
        delay = min(delay * 2, 5.0)
