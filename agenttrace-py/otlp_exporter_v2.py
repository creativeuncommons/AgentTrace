#!/usr/bin/env python3
"""
AgentTrace v2.0 — Native OTLP/HTTP JSON Exporter (ADR-018 Decision 10 / Gate G4, R1 Hardened)
=============================================================================================
Pure Python standard library OTLP/HTTP JSON exporter for OpenTelemetry Collector:
- Emits canonical OTLP/HTTP JSON `POST /v1/logs` (`resourceLogs`) and `POST /v1/traces`
  (`resourceSpans`) with strict finite JSON serialization (`allow_nan=False`) and request
  byte bounds (`max_request_bytes`).
- Disables automatic HTTP redirects (`_NoRedirectHandler`) so credentials never leak and
  POST never downgrades to GET or bypasses destination policy.
- Strictly handles OTLP responses and `partialSuccess` (`rejectedLogRecords` / `rejectedSpans`):
  * `200..299` empty body or valid JSON with `rejected == 0` -> `EXPORTED`
  * `200..299` valid JSON with `0 < rejected < sent` -> `PARTIAL_REJECTED` (terminal; never retried)
  * `200..299` valid JSON with `rejected >= sent` -> `PERMANENTLY_REJECTED`
  * `200..299` malformed/oversized/truncated body -> `INVALID_ACK` (neither EXPORTED nor blindly retried)
  * Retryable HTTP codes strictly per OTLP spec: `{408, 429, 502, 503, 504}` (and transport error `0`)
    -> `RETRYABLE` (or `DEAD_LETTERED` once `attempt >= max_attempts`)
  * All other `3xx`/`4xx`/`5xx` (incl. `500`, `501`) -> `PERMANENTLY_REJECTED`
- Matches `zeroguard-rs/src/g4_runtime.rs::classify_otlp_response_rs` identically.

Zero third-party dependencies: 100% Python standard library.
"""

from __future__ import annotations

import ipaddress
import json
import math
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from enum import Enum
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

_ASCII_DIGITS_RE = re.compile(r"^[0-9]+$")
_CONTROL_RE = re.compile(r"[\x00-\x1f\x7f]")
_RETRYABLE_STATUSES = frozenset({408, 429, 502, 503, 504})
DEFAULT_MAX_REQUEST_BYTES = 4 * 1024 * 1024
DEFAULT_MAX_RESPONSE_BYTES = 1024 * 1024
MAX_RETRY_AFTER_MS = 60_000


class OTLPDisposition(str, Enum):
    EXPORTED = "EXPORTED"
    PARTIAL_REJECTED = "PARTIAL_REJECTED"
    PERMANENTLY_REJECTED = "PERMANENTLY_REJECTED"
    INVALID_ACK = "INVALID_ACK"
    RETRYABLE = "RETRYABLE"
    DEAD_LETTERED = "DEAD_LETTERED"


@dataclass(frozen=True)
class OTLPExportResult:
    disposition: OTLPDisposition
    http_status: int
    sent_count: int
    accepted_count: int
    rejected_count: int
    error_message: str = ""
    retry_after_ms: int = 0


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Refuses all HTTP redirects so credentials/bodies never cross origins or downgrade."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise urllib.error.HTTPError(
            req.full_url,
            int(code),
            f"OTLP redirect refused ({code})",
            headers,
            fp,
        )


def _sanitize_error(msg: Any) -> str:
    return _CONTROL_RE.sub(" ", str(msg))[:512]


def _parse_retry_after_ms(headers: Any) -> int:
    if not headers:
        return 0
    raw = headers.get("Retry-After") if hasattr(headers, "get") else None
    if not raw or not isinstance(raw, str):
        return 0
    s = raw.strip()
    if _ASCII_DIGITS_RE.fullmatch(s) and len(s) <= 18:
        return min(MAX_RETRY_AFTER_MS, int(s) * 1000)
    return 0


def _no_dup_object_pairs(pairs: List[Tuple[str, Any]]) -> Dict[str, Any]:
    d: Dict[str, Any] = {}
    for k, v in pairs:
        if k in d:
            raise ValueError(f"Duplicate JSON key: {k!r}")
        d[k] = v
    return d


def _reject_non_finite_constant(token: str) -> Any:
    raise ValueError(f"Non-finite JSON token forbidden: {token!r}")


def _parse_partial_rejected_strict(body_bytes: bytes, signal: str, *, truncated: bool = False) -> Tuple[bool, int, str]:
    """
    Returns `(valid_ack, rejected_count, error_message)`.
    Accepts strictly empty body or valid strict JSON object (no duplicate keys, no NaN/Inf).
    """
    if truncated:
        return False, 0, "OTLP response exceeded maximum byte limit"
    if not body_bytes:
        return True, 0, ""
    if not body_bytes.strip():
        return False, 0, "OTLP 2xx response was whitespace-only"
    try:
        data = json.loads(
            body_bytes.decode("utf-8"),
            object_pairs_hook=_no_dup_object_pairs,
            parse_constant=_reject_non_finite_constant,
        )
    except Exception:
        return False, 0, "OTLP 2xx response was not valid strict UTF-8 JSON"
    if type(data) is not dict:
        return False, 0, "OTLP 2xx response JSON must be an object"
    if "partialSuccess" not in data or data["partialSuccess"] is None:
        return True, 0, ""
    ps = data["partialSuccess"]
    if type(ps) is not dict:
        return False, 0, "OTLP partialSuccess must be an object"
    key = "rejectedLogRecords" if signal == "logs" else "rejectedSpans"
    if key not in ps or ps[key] is None:
        rej = 0
    else:
        raw_rej = ps[key]
        if type(raw_rej) is int and not isinstance(raw_rej, bool):
            rej = raw_rej
        elif type(raw_rej) is str and _ASCII_DIGITS_RE.fullmatch(raw_rej) and len(raw_rej) <= 18:
            rej = int(raw_rej)
        else:
            return False, 0, f"Invalid OTLP partialSuccess.{key} value"
    if rej < 0:
        return False, 0, f"Negative OTLP partialSuccess.{key} value"
    msg = _sanitize_error(ps.get("errorMessage", ""))
    return True, rej, msg


def classify_otlp_response(
    status_code: int,
    *,
    rejected_count: int = 0,
    sent_count: int = 1,
    attempt: int = 1,
    max_attempts: int = 5,
) -> OTLPDisposition:
    """
    Pure classification kernel mirrored identically in Rust `classify_otlp_response_rs`.
    Follows OpenTelemetry OTLP/HTTP retryable status codes `{408, 429, 502, 503, 504}`.
    Never blindly retries records explicitly rejected by `partialSuccess` or non-retryable codes.
    """
    if sent_count <= 0:
        return OTLPDisposition.EXPORTED
    if 200 <= status_code < 300:
        if rejected_count <= 0:
            return OTLPDisposition.EXPORTED
        if rejected_count < sent_count:
            return OTLPDisposition.PARTIAL_REJECTED
        if rejected_count == sent_count:
            return OTLPDisposition.PERMANENTLY_REJECTED
        return OTLPDisposition.INVALID_ACK
    if status_code == 0 or status_code in _RETRYABLE_STATUSES:
        return OTLPDisposition.DEAD_LETTERED if attempt >= max_attempts else OTLPDisposition.RETRYABLE
    return OTLPDisposition.PERMANENTLY_REJECTED


def _validate_otlp_base_url(base_url: str, *, allow_insecure_loopback: bool = True) -> str:
    if not isinstance(base_url, str) or _CONTROL_RE.search(base_url):
        raise ValueError("OTLP base_url must be a control-free string")
    if "?" in base_url or "#" in base_url:
        raise ValueError("OTLP base_url must not contain query or fragment delimiters")
    parsed = urllib.parse.urlsplit(base_url)
    if parsed.scheme not in ("https", "http"):
        raise ValueError(f"Unsupported OTLP URL scheme: {parsed.scheme!r}")
    host = parsed.hostname or ""
    if not host:
        raise ValueError("OTLP base_url must include a host")
    if parsed.username or parsed.password:
        raise ValueError("OTLP base_url must not contain credentials")
    if parsed.scheme == "http":
        if not allow_insecure_loopback:
            raise ValueError("Plaintext http:// OTLP endpoint forbidden when allow_insecure_loopback=False")
        try:
            ip = ipaddress.ip_address(host)
            if not ip.is_loopback:
                raise ValueError("Plaintext http:// OTLP endpoint allowed only on numeric loopback")
        except ValueError as exc:
            raise ValueError("Plaintext http:// OTLP endpoint allowed only on numeric loopback (127.0.0.1 / ::1)") from exc
    return base_url.rstrip("/")


def _to_otlp_any_value(val: Any) -> Dict[str, Any]:
    if type(val) is bool:
        return {"boolValue": val}
    if type(val) is int:
        return {"intValue": str(val)}
    if type(val) is float:
        if not math.isfinite(val):
            return {"stringValue": "non-finite"}
        return {"doubleValue": val}
    return {"stringValue": _CONTROL_RE.sub(" ", str(val))[:4096]}


def build_otlp_logs_payload(
    service_name: str,
    records: Sequence[Mapping[str, Any]],
) -> Dict[str, Any]:
    log_records: List[Dict[str, Any]] = []
    for rec in records:
        raw_ts = rec.get("occurred_at_ms")
        ts_ms = raw_ts if type(raw_ts) is int and raw_ts >= 0 else (time.time_ns() // 1_000_000)
        attrs = [
            {"key": str(k), "value": _to_otlp_any_value(v)}
            for k, v in sorted(rec.items())
            if k not in ("occurred_at_ms", "body")
        ]
        log_records.append({
            "timeUnixNano": str(ts_ms * 1_000_000),
            "severityText": _CONTROL_RE.sub(" ", str(rec.get("severity", "INFO")))[:32],
            "body": {"stringValue": _CONTROL_RE.sub(" ", str(rec.get("body", rec.get("event_type", "audit"))))[:4096]},
            "attributes": attrs,
        })
    return {
        "resourceLogs": [
            {
                "resource": {
                    "attributes": [{"key": "service.name", "value": {"stringValue": service_name}}]
                },
                "scopeLogs": [
                    {
                        "scope": {"name": "zerostack.audit.outbox", "version": "2.0.0-g4"},
                        "logRecords": log_records,
                    }
                ],
            }
        ]
    }


def build_otlp_traces_payload(
    service_name: str,
    spans: Sequence[Mapping[str, Any]],
) -> Dict[str, Any]:
    otlp_spans: List[Dict[str, Any]] = []
    for sp in spans:
        attrs = [
            {"key": str(k), "value": _to_otlp_any_value(v)}
            for k, v in sorted(sp.get("attributes", {}).items())
        ]
        start_ns = sp.get("start_ns", 0)
        end_ns = sp.get("end_ns", 0)
        if type(start_ns) is not int or start_ns < 0:
            raise ValueError("start_ns must be a non-negative int")
        if type(end_ns) is not int or end_ns < start_ns:
            raise ValueError("end_ns must be an int >= start_ns")
        otlp_spans.append({
            "traceId": str(sp["trace_id"]),
            "spanId": str(sp["span_id"]),
            "parentSpanId": str(sp.get("parent_span_id", "")),
            "name": _CONTROL_RE.sub(" ", str(sp["name"]))[:256],
            "kind": int(sp.get("kind", 1)),
            "startTimeUnixNano": str(start_ns),
            "endTimeUnixNano": str(end_ns),
            "attributes": attrs,
        })
    return {
        "resourceSpans": [
            {
                "resource": {
                    "attributes": [{"key": "service.name", "value": {"stringValue": service_name}}]
                },
                "scopeSpans": [
                    {
                        "scope": {"name": "zerostack.agenttrace", "version": "2.0.0-g4"},
                        "spans": otlp_spans,
                    }
                ],
            }
        ]
    }


class OTLPHTTPExporterV2:
    """Native stdlib OTLP/HTTP JSON exporter with strict `partialSuccess` handling & no redirects."""

    def __init__(
        self,
        base_url: str,
        *,
        service_name: str = "zerostack",
        headers_fn: Optional[Callable[[], Dict[str, str]]] = None,
        egress_adapter: Optional[Any] = None,
        max_attempts: int = 5,
        timeout_s: float = 5.0,
        allow_insecure_loopback: bool = True,
        max_request_bytes: int = DEFAULT_MAX_REQUEST_BYTES,
        max_response_bytes: int = DEFAULT_MAX_RESPONSE_BYTES,
    ):
        if type(allow_insecure_loopback) is not bool:
            raise ValueError("allow_insecure_loopback must be a strict bool")
        self.base_url = _validate_otlp_base_url(base_url, allow_insecure_loopback=allow_insecure_loopback)
        self.service_name = str(service_name)
        self.headers_fn = headers_fn
        self.egress_adapter = egress_adapter
        self.max_attempts = max(1, int(max_attempts))
        self.timeout_s = float(timeout_s)
        self.max_request_bytes = max(1024, int(max_request_bytes))
        self.max_response_bytes = max(1024, int(max_response_bytes))

    def _post_json(self, path: str, payload: Dict[str, Any], *, signal: str, sent_count: int, attempt: int) -> OTLPExportResult:
        url = f"{self.base_url}{path}"
        try:
            body = json.dumps(payload, separators=(",", ":"), allow_nan=False).encode("utf-8")
            if len(body) > self.max_request_bytes:
                return OTLPExportResult(
                    disposition=OTLPDisposition.PERMANENTLY_REJECTED,
                    http_status=0,
                    sent_count=sent_count,
                    accepted_count=0,
                    rejected_count=sent_count,
                    error_message="OTLP request exceeds max_request_bytes",
                )
        except Exception as exc:
            return OTLPExportResult(
                disposition=OTLPDisposition.PERMANENTLY_REJECTED,
                http_status=0,
                sent_count=sent_count,
                accepted_count=0,
                rejected_count=0,
                error_message=_sanitize_error(type(exc).__name__),
            )
        try:
            headers: Dict[str, str] = dict(self.headers_fn()) if self.headers_fn else {}
            headers["Content-Type"] = "application/json"
            headers["Accept"] = "application/json"
        except Exception as exc:
            # Credential provider outage happens before sending -> RETRYABLE (or DEAD_LETTERED at cap)
            disp = classify_otlp_response(0, sent_count=sent_count, attempt=attempt, max_attempts=self.max_attempts)
            return OTLPExportResult(
                disposition=disp,
                http_status=0,
                sent_count=sent_count,
                accepted_count=0,
                rejected_count=0,
                error_message=_sanitize_error(type(exc).__name__),
            )

        resp_headers: Any = None
        truncated = False
        status: Optional[int] = None
        try:
            if self.egress_adapter is not None:
                resp = self.egress_adapter.request("POST", url, headers=headers, body=body)
                status = int(resp.status)
                raw_b = bytes(resp.body)
                resp_headers = getattr(resp, "headers", None)
                if len(raw_b) > self.max_response_bytes:
                    truncated = True
                    resp_body = raw_b[: self.max_response_bytes]
                else:
                    resp_body = raw_b
            else:
                req = urllib.request.Request(url, data=body, headers=headers, method="POST")
                opener = urllib.request.build_opener(
                    urllib.request.ProxyHandler({}),
                    _NoRedirectHandler(),
                )
                with opener.open(req, timeout=self.timeout_s) as r:
                    status = int(r.status)
                    resp_headers = getattr(r, "headers", None)
                    raw_b = r.read(self.max_response_bytes + 1)
                    if len(raw_b) > self.max_response_bytes:
                        truncated = True
                        resp_body = raw_b[: self.max_response_bytes]
                    else:
                        resp_body = raw_b
                    # Detect premature EOF against declared Content-Length (never fake EXPORTED!)
                    cl_hdr = resp_headers.get("Content-Length") if (resp_headers and hasattr(resp_headers, "get")) else None
                    if isinstance(cl_hdr, str) and _ASCII_DIGITS_RE.fullmatch(cl_hdr.strip()) and len(cl_hdr.strip()) <= 18:
                        if len(raw_b) < int(cl_hdr.strip()):
                            truncated = True
        except urllib.error.HTTPError as exc:
            status = int(exc.code)
            resp_headers = getattr(exc, "headers", None)
            try:
                raw_e = exc.read(self.max_response_bytes + 1) if hasattr(exc, "read") else b""
                if len(raw_e) > self.max_response_bytes:
                    truncated = True
                    resp_body = raw_e[: self.max_response_bytes]
                else:
                    resp_body = raw_e
            except Exception:
                resp_body = b""
        except Exception as exc:
            if status is not None:
                if 200 <= status < 300:
                    return OTLPExportResult(
                        disposition=OTLPDisposition.INVALID_ACK,
                        http_status=status,
                        sent_count=sent_count,
                        accepted_count=0,
                        rejected_count=0,
                        error_message=_sanitize_error(f"Truncated 2xx response: {type(exc).__name__}"),
                    )
                disp = classify_otlp_response(status, sent_count=sent_count, attempt=attempt, max_attempts=self.max_attempts)
                return OTLPExportResult(
                    disposition=disp,
                    http_status=status,
                    sent_count=sent_count,
                    accepted_count=0,
                    rejected_count=0,
                    error_message=_sanitize_error(f"HTTP {status} body read error: {type(exc).__name__}"),
                )
            disp = classify_otlp_response(0, sent_count=sent_count, attempt=attempt, max_attempts=self.max_attempts)
            return OTLPExportResult(
                disposition=disp, http_status=0, sent_count=sent_count,
                accepted_count=0, rejected_count=0, error_message=_sanitize_error(type(exc).__name__),
            )

        retry_ms = _parse_retry_after_ms(resp_headers)
        if 200 <= status < 300:
            valid_ack, rejected, err_msg = _parse_partial_rejected_strict(resp_body, signal, truncated=truncated)
            if not valid_ack or rejected > sent_count:
                return OTLPExportResult(
                    disposition=OTLPDisposition.INVALID_ACK,
                    http_status=status,
                    sent_count=sent_count,
                    accepted_count=0,
                    rejected_count=0,
                    error_message=err_msg or "OTLP partialSuccess rejected count exceeded sent_count",
                    retry_after_ms=retry_ms,
                )
            disp = classify_otlp_response(
                status, rejected_count=rejected, sent_count=sent_count, attempt=attempt, max_attempts=self.max_attempts
            )
            return OTLPExportResult(
                disposition=disp,
                http_status=status,
                sent_count=sent_count,
                accepted_count=max(0, sent_count - rejected),
                rejected_count=rejected,
                error_message=err_msg,
                retry_after_ms=retry_ms,
            )

        # Non-2xx response
        disp = classify_otlp_response(
            status, rejected_count=0, sent_count=sent_count, attempt=attempt, max_attempts=self.max_attempts
        )
        return OTLPExportResult(
            disposition=disp,
            http_status=status,
            sent_count=sent_count,
            accepted_count=0,
            rejected_count=0,
            error_message=f"HTTP {status}",
            retry_after_ms=retry_ms,
        )

    def export_logs(self, records: Sequence[Mapping[str, Any]], *, attempt: int = 1) -> OTLPExportResult:
        try:
            payload = build_otlp_logs_payload(self.service_name, records)
        except Exception as exc:
            return OTLPExportResult(
                OTLPDisposition.PERMANENTLY_REJECTED, 0, len(records), 0, 0, _sanitize_error(type(exc).__name__)
            )
        return self._post_json("/v1/logs", payload, signal="logs", sent_count=len(records), attempt=attempt)

    def export_traces(self, spans: Sequence[Mapping[str, Any]], *, attempt: int = 1) -> OTLPExportResult:
        try:
            payload = build_otlp_traces_payload(self.service_name, spans)
        except Exception as exc:
            return OTLPExportResult(
                OTLPDisposition.PERMANENTLY_REJECTED, 0, len(spans), 0, 0, _sanitize_error(type(exc).__name__)
            )
        return self._post_json("/v1/traces", payload, signal="traces", sent_count=len(spans), attempt=attempt)


__all__ = [
    "OTLPDisposition",
    "OTLPExportResult",
    "classify_otlp_response",
    "build_otlp_logs_payload",
    "build_otlp_traces_payload",
    "OTLPHTTPExporterV2",
]
