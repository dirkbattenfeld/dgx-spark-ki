import asyncio
import logging
import time
from typing import Optional

import httpx

from .config import NodeConfig, ServiceConfig
from .metrics import MetricsStore
from .models import JobEnvelope

logger = logging.getLogger("Dispatcher-Executor")

# Statuscodes, bei denen der Node den Request abweist / vorübergehend nicht annehmen kann
REROUTABLE_STATUS_CODES = {429, 502, 503, 504}


class NodeUnavailableOrRejectedError(Exception):
    """Wird geworfen, wenn ein Node nicht erreichbar ist oder den Request abweist."""


def build_target_url(node: NodeConfig, endpoint: str) -> str:
    clean_endpoint = endpoint.lstrip("/")
    return f"{node.base_url}/{clean_endpoint}"


async def execute_on_node(
    envelope: JobEnvelope,
    node: NodeConfig,
    service_cfg: ServiceConfig,
    http_client: httpx.AsyncClient,
    metrics: MetricsStore,
    stream_bridge: Optional[asyncio.Queue] = None,
    is_reroute: bool = False,
) -> dict | bool:
    """
    Führt einen einzelnen Job auf einem konkreten Node aus.
    Bei Verbindungsfehlern oder abweisenden HTTP-Statuscodes wird NodeUnavailableOrRejectedError
    geworfen (sofern bei Streaming noch keine Chunks an den Client geflossen sind).
    """
    job_def = envelope.job_def
    url = build_target_url(node, job_def.endpoint)
    trace_prefix = f"[trace={job_def.trace_id}] " if job_def.trace_id else ""
    headers = {"X-Trace-ID": job_def.trace_id} if job_def.trace_id else {}

    started_at = time.perf_counter()
    metrics.record_start(job_def.service_id, node.key, is_reroute=is_reroute)
    streamed_any_chunk = False

    try:
        if stream_bridge is not None:
            logger.info(f"{trace_prefix}🌊 Stream auf {node.key} ({url}) für Job {envelope.job_id}")
            async with http_client.stream(
                "POST",
                url,
                json=job_def.payload,
                headers=headers,
                timeout=service_cfg.timeout_s,
            ) as response:
                if response.status_code in REROUTABLE_STATUS_CODES:
                    body_preview = (await response.aread()).decode("utf-8", errors="replace")[:200]
                    raise NodeUnavailableOrRejectedError(
                        f"HTTP {response.status_code} von {node.key}: {body_preview}"
                    )
                if response.status_code != 200:
                    body_preview = (await response.aread()).decode("utf-8", errors="replace")[:500]
                    raise RuntimeError(f"HTTP Stream Error ({response.status_code}) von {node.key}: {body_preview}")

                async for line in response.aiter_lines():
                    if line:
                        streamed_any_chunk = True
                        await stream_bridge.put(f"{line}\n\n")

            elapsed_s = time.perf_counter() - started_at
            metrics.record_finish(job_def.service_id, node.key, success=True, elapsed_s=elapsed_s)
            return True

        response = await http_client.post(
            url,
            json=job_def.payload,
            headers=headers,
            timeout=service_cfg.timeout_s,
        )

        if response.status_code in REROUTABLE_STATUS_CODES:
            raise NodeUnavailableOrRejectedError(
                f"HTTP {response.status_code} von {node.key}: {response.text[:200]}"
            )
        if response.status_code != 200:
            raise RuntimeError(f"HTTP Error ({response.status_code}) von {node.key}: {response.text[:500]}")

        elapsed_s = time.perf_counter() - started_at
        metrics.record_finish(job_def.service_id, node.key, success=True, elapsed_s=elapsed_s)
        return response.json()

    except (httpx.ConnectError, httpx.ConnectTimeout, NodeUnavailableOrRejectedError) as exc:
        elapsed_s = time.perf_counter() - started_at
        metrics.record_finish(
            job_def.service_id,
            node.key,
            success=False,
            elapsed_s=elapsed_s,
            error_msg=str(exc),
        )
        # Falls im Streaming-Modus bereits Chunks gesendet wurden, kein Reroute mehr riskieren
        if stream_bridge is not None and streamed_any_chunk:
            raise RuntimeError(f"Stream nach Chunk-Versand abgebrochen auf {node.key}: {exc}") from exc
        raise NodeUnavailableOrRejectedError(str(exc)) from exc

    except Exception as exc:
        elapsed_s = time.perf_counter() - started_at
        metrics.record_finish(
            job_def.service_id,
            node.key,
            success=False,
            elapsed_s=elapsed_s,
            error_msg=str(exc),
        )
        raise
