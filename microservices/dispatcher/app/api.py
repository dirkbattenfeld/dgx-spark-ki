import asyncio
import logging
from typing import Optional

from fastapi import APIRouter, Header, HTTPException, Request
from fastapi.responses import StreamingResponse

from .models import DispatcherJob, JobEnvelope, OpenAIPrompt

router = APIRouter()
logger = logging.getLogger("Dispatcher-API")


def _resolve_trace_id(explicit_trace_id: Optional[str], header_trace_id: Optional[str]) -> Optional[str]:
    return explicit_trace_id or header_trace_id


@router.get("/health")
async def health_check(request: Request):
    pool = request.app.state.pool
    metrics = request.app.state.metrics
    return {
        "status": "online",
        "message": "Microservice-Dispatcher ist bereit.",
        "snapshot": metrics.snapshot(pool.queue_sizes()),
    }


@router.get("/routes")
async def get_routes(request: Request):
    return request.app.state.raw_config


@router.post("/submit")
async def submit_job(
    job: DispatcherJob,
    request: Request,
    x_trace_id: Optional[str] = Header(default=None),
):
    metrics = request.app.state.metrics
    pool = request.app.state.pool
    cfg = request.app.state.config

    metrics.record_received()
    trace_id = _resolve_trace_id(job.trace_id, x_trace_id)
    if trace_id:
        job.trace_id = trace_id

    if isinstance(job.payload, dict) and job.payload.get("stream", False):
        metrics.record_rejected_before_queue()
        logger.warning(f"🛑 Streaming-Job über /submit abgewiesen (Service: {job.service_id}).")
        raise HTTPException(
            status_code=400,
            detail="Streaming is not supported on /submit. Use /v1/chat/completions for streaming.",
        )

    svc_cfg = cfg.services.get(job.service_id)
    if svc_cfg is None or pool.get_queue(job.service_id) is None:
        metrics.record_rejected_before_queue()
        raise HTTPException(status_code=404, detail=f"Unbekannter Service '{job.service_id}'.")

    envelope = JobEnvelope(job_def=job)
    ticket = asyncio.get_running_loop().create_future()
    await pool.enqueue(envelope=envelope, ticket=ticket, stream_bridge=None)

    try:
        return await asyncio.wait_for(ticket, timeout=svc_cfg.timeout_s)
    except asyncio.TimeoutError:
        raise HTTPException(status_code=504, detail=f"Timeout bei Service '{job.service_id}'.")
    except Exception as exc:
        raise HTTPException(status_code=502, detail=str(exc))


@router.post("/v1/chat/completions")
async def openai_chat_endpoint(
    prompt: OpenAIPrompt,
    request: Request,
    x_trace_id: Optional[str] = Header(default=None),
):
    metrics = request.app.state.metrics
    pool = request.app.state.pool
    cfg = request.app.state.config

    metrics.record_received()

    svc_cfg = cfg.services.get("vllm")
    if svc_cfg is None or pool.get_queue("vllm") is None:
        metrics.record_rejected_before_queue()
        raise HTTPException(status_code=503, detail="Service 'vllm' ist nicht konfiguriert.")

    chat_ep = svc_cfg.endpoints.get("chat")
    target_endpoint = chat_ep.path if chat_ep else "/v1/chat/completions"

    job = DispatcherJob(
        service_id="vllm",
        endpoint=target_endpoint,
        payload=prompt.model_dump(),
        trace_id=x_trace_id,
    )
    envelope = JobEnvelope(job_def=job)
    ticket = asyncio.get_running_loop().create_future()
    stream_bridge: Optional[asyncio.Queue] = asyncio.Queue() if prompt.stream else None

    await pool.enqueue(envelope=envelope, ticket=ticket, stream_bridge=stream_bridge)

    if prompt.stream:
        assert stream_bridge is not None

        async def chunk_generator():
            try:
                while True:
                    chunk = await stream_bridge.get()
                    if chunk is None:
                        break
                    if isinstance(chunk, Exception):
                        yield f'data: {{"error": "Stream interrupted: {str(chunk)}"}}\n\n'
                        break
                    yield chunk
            except Exception:
                yield 'data: {"error": "Stream internal error"}\n\n'

        return StreamingResponse(chunk_generator(), media_type="text/event-stream")

    try:
        return await asyncio.wait_for(ticket, timeout=svc_cfg.timeout_s)
    except asyncio.TimeoutError:
        raise HTTPException(status_code=504, detail="Timeout beim Warten auf vLLM.")
    except Exception as exc:
        raise HTTPException(status_code=502, detail=str(exc))
    