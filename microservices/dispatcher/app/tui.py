import asyncio
import logging

from .metrics import MetricsStore
from .worker_pool import ServiceWorkerPool

logger = logging.getLogger("Dispatcher-TUI")


def render_dashboard(snap: dict) -> str:
    uptime = snap["uptime_s"]
    hours, remainder = divmod(uptime, 3600)
    minutes, seconds = divmod(remainder, 60)

    lines = [
        "\033[H\033[2J",
        "=" * 104,
        f"DGX DISPATCHER LIVE MATRIX (MULTI-NODE) | Uptime: {hours:02d}:{minutes:02d}:{seconds:02d}",
        "=" * 104,
        (
            f"Jobs: {snap['total_received']} Received | "
            f"{snap['total_completed']} Done | "
            f"{snap['total_failed']} Fail | "
            f"{snap['total_reroutes']} Reroutes"
        ),
        "-" * 104,
        f"{'SERVICE / NODE':<32} | {'WAIT':>6} | {'IN-FLIGHT':>11} | {'DONE':>8} | {'FAIL':>8} | {'AVG LAT':>10}",
        "-" * 104,
    ]

    for svc in snap["services"]:
        svc_inflight_str = f"{svc['in_flight']}/{svc['max_concurrency']}"
        lines.append(
            f"\033[1m{svc['service_id']:<32}\033[0m | "
            f"{svc['wait']:>6} | "
            f"\033[1m{svc_inflight_str:>11}\033[0m | "
            f"{svc['completed']:>8} | "
            f"{svc['failed']:>8} | "
            f"{'-':>10}"
        )
        for node in svc["nodes"]:
            node_label = f"  └─ {node['node']}"
            node_inflight_str = f"{node['in_flight']}/{node['max_concurrency']}"
            lat_str = f"{node['avg_latency_ms']:.0f} ms" if node["avg_latency_ms"] is not None else "-"
            lines.append(
                f"{node_label:<32} | "
                f"{'-':>6} | "
                f"{node_inflight_str:>11} | "
                f"{node['completed']:>8} | "
                f"{node['failed']:>8} | "
                f"{lat_str:>10}"
            )
        lines.append("-" * 104)
    lines.append("=" * 104)
    return "\n".join(lines) + "\n"


async def handle_tui_client(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    metrics: MetricsStore,
    pool: ServiceWorkerPool,
) -> None:
    client_addr = writer.get_extra_info("peername")
    logger.info(f"📊 TUI-Monitoring Client verbunden: {client_addr}")

    try:
        while True:
            snap = metrics.snapshot(pool.queue_sizes())
            rendered = render_dashboard(snap)
            writer.write(rendered.encode("utf-8"))
            await writer.drain()
            await asyncio.sleep(0.5)
    except (asyncio.CancelledError, ConnectionResetError):
        pass
    finally:
        logger.info(f"🔌 TUI-Monitoring Client getrennt: {client_addr}")
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass
    