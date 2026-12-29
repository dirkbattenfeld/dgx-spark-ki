import asyncio
import os
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI

from .api import router as api_router
from .config import load_dispatcher_config
from .logging_setup import setup_logging
from .metrics import MetricsStore
from .tui import handle_tui_client
from .worker_pool import ServiceWorkerPool

logger = setup_logging()


@asynccontextmanager
async def lifespan(app: FastAPI):
    config_path = os.environ.get("MICROSERVICE_CONFIG_PATH", "/app/microservices.yaml")
    logger.info(f"🚀 Starte Dispatcher und lade Konfiguration aus: {config_path}")

    config, raw_config = load_dispatcher_config(config_path)
    metrics = MetricsStore(config)

    limits = httpx.Limits(max_keepalive_connections=100, max_connections=400)
    http_client = httpx.AsyncClient(limits=limits)

    pool = ServiceWorkerPool(config=config, http_client=http_client, metrics=metrics)
    pool.start()

    app.state.config = config
    app.state.raw_config = raw_config
    app.state.metrics = metrics
    app.state.http_client = http_client
    app.state.pool = pool

    tui_task = None
    tui_server = None
    try:
        tui_server = await asyncio.start_server(
            lambda r, w: handle_tui_client(r, w, metrics, pool),
            host="0.0.0.0",
            port=9999,
        )
        tui_task = asyncio.create_task(tui_server.serve_forever(), name="tui-server")
        logger.info("📊 TUI-Dashboard lauscht auf Port 9999 ('nc localhost 9999')")
    except Exception as exc:
        logger.error(f"❌ Konnte TUI-Server nicht starten: {exc}")

    try:
        yield
    finally:
        logger.info("🛑 Beende Dispatcher und räume Ressourcen auf...")
        if tui_task is not None:
            tui_task.cancel()
            await asyncio.gather(tui_task, return_exceptions=True)
        if tui_server is not None:
            tui_server.close()
            await tui_server.wait_closed()

        await pool.stop()
        await http_client.aclose()
        logger.info("✅ Dispatcher sauber heruntergefahren.")


app = FastAPI(title="Microservice-Dispatcher", lifespan=lifespan)
app.include_router(api_router)
