# pipeline_executor/app/pipelines/ingestion_engine/test-storage.py

import asyncio
import logging
import sys
from pathlib import Path

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)

logger = logging.getLogger("test_storage")

from pipelines.ingestion_engine.core.config import settings
from pipelines.ingestion_engine.core.infrastructure import InfrastructureContext


async def empty_bucket():
    infra = await InfrastructureContext.create(settings)
    storage = infra.storage_client
    files = storage.list_files("ingestion", "*.*")
    for f in files:
        storage.delete_uri(f)
        print (f)

async def delete_artifacts():
    infra = await InfrastructureContext.create(settings)
    storage = infra.storage_client
    storage.delete_artifacts_for_uri("s3://ingestion/ten1/pro1/00cc2f8ada4f83e8-Battenfeld Schriftenverzeichnis.docx")
   

if __name__ == "__main__":
    asyncio.run(delete_artifacts())