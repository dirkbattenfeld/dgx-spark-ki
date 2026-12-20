# pipeline_executor/app/pipelines/ingestion_engine/main.py

import asyncio

from pipelines.ingestion_engine.db.session import async_session_maker
from pipelines.ingestion_engine.helper.ledgeranalysis import LedgerAnalysisRunner

EXPORT_BASE_DIR = "/workspace/projects/rag02/ledger_analysis"

async def main() -> None:
    runner = LedgerAnalysisRunner(session_factory=async_session_maker)

    for mode in ("all", "errors", "quality"):
        res = await runner.run(
            tenant_id="ten1",
            project_id="pro1",
            filter_mode=mode,  # type: ignore[arg-type]
        )
        csv_path = runner.export_csv(res, base_dir=EXPORT_BASE_DIR)
        print(f"[{mode}] Treffer: {res.row_count} -> CSV: {csv_path}")


if __name__ == "__main__":
    asyncio.run(main())
