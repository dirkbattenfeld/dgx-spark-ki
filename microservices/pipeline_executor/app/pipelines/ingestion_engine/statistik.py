# pipeline_executor/app/pipelines/ingestion_engine/statistik.py

import asyncio

from pipelines.ingestion_engine.db.session import async_session_maker
from pipelines.ingestion_engine.helper.ledgeranalysis import (
    DEFAULT_GROUP_BY,
    LedgerAnalysisRunner,
    LedgerAnalysisSettings,
)


async def main() -> None:
    settings = LedgerAnalysisSettings()
    runner = LedgerAnalysisRunner(
        session_factory=async_session_maker,
        settings=settings,
    )

    for mode in ("all", "errors", "file_unsuitable", "quality"):
        res = await runner.run(
            tenant_id="ten2",
            project_id="paper",
            filter_mode=mode,  # type: ignore[arg-type]
            group_by=DEFAULT_GROUP_BY,
        )
        csv_path = runner.export_csv(res)
        print(f"[{mode}] Treffer: {res.row_count} -> CSV geschrieben: {csv_path}")


if __name__ == "__main__":
    asyncio.run(main())
