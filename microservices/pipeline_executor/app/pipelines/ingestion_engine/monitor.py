# pipeline_executor/app/pipelines/ingestion_engine/monitor.py

import asyncio
from datetime import datetime, timezone

from pipelines.ingestion_engine.db.session import async_session_maker
from pipelines.ingestion_engine.helper.ledgeranalysis import (
    DEFAULT_GROUP_BY,
    LedgerAnalysisRunner,
    LedgerAnalysisSettings,
)

POLL_INTERVAL_SECONDS: float = 5.0
CLEAR_AND_HOME: str = "\033[H\033[J"


def _build_monitor_frame(
    tenant_id: str,
    project_id: str,
    poll_interval: float,
    res,
) -> str:
    now_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    lines: list[str] = [
        f"LEDGER LIVE MONITOR | tenant={tenant_id} project={project_id} | {now_str}",
        f"Intervall: {poll_interval:.1f}s | Beenden mit Strg+C",
        "-" * 72,
    ]

    if res.summary is None:
        lines.append("[all] Keine Summary verfügbar.")
        return "\n".join(lines) + "\n"

    # Zugriff auf die drei Standard-Aggregationen
    _ = res.summary.by_status
    _ = res.summary.by_last_doc_status
    _ = res.summary.by_grade_and_low_grade

    lines.append(f"Gesamt-Assets (filter_mode='all'): {res.summary.total_assets}")

    for group_spec in DEFAULT_GROUP_BY:
        lines.append("")
#        lines.append(f"--- Gruppe: {group_spec} ---")
        lines.append(res.format_group_table(group_spec))

    return "\n".join(lines) + "\n"


async def monitor_loop(tenant_id: str = "ten2", project_id: str = "paper") -> None:
    settings = LedgerAnalysisSettings()
    runner = LedgerAnalysisRunner(
        session_factory=async_session_maker,
        settings=settings,
    )

    while True:
        res = await runner.run(
            tenant_id=tenant_id,
            project_id=project_id,
            filter_mode="all",
            group_by=DEFAULT_GROUP_BY,
        )

        frame = _build_monitor_frame(
            tenant_id=tenant_id,
            project_id=project_id,
            poll_interval=POLL_INTERVAL_SECONDS,
            res=res,
        )
        print(f"{CLEAR_AND_HOME}{frame}", end="", flush=True)

        await asyncio.sleep(POLL_INTERVAL_SECONDS)


def main() -> None:
    try:
        asyncio.run(monitor_loop())
    except KeyboardInterrupt:
        print("\nMonitoring durch Benutzer beendet (KeyboardInterrupt).")


if __name__ == "__main__":
    main()
    