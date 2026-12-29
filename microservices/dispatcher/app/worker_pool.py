import asyncio
import logging
from typing import Dict, Optional, Set

import httpx

from .config import DispatcherConfig, NodeConfig, ServiceConfig
from .executor import NodeUnavailableOrRejectedError, execute_on_node
from .metrics import MetricsStore
from .models import JobEnvelope

logger = logging.getLogger("Dispatcher-Pool")


class ServiceWorkerPool:
    """
    Verwaltet pro Service genau eine asyncio.Queue und pro Node (host:port)
    eine eigene Semaphore-gesteuerte Slot-Schleife mit sofortigem Nachrücken.
    """

    def __init__(
        self,
        config: DispatcherConfig,
        http_client: httpx.AsyncClient,
        metrics: MetricsStore,
    ):
        self.config = config
        self.http_client = http_client
        self.metrics = metrics
        self.queues: Dict[str, asyncio.Queue] = {
            svc_id: asyncio.Queue() for svc_id in config.services
        }
        self._tasks: Set[asyncio.Task] = set()
        self._running: bool = False

    def get_queue(self, service_id: str) -> Optional[asyncio.Queue]:
        return self.queues.get(service_id)

    def queue_sizes(self) -> Dict[str, int]:
        return {svc_id: q.qsize() for svc_id, q in self.queues.items()}

    async def enqueue(
        self,
        envelope: JobEnvelope,
        ticket: asyncio.Future,
        stream_bridge: Optional[asyncio.Queue] = None,
    ) -> None:
        svc_id = envelope.job_def.service_id
        queue = self.queues.get(svc_id)
        if queue is None:
            raise KeyError(f"Unbekannter Service '{svc_id}'")

        envelope.status = "queued"
        await queue.put(
            {
                "envelope": envelope,
                "ticket": ticket,
                "stream_bridge": stream_bridge,
                "reroute_used": False,
                "failed_nodes": set(),
            }
        )

    def start(self) -> None:
        if self._running:
            return
        self._running = True

        for svc_id, svc_cfg in self.config.services.items():
            queue = self.queues[svc_id]
            for node in svc_cfg.nodes:
                task = asyncio.create_task(
                    self._node_slot_loop(svc_id, svc_cfg, node, queue),
                    name=f"node-loop:{svc_id}:{node.key}",
                )
                self._tasks.add(task)
                task.add_done_callback(self._tasks.discard)
                logger.info(
                    f"🚀 Node-Slot-Loop gestartet: service={svc_id}, node={node.key}, "
                    f"max_concurrency={node.max_concurrency}"
                )

    async def stop(self) -> None:
        self._running = False
        for task in list(self._tasks):
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()

    def _pick_reroute_node(self, svc_cfg: ServiceConfig, failed_nodes: Set[str]) -> Optional[NodeConfig]:
        for candidate in svc_cfg.nodes:
            if candidate.key not in failed_nodes:
                return candidate
        return None

    async def _node_slot_loop(
        self,
        svc_id: str,
        svc_cfg: ServiceConfig,
        node: NodeConfig,
        queue: asyncio.Queue,
    ) -> None:
        """
        Zieht Jobs aus der Service-Queue und startet jeden Job als eigenen Task,
        begrenzt durch max_concurrency auf diesem Node. Sobald ein einzelner Job
        endet, wird der Slot sofort frei und der nächste Job kann nachrücken.
        """
        semaphore = asyncio.Semaphore(node.max_concurrency)
        active_job_tasks: Set[asyncio.Task] = set()

        try:
            while self._running:
                await semaphore.acquire()
                try:
                    item = await queue.get()
                except asyncio.CancelledError:
                    semaphore.release()
                    raise

                job_task = asyncio.create_task(
                    self._run_job_with_single_reroute(
                        item=item,
                        svc_cfg=svc_cfg,
                        primary_node=node,
                        queue=queue,
                        semaphore=semaphore,
                    ),
                    name=f"job:{svc_id}:{node.key}:{item['envelope'].job_id}",
                )
                active_job_tasks.add(job_task)
                job_task.add_done_callback(active_job_tasks.discard)

        except asyncio.CancelledError:
            for jt in list(active_job_tasks):
                jt.cancel()
            if active_job_tasks:
                await asyncio.gather(*active_job_tasks, return_exceptions=True)
            raise

    async def _run_job_with_single_reroute(
        self,
        item: dict,
        svc_cfg: ServiceConfig,
        primary_node: NodeConfig,
        queue: asyncio.Queue,
        semaphore: asyncio.Semaphore,
    ) -> None:
        envelope: JobEnvelope = item["envelope"]
        ticket: asyncio.Future = item["ticket"]
        stream_bridge: Optional[asyncio.Queue] = item["stream_bridge"]
        failed_nodes: Set[str] = item["failed_nodes"]
        reroute_used: bool = item["reroute_used"]
        trace_prefix = f"[trace={envelope.job_def.trace_id}] " if envelope.job_def.trace_id else ""

        try:
            envelope.status = "running"
            failed_nodes.add(primary_node.key)
            result = await execute_on_node(
                envelope=envelope,
                node=primary_node,
                service_cfg=svc_cfg,
                http_client=self.http_client,
                metrics=self.metrics,
                stream_bridge=stream_bridge,
                is_reroute=reroute_used,
            )

            if stream_bridge is not None:
                await stream_bridge.put(None)

            envelope.status = "completed"
            if not ticket.done():
                ticket.set_result(result)

        except NodeUnavailableOrRejectedError as exc:
            # Genau EIN Reroute-Versuch auf irgendeinen anderen verfügbaren Node in der Liste
            fallback_node = None if reroute_used else self._pick_reroute_node(svc_cfg, failed_nodes)

            if fallback_node is not None:
                item["reroute_used"] = True
                envelope.rerouted_from = primary_node.key
                envelope.status = "rerouting"
                logger.warning(
                    f"{trace_prefix}↪️ Reroute Job {envelope.job_id} von {primary_node.key} "
                    f"auf {fallback_node.key} ({exc})"
                )
                try:
                    reroute_result = await execute_on_node(
                        envelope=envelope,
                        node=fallback_node,
                        service_cfg=svc_cfg,
                        http_client=self.http_client,
                        metrics=self.metrics,
                        stream_bridge=stream_bridge,
                        is_reroute=True,
                    )
                    if stream_bridge is not None:
                        await stream_bridge.put(None)

                    envelope.status = "completed"
                    if not ticket.done():
                        ticket.set_result(reroute_result)
                except Exception as retry_exc:
                    envelope.status = "failed"
                    logger.error(
                        f"{trace_prefix}❌ Job {envelope.job_id} auch nach Reroute auf "
                        f"{fallback_node.key} fehlgeschlagen: {retry_exc}"
                    )
                    if stream_bridge is not None:
                        await stream_bridge.put(retry_exc)
                    if not ticket.done():
                        ticket.set_exception(retry_exc)
            else:
                envelope.status = "failed"
                logger.error(
                    f"{trace_prefix}❌ Job {envelope.job_id} auf {primary_node.key} abgewiesen/nicht erreichbar "
                    f"(kein weiterer Reroute verfügbar): {exc}"
                )
                if stream_bridge is not None:
                    await stream_bridge.put(exc)
                if not ticket.done():
                    ticket.set_exception(exc)

        except Exception as exc:
            envelope.status = "failed"
            logger.error(f"{trace_prefix}❌ Job {envelope.job_id} fehlgeschlagen: {exc}")
            if stream_bridge is not None:
                await stream_bridge.put(exc)
            if not ticket.done():
                ticket.set_exception(exc)

        finally:
            semaphore.release()
            try:
                queue.task_done()
            except ValueError:
                pass

