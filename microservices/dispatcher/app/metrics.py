import time
from dataclasses import dataclass, field
from typing import Dict, List

from .config import DispatcherConfig


@dataclass
class NodeMetricState:
    host: str
    port: int
    max_concurrency: int
    in_flight: int = 0
    completed: int = 0
    failed: int = 0
    reroutes_in: int = 0
    total_latency_s: float = 0.0
    latency_samples: int = 0
    last_error: str = ""

    @property
    def key(self) -> str:
        return f"{self.host}:{self.port}"

    @property
    def avg_latency_ms(self) -> float | None:
        if self.latency_samples == 0:
            return None
        return (self.total_latency_s / self.latency_samples) * 1000.0


@dataclass
class ServiceMetricState:
    service_id: str
    completed: int = 0
    failed: int = 0
    reroutes: int = 0
    nodes: Dict[str, NodeMetricState] = field(default_factory=dict)


class MetricsStore:
    """Zentraler Zustandsspeicher für TUI, /health und Laufzeitmetriken."""

    def __init__(self, config: DispatcherConfig):
        self.start_time: float = time.time()
        self.total_received: int = 0
        self.total_completed: int = 0
        self.total_failed: int = 0
        self.total_reroutes: int = 0

        self.services: Dict[str, ServiceMetricState] = {}
        for svc_id, svc_cfg in config.services.items():
            node_states = {
                node.key: NodeMetricState(
                    host=node.host,
                    port=node.port,
                    max_concurrency=node.max_concurrency,
                )
                for node in svc_cfg.nodes
            }
            self.services[svc_id] = ServiceMetricState(service_id=svc_id, nodes=node_states)

    def _ensure_service(self, service_id: str) -> ServiceMetricState:
        if service_id not in self.services:
            self.services[service_id] = ServiceMetricState(service_id=service_id)
        return self.services[service_id]

    def _ensure_node(self, service_id: str, node_key: str) -> NodeMetricState:
        svc = self._ensure_service(service_id)
        if node_key not in svc.nodes:
            host, _, port_str = node_key.partition(":")
            port = int(port_str) if port_str.isdigit() else 0
            svc.nodes[node_key] = NodeMetricState(host=host, port=port, max_concurrency=1)
        return svc.nodes[node_key]

    def record_received(self) -> None:
        self.total_received += 1

    def record_start(self, service_id: str, node_key: str, is_reroute: bool = False) -> None:
        node = self._ensure_node(service_id, node_key)
        node.in_flight += 1
        if is_reroute:
            node.reroutes_in += 1
            svc = self._ensure_service(service_id)
            svc.reroutes += 1
            self.total_reroutes += 1

    def record_finish(
        self,
        service_id: str,
        node_key: str,
        success: bool,
        elapsed_s: float,
        error_msg: str = "",
    ) -> None:
        svc = self._ensure_service(service_id)
        node = self._ensure_node(service_id, node_key)

        if node.in_flight > 0:
            node.in_flight -= 1
        node.total_latency_s += max(0.0, elapsed_s)
        node.latency_samples += 1

        if success:
            node.completed += 1
            svc.completed += 1
            self.total_completed += 1
            node.last_error = ""
        else:
            node.failed += 1
            svc.failed += 1
            self.total_failed += 1
            node.last_error = error_msg[:120]

    def record_rejected_before_queue(self) -> None:
        self.total_failed += 1

    def snapshot(self, queue_sizes: Dict[str, int]) -> dict:
        uptime_s = int(time.time() - self.start_time)
        services_out: List[dict] = []

        for svc_id in sorted(self.services.keys()):
            svc = self.services[svc_id]
            wait_count = queue_sizes.get(svc_id, 0)
            in_flight_sum = sum(n.in_flight for n in svc.nodes.values())
            max_conc_sum = sum(n.max_concurrency for n in svc.nodes.values())

            nodes_out = []
            for n_key in sorted(svc.nodes.keys()):
                n = svc.nodes[n_key]
                nodes_out.append(
                    {
                        "node": n.key,
                        "in_flight": n.in_flight,
                        "max_concurrency": n.max_concurrency,
                        "completed": n.completed,
                        "failed": n.failed,
                        "avg_latency_ms": round(n.avg_latency_ms, 1) if n.avg_latency_ms is not None else None,
                        "last_error": n.last_error,
                    }
                )

            services_out.append(
                {
                    "service_id": svc_id,
                    "wait": wait_count,
                    "in_flight": in_flight_sum,
                    "max_concurrency": max_conc_sum,
                    "completed": svc.completed,
                    "failed": svc.failed,
                    "reroutes": svc.reroutes,
                    "nodes": nodes_out,
                }
            )

        return {
            "uptime_s": uptime_s,
            "total_received": self.total_received,
            "total_completed": self.total_completed,
            "total_failed": self.total_failed,
            "total_reroutes": self.total_reroutes,
            "services": services_out,
        }
