import os
from typing import Any, Dict, List

import yaml
from pydantic import BaseModel, Field, field_validator


class NodeConfig(BaseModel):
    host: str
    port: int
    max_concurrency: int = Field(default=4, ge=1)

    @property
    def key(self) -> str:
        return f"{self.host}:{self.port}"

    @property
    def base_url(self) -> str:
        return f"http://{self.host}:{self.port}"


class EndpointConfig(BaseModel):
    path: str
    defaults: Dict[str, Any] = Field(default_factory=dict)
    input_mapping: Dict[str, Any] = Field(default_factory=dict)
    nested_mappings: Dict[str, Any] = Field(default_factory=dict)
    output_mapping: Dict[str, Any] = Field(default_factory=dict)


class ServiceConfig(BaseModel):
    nodes: List[NodeConfig] = Field(min_length=1)
    timeout_s: float = Field(default=1800.0, gt=0)
    model_name: str = ""
    endpoints: Dict[str, EndpointConfig] = Field(default_factory=dict)

    @field_validator("nodes")
    @classmethod
    def validate_unique_nodes(cls, nodes: List[NodeConfig]) -> List[NodeConfig]:
        seen = set()
        for node in nodes:
            if node.key in seen:
                raise ValueError(f"Doppelter Node '{node.key}' in Service-Konfiguration.")
            seen.add(node.key)
        return nodes


class DispatcherConfig(BaseModel):
    services: Dict[str, ServiceConfig] = Field(default_factory=dict)


def load_dispatcher_config(config_path: str | None = None) -> tuple[DispatcherConfig, Dict[str, Any]]:
    resolved_path = config_path or os.environ.get("MICROSERVICE_CONFIG_PATH", "/app/microservices.yaml")
    with open(resolved_path, "r", encoding="utf-8") as f:
        raw_data = yaml.safe_load(f) or {}

    parsed = DispatcherConfig.model_validate(raw_data)
    return parsed, raw_data
