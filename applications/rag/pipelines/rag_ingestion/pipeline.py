# applications/rag/pipelines/rag_ingestion/pipeline.py

from typing import List, Type

from pipeline.base import BasePipeline
from pipeline.basemodels import BasePipelineEnv
from pipeline.step import PipelineStep
from pydantic import BaseModel
from rag.pipelines.rag_ingestion.config import RagIngestionConfig 
from rag.pipelines.rag_ingestion.environment import PdfIngestionEnv
from rag.pipelines.rag_ingestion.steps.chunk import run_chunk_step
from rag.pipelines.rag_ingestion.steps.chunk_models import ChunkedDocument  
from rag.pipelines.rag_ingestion.steps.contextualize import run_contextualize_step
from rag.pipelines.rag_ingestion.steps.embed import run_embed_step
from rag.pipelines.rag_ingestion.steps.embed_models import EmbedOutput
from rag.pipelines.rag_ingestion.steps.extract import run_extract_step
from rag.pipelines.rag_ingestion.steps.extract_models import ExtractInput, RawDocument
from rag.pipelines.rag_ingestion.steps.store import run_store_step


class RagIngestionPipeline(BasePipeline):
    """
    Kapselt das reine Manifest für die RAG Ingestion Pipeline.
    """
    @property
    def pipeline_id(self) -> str:
        return "rag_ingestion"

    @property
    def config_class(self) -> Type[BaseModel]:
        return RagIngestionConfig

    @property
    def initial_input_class(self) -> Type[BaseModel]:
        return ExtractInput

    def create_environment(self, config: RagIngestionConfig) -> BasePipelineEnv:
        return PdfIngestionEnv(config=config.env)

    def build_steps(self, config: RagIngestionConfig) -> List[PipelineStep]:
        step_cfgs = config.steps
        return [
            PipelineStep(
                name="Extract",
                input_class=ExtractInput,
                config=step_cfgs.extract,
                step_action=run_extract_step
            ),
            PipelineStep(
                name="Chunk",
                input_class=RawDocument,
                config=step_cfgs.chunk,
                step_action=run_chunk_step
            ),
            PipelineStep(
                name="Contextualize",
                input_class=ChunkedDocument,
                config=step_cfgs.contextualize,
                step_action=run_contextualize_step
            ),
            PipelineStep(
                name="Embeddings",
                input_class=ChunkedDocument,
                config=step_cfgs.embed,
                step_action=run_embed_step
            ),
            PipelineStep(
                name="StoreQdrant",
                input_class=EmbedOutput,
                config=step_cfgs.store,
                step_action=run_store_step
            )
        ]
