"""Cloud-neutral provider bundle for non-GCP (e.g., AWS ECS/Bedrock) deployments."""

from __future__ import annotations

from collections.abc import Mapping

from app.shared.context.articles.retrievers import ReliefWebRetriever, SeeristRetriever
from app.shared.infrastructure.providers.registry import (
    create_model_provider,
    normalize_provider_name,
)


class CloudProviders:
    """Explicit cloud-agnostic model + article-source bundle without GCP metadata coupling."""

    def __init__(self, environment: Mapping[str, str], *, profiles, source_policy) -> None:
        raw_provider = (environment.get("MFI_MODEL_PROVIDER") or "").strip()
        provider_name = normalize_provider_name(raw_provider)
        if provider_name not in {"aws_bedrock", "openai_compatible", "vertex_maas"}:
            raise ValueError(
                "CloudProviders requires MFI_MODEL_PROVIDER in aws_bedrock, openai_compatible, vertex_maas"
            )
        if not environment.get("RELIEFWEB_APPNAME") or not environment.get("SEERIST_API_KEY"):
            raise ValueError("Incomplete explicit source provider configuration")
        self.closed = False
        self.sources = {}
        try:
            self.model = create_model_provider(
                provider_name,
                profiles=profiles,
                environment=environment,
            )
            self.sources["reliefweb"] = ReliefWebRetriever(
                environment["RELIEFWEB_APPNAME"], policy=source_policy
            )
            self.sources["seerist"] = SeeristRetriever(
                environment["SEERIST_API_KEY"], policy=source_policy
            )
        except BaseException:
            self.close()
            raise

    def close(self) -> None:
        if not self.closed:
            self.closed = True
            for source in self.sources.values():
                source.close()
