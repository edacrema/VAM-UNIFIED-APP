"""Explicit phase-5 persistence assembly. This is not the complete GCP runtime."""

from app.shared.infrastructure.gcp.artifacts import GCSArtifacts
from app.shared.infrastructure.postgres.checkpoints import PostgresCheckpoints
from app.shared.infrastructure.postgres.repository import PostgresRepository


class PrototypePersistence:
    def __init__(
        self,
        config,
        transport,
        *,
        storage_policy,
        checkpoint_policy,
        namespaces,
        migrate=False,
        cache_ttl_seconds: float = 0.0,
        cache_max_bytes: int = 0,
    ):
        self.artifacts = GCSArtifacts(
            transport,
            cache_ttl_seconds=cache_ttl_seconds,
            cache_max_bytes=cache_max_bytes,
        )
        self.closed = False
        try:
            self.repository = PostgresRepository(
                config, self.artifacts, policy=storage_policy, migrate=migrate
            )
            self.checkpoints = PostgresCheckpoints(
                self.repository, policy=checkpoint_policy, namespaces=namespaces, migrate=migrate
            )
        except BaseException:
            if hasattr(self, "repository"):
                self.repository.close()
            self.artifacts.close()
            raise

    def close(self):
        if not self.closed:
            self.closed = True
            self.repository.close()
            self.artifacts.close()
