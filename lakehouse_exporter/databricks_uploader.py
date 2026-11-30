"""Cliente tolerante a fallos para subir ficheros Parquet a un Databricks Unity Catalog Volume."""

from __future__ import annotations

import logging
import random
import time
from pathlib import Path
from typing import Callable, Protocol

from databricks.sdk import WorkspaceClient

from lakehouse_exporter.config import ExporterConfig
from lakehouse_exporter.parquet_writer import ParquetBatchArtifact

logger = logging.getLogger(__name__)


class VolumeUploader(Protocol):
    """Interfaz de carga de artefactos Parquet hacia la capa analítica en nube."""

    def upload_artifact(self, artifact: ParquetBatchArtifact) -> bool:
        """Intenta subir un artefacto Parquet y devuelve True si se completó la carga."""

    def drain_spool(self, spool_dir: Path) -> int:
        """Reintenta subir ficheros Parquet pendientes retenidos en el spool local."""


class DatabricksVolumeUploader:
    """Sube archivos Parquet vía databricks-sdk Files API con backoff exponencial y degradación local."""

    def __init__(
        self,
        config: ExporterConfig,
        sleep_fn: Callable[[float], None] = time.sleep,
        client: WorkspaceClient | None = None,
    ) -> None:
        """Configura el cliente de Databricks si existen credenciales válidas en entorno."""
        self._config = config
        self._sleep_fn = sleep_fn
        self._client: WorkspaceClient | None = client

        if self._client is None and config.is_databricks_configured:
            try:
                self._client = WorkspaceClient(
                    host=config.databricks_host,
                    token=config.databricks_token,
                )
            except Exception as exc:
                logger.error(
                    "No se pudo inicializar WorkspaceClient; operando en modo degradado local: %s",
                    exc,
                )
                self._client = None
        elif not config.is_databricks_configured:
            logger.warning(
                "Exportación a Databricks en modo degradado local: faltan credenciales o "
                "EXPORTER_ENABLED=false. Los ficheros Parquet permanecerán en %s.",
                config.local_spool_dir,
            )

    def upload_artifact(self, artifact: ParquetBatchArtifact) -> bool:
        """Sube un Parquet al Unity Catalog Volume reintentando ante fallos transitorios."""
        if self._client is None or not self._config.databricks_volume_path:
            return False

        remote_path = f"{self._config.databricks_volume_path}/{artifact.relative_path}"
        uploaded = self._upload_with_retries(artifact.local_path, remote_path)
        if uploaded:
            self._finalize_local_file(artifact.local_path, artifact.relative_path)
        return uploaded

    def drain_spool(self, spool_dir: Path) -> int:
        """Recorre el spool local y reintenta la subida de cualquier Parquet pendiente."""
        if self._client is None or not self._config.databricks_volume_path:
            return 0

        archived_root = (spool_dir / "archived").resolve()
        uploaded_count = 0
        for local_file in sorted(spool_dir.rglob("*.parquet")):
            if archived_root in local_file.resolve().parents:
                continue
            rel_path = local_file.relative_to(spool_dir).as_posix()
            remote_path = f"{self._config.databricks_volume_path}/{rel_path}"
            if self._upload_with_retries(local_file, remote_path):
                uploaded_count += 1
                self._finalize_local_file(local_file, rel_path)
            else:
                break
        return uploaded_count

    def _finalize_local_file(self, local_path: Path, relative_path: str) -> None:
        """Elimina o archiva fuera del spool un archivo ya confirmado en Databricks."""
        if not self._config.keep_local_copy:
            self._safe_unlink(local_path)
            return

        archived_target = self._config.local_spool_dir / "archived" / relative_path
        archived_target.parent.mkdir(parents=True, exist_ok=True)
        try:
            local_path.replace(archived_target)
        except OSError:
            logger.warning("No se pudo mover %s al directorio archived.", local_path)

    def _upload_with_retries(self, local_path: Path, remote_path: str) -> bool:
        """Ejecuta la subida con backoff exponencial y jitter para aislar fallos de red."""
        assert self._client is not None
        for attempt in range(1, self._config.max_retries + 1):
            try:
                with local_path.open("rb") as payload_stream:
                    self._client.files.upload(
                        file_path=remote_path,
                        contents=payload_stream,
                        overwrite=True,
                    )
                logger.info("Subido Parquet a Unity Catalog Volume: %s", remote_path)
                return True
            except Exception as exc:
                if attempt >= self._config.max_retries:
                    logger.error(
                        "Fallo persistente subiendo %s tras %d intentos; se conserva en spool: %s",
                        remote_path,
                        attempt,
                        exc,
                    )
                    return False
                delay = self._config.retry_base_delay_seconds * (2 ** (attempt - 1))
                jitter = random.uniform(0.0, delay * 0.25)
                logger.warning(
                    "Error transitorio subiendo %s (intento %d/%d): %s. Reintentando en %.2fs.",
                    remote_path,
                    attempt,
                    self._config.max_retries,
                    exc,
                    delay + jitter,
                )
                self._sleep_fn(delay + jitter)
        return False

    @staticmethod
    def _safe_unlink(path: Path) -> None:
        """Elimina un fichero del spool ignorando errores si ya fue borrado."""
        try:
            path.unlink(missing_ok=True)
        except OSError:
            logger.debug("No se pudo eliminar el archivo temporal %s.", path)
