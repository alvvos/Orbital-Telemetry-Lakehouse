"""Escritura determinista de micro-lotes de telemetría en formato Parquet con esquema estricto."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Protocol

import pyarrow as pa
import pyarrow.parquet as pq

from lakehouse_exporter.contracts import TELEMETRY_ARROW_SCHEMA


@dataclass(frozen=True)
class ParquetBatchArtifact:
    """Describe un archivo Parquet generado en el spool local y su ruta relativa destino."""

    local_path: Path
    relative_path: str
    mission_id: str
    row_count: int


class BatchWriter(Protocol):
    """Interfaz para serializar micro-lotes planos a almacenamiento intermedio."""

    def write_batch(
        self, rows: list[dict[str, Any]], mission_id: str
    ) -> ParquetBatchArtifact:
        """Escribe un micro-lote tipado y devuelve sus metadatos de localización."""


class ParquetBatchWriter:
    """Serializa lotes validados a Parquet Snappy con esquema PyArrow explícito."""

    def __init__(self, spool_dir: Path) -> None:
        """Prepara el directorio de spool local y el contador secuencial de archivos."""
        self._spool_dir = spool_dir
        self._spool_dir.mkdir(parents=True, exist_ok=True)
        self._sequence = 0

    def write_batch(
        self, rows: list[dict[str, Any]], mission_id: str
    ) -> ParquetBatchArtifact:
        """Valida filas contra TELEMETRY_ARROW_SCHEMA y las persiste de forma atómica."""
        if not rows:
            raise ValueError("No se puede serializar un micro-lote Parquet vacío.")

        self._sequence += 1
        first_ts = rows[0]["event_timestamp"]
        if not isinstance(first_ts, datetime):
            first_ts = datetime.now(tz=timezone.utc)
        dt_partition = first_ts.astimezone(timezone.utc).strftime("%Y-%m-%d")
        ts_compact = datetime.now(tz=timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")

        relative_path = (
            f"mission_id={mission_id}/dt={dt_partition}/"
            f"telemetry_{mission_id}_{ts_compact}_{self._sequence:06d}.parquet"
        )
        local_path = self._spool_dir / relative_path
        local_path.parent.mkdir(parents=True, exist_ok=True)

        table = pa.Table.from_pylist(rows, schema=TELEMETRY_ARROW_SCHEMA)
        tmp_path = local_path.with_suffix(".parquet.tmp")
        pq.write_table(
            table,
            tmp_path,
            compression="snappy",
            use_deprecated_int96_timestamps=False,
        )
        tmp_path.replace(local_path)

        return ParquetBatchArtifact(
            local_path=local_path,
            relative_path=relative_path,
            mission_id=mission_id,
            row_count=len(rows),
        )
