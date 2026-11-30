"""Gestión y persistencia del identificador de misión entre eventos y reinicios."""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from pathlib import Path

MET_RESET_EPSILON: float = 1e-5


class MissionTracker:
    """Asigna un mission_id trazable y rota automáticamente al detectar reinicio de MET."""

    def __init__(self, state_dir: Path, mission_id_override: str | None = None) -> None:
        """Inicializa el tracker restaurando el estado previo del spool si existe."""
        self._state_file = state_dir / "mission_state.json"
        self._mission_id_override = mission_id_override
        self._current_mission_id: str | None = mission_id_override
        self._last_mission_time: float | None = None
        state_dir.mkdir(parents=True, exist_ok=True)
        if self._mission_id_override is None:
            self._load_state()

    @property
    def current_mission_id(self) -> str | None:
        """Devuelve el identificador de misión activo actualmente."""
        return self._current_mission_id

    def resolve_mission_id(self, mission_time: float, event_timestamp: float) -> str:
        """Determina el mission_id para el evento actual detectando reinicios de vuelo."""
        if self._mission_id_override is not None:
            self._last_mission_time = mission_time
            return self._mission_id_override

        is_new_mission = self._current_mission_id is None or (
            self._last_mission_time is not None
            and mission_time < (self._last_mission_time - MET_RESET_EPSILON)
        )
        if is_new_mission:
            self._current_mission_id = self._generate_mission_id(event_timestamp)

        self._last_mission_time = mission_time
        self._save_state()
        assert self._current_mission_id is not None
        return self._current_mission_id

    @staticmethod
    def _generate_mission_id(event_timestamp: float) -> str:
        """Genera un identificador único legible con marca temporal UTC y sufijo UUID."""
        ts_str = datetime.fromtimestamp(event_timestamp, tz=timezone.utc).strftime(
            "%Y%m%dT%H%M%SZ"
        )
        short_id = uuid.uuid4().hex[:8]
        return f"mission_{ts_str}_{short_id}"

    def _load_state(self) -> None:
        """Restaura el último mission_id y MET desde disco si el fichero es válido."""
        if not self._state_file.exists():
            return
        try:
            payload = json.loads(self._state_file.read_text(encoding="utf-8"))
            mission_id = payload.get("mission_id")
            last_met = payload.get("last_mission_time")
            if isinstance(mission_id, str) and mission_id:
                self._current_mission_id = mission_id
            if isinstance(last_met, (int, float)):
                self._last_mission_time = float(last_met)
        except (OSError, json.JSONDecodeError, ValueError):
            return

    def _save_state(self) -> None:
        """Persiste atómicamente el estado actual de misión en disco."""
        payload = {
            "mission_id": self._current_mission_id,
            "last_mission_time": self._last_mission_time,
        }
        tmp_file = self._state_file.with_suffix(".tmp")
        tmp_file.write_text(json.dumps(payload), encoding="utf-8")
        tmp_file.replace(self._state_file)
