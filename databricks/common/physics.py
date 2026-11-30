"""Constantes astrofísicas y funciones puras de verificación orbital coherentes con el ETL."""

from __future__ import annotations

import math
from dataclasses import dataclass

G0: float = 9.80665


@dataclass(frozen=True)
class CelestialBodyConstants:
    """Parámetros gravitacionales y radio ecuatorial de un cuerpo celeste de KSP."""

    mu: float
    radius: float


BODY_CONSTANTS: dict[str, CelestialBodyConstants] = {
    "Kerbin": CelestialBodyConstants(mu=3.5316000e12, radius=600000.0),
    "Mun": CelestialBodyConstants(mu=6.5138398e10, radius=200000.0),
    "Minmus": CelestialBodyConstants(mu=1.7658000e9, radius=60000.0),
}

DEFAULT_BODY: str = "Kerbin"


def compute_specific_orbital_energy(
    eci_radius_m: float, eci_speed_ms: float, body_name: str
) -> float:
    """Calcula la energía orbital específica Vis-Viva (J/kg) para un estado inercial dado."""
    if eci_radius_m <= 0.0:
        raise ValueError("El radio inercial ECI debe ser estrictamente positivo.")
    body = BODY_CONSTANTS.get(body_name, BODY_CONSTANTS[DEFAULT_BODY])
    return 0.5 * (eci_speed_ms ** 2) - (body.mu / eci_radius_m)


def compute_theoretical_mass_flow(thrust_n: float, specific_impulse_s: float) -> float:
    """Calcula el caudal másico teórico (kg/s) a partir de empuje e impulso específico."""
    if thrust_n <= 0.0 or specific_impulse_s <= 0.0:
        return 0.0
    return thrust_n / (specific_impulse_s * G0)


def compute_tsiolkovsky_delta_v(
    total_mass_kg: float, dry_mass_kg: float, specific_impulse_s: float
) -> float:
    """Calcula la capacidad de maniobra delta-v restante según la ecuación de Tsiolkovsky."""
    if total_mass_kg <= dry_mass_kg or dry_mass_kg <= 0.0 or specific_impulse_s <= 0.0:
        return 0.0
    return specific_impulse_s * G0 * math.log(total_mass_kg / dry_mass_kg)
