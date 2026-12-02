"""Excepciones de dominio independientes del framework HTTP."""

from __future__ import annotations


class DomainValidationError(ValueError):
    """Error de validación de negocio o parámetros de formulario."""


class ResourceNotFoundError(LookupError):
    """Error emitido cuando una misión o versión de modelo solicitada no existe."""
