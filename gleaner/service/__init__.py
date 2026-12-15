"""Shared clients for reading one page, video or ranking at a time."""

from ._http import ApiError
from .bilibili import BilibiliService
from .evocalrank import EvocalrankService

__all__ = ["ApiError", "BilibiliService", "EvocalrankService"]
