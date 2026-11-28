"""Dispatchers — one per channel.

Each dispatcher implements `BaseDispatcher.send(notification)` and is responsible
for marshalling the persisted `Notification` row into a channel-specific payload.
"""
from .base import BaseDispatcher
from .email import EmailDispatcher
from .in_app import InAppDispatcher
from .telegram import TelegramDispatcher

__all__ = [
    "BaseDispatcher",
    "EmailDispatcher",
    "InAppDispatcher",
    "TelegramDispatcher",
]
