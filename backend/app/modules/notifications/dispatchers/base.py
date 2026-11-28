"""BaseDispatcher — abstract base class for channel dispatchers."""
from __future__ import annotations

from abc import ABC, abstractmethod

from sqlalchemy.ext.asyncio import AsyncSession

from ..models import Notification


class BaseDispatcher(ABC):
    """Interface for a single-channel dispatcher.

    Implementations are stateless (one instance shared) and rely on
    `app.core.config.settings` for credentials.
    """

    channel: str = ""

    def __init__(self, db: AsyncSession):
        self.db = db

    @abstractmethod
    async def send(self, notification: Notification, user) -> None:
        """Send `notification` to `user` over this channel.

        Raises:
            DispatchError: when the channel fails — caller decides retry.
        """
        raise NotImplementedError
