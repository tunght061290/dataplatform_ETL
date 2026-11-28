"""Custom exceptions — Sprint F1."""
from app.core.exceptions import AppException


class NotificationError(AppException):
    """Base notification error."""

    status_code = 500


class NotFoundError(NotificationError):
    status_code = 404


class TelegramConfigError(NotificationError):
    status_code = 400


class SubscriptionMatrixNotFound(NotificationError):
    status_code = 404


class DispatchError(NotificationError):
    """Raised by individual dispatchers when channel send fails.

    By default treated as **transient** — `NotificationService._dispatch_with_retry`
    will retry up to 3× with backoff.
    """

    status_code = 502


# [P0 #6 2026-05-25] Permanent vs transient classification.
#
# Retry storms on credentials-revoked / bot-blocked / chat-blocked accounts
# burned SMTP relay quota at the 2026-05-24 silent outage post-mortem (we
# saw ~3000 failed retries against 5 dead Telegram chat IDs in 1h). Mark
# *Permanent* anywhere the next 30 seconds can't fix the symptom: bad
# token, blocked user, malformed payload, missing email address, etc.
#
# Transient (= default DispatchError): network blip, 5xx upstream,
# timeout, SMTP greylisting — retry is worth it.
class PermanentDispatchError(DispatchError):
    """Channel send failed in a way retries cannot fix (auth, blocked, malformed).

    `_dispatch_with_retry` will record one failed attempt + audit + give up
    immediately — no backoff loop, no waste of SMTP relay quota.
    """
