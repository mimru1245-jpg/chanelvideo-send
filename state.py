"""Per-admin active mode: None | 'api' | 'custom'.

Root app.py owns mode switching. api_mode.py and custom_mode.py only run
their handlers when their own mode is active, so the two never conflict.
"""
from config import ADMIN_IDS

_modes: dict[int, str] = {}


def is_admin(user_id: int | None) -> bool:
    return bool(user_id) and user_id in ADMIN_IDS


def get_mode(user_id: int | None) -> str | None:
    return _modes.get(user_id) if user_id else None


def set_mode(user_id: int, mode: str | None) -> None:
    if mode:
        _modes[user_id] = mode
    else:
        _modes.pop(user_id, None)


def mode_is(mode: str):
    """aiogram filter predicate: message sender is in this mode."""
    def _check(message) -> bool:
        user = getattr(message, "from_user", None)
        return bool(user) and _modes.get(user.id) == mode
    return _check
