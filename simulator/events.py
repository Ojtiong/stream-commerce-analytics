from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4


@dataclass
class Event:
    event_id: str
    event_type: str
    user_id: str
    session_id: str
    timestamp: str
    properties: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def create_event(
    event_type: str,
    user_id: str,
    session_id: str,
    properties: dict[str, Any] | None = None,
) -> Event:
    return Event(
        event_id=str(uuid4()),
        event_type=event_type,
        user_id=user_id,
        session_id=session_id,
        timestamp=datetime.now(timezone.utc).isoformat(),
        properties=properties or {},
    )
