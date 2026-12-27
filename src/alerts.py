"""M5 - Identify recently published articles for the StreamWatch NEW badge."""
from datetime import datetime, timedelta, timezone


def is_new(article, hours=24):
    """Return True if an article has a valid publication date within the last `hours`.

    The app supplies a dictionary whose `published` value is normally a
    timezone-aware datetime in UTC. Missing or invalid dates are not new.
    """
    if not isinstance(article, dict):
        return False

    published = article.get("published")
    if published is None:
        return False

    try:
        # Support pandas Timestamp and other datetime-like values.
        if hasattr(published, "to_pydatetime"):
            published = published.to_pydatetime()
        if not isinstance(published, datetime):
            return False
        if published.tzinfo is None:
            published = published.replace(tzinfo=timezone.utc)
        published = published.astimezone(timezone.utc)

        now = datetime.now(timezone.utc)
        age = now - published
        return timedelta(0) <= age <= timedelta(hours=hours)
    except (TypeError, ValueError, OverflowError):
        return False
