from datetime import UTC, datetime

# Leave room for time zone conversion at the upper end of the database range.
RETRY_AT_MAX = datetime(9999, 1, 1, tzinfo=UTC)
ACTIVE_STATE_LEASE_SECONDS = 60
