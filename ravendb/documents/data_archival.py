from enum import Enum


class ArchivedDataProcessingBehavior(Enum):
    """
    Which documents a task processes with respect to data archival.
    """

    EXCLUDE_ARCHIVED = "ExcludeArchived"
    INCLUDE_ARCHIVED = "IncludeArchived"
    ARCHIVED_ONLY = "ArchivedOnly"

    def __str__(self) -> str:
        return self.value
