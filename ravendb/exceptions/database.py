from typing import Optional

from ravendb.exceptions.raven_exceptions import RavenException


class BackupAlreadyRunningException(RavenException):
    def __init__(self, message: str = None, cause: BaseException = None):
        super().__init__(message, cause)
        # Id of the backup operation that is already running
        self.operation_id: Optional[int] = None
        # Tag of the node that runs it
        self.node_tag: Optional[str] = None


class DatabaseConcurrentLoadTimeoutException(RavenException):
    pass


class DatabaseDisabledException(RavenException):
    pass


class DatabaseIdleException(RavenException):
    pass


class DatabaseLoadFailureException(RavenException):
    pass


class DatabaseLoadTimeoutException(RavenException):
    pass


class DatabaseNotRelevantException(RavenException):
    pass


class DatabaseRestoringException(RavenException):
    pass


class DatabaseSchemaErrorException(RavenException):
    pass
