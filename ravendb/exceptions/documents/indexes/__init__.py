from ravendb.exceptions.raven_exceptions import RavenException


class IndexDoesNotExistException(RavenException):
    pass


class IndexAlreadyExistException(RavenException):
    pass


class IndexCreationException(RavenException):
    pass


class IndexDeletionException(RavenException):
    pass


class IndexInvalidException(RavenException):
    pass


class PendingRollingIndexException(RavenException):
    pass
