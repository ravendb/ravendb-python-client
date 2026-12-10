from ravendb.exceptions.raven_exceptions import RavenException


class AttachmentDoesNotExistException(RavenException):
    pass


class InvalidAttachmentRangeException(RavenException):
    pass
