from ravendb.exceptions.raven_exceptions import RavenException


class NotImplementedInCoraxException(RavenException):
    pass


class NotSupportedInCoraxException(RavenException):
    pass
