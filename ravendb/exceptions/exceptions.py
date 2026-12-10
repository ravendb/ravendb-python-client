from typing import Optional, Dict

from ravendb.exceptions.raven_exceptions import RavenException


class InvalidOperationException(Exception):
    pass


class NonRecoverableSubscriptionException(Exception):
    pass


class ErrorResponseException(Exception):
    pass


class DocumentDoesNotExistsException(Exception):
    pass


class NonUniqueObjectException(Exception):
    pass


class FetchConcurrencyException(Exception):
    pass


class ArgumentOutOfRangeException(Exception):
    pass


class DatabaseDoesNotExistException(RavenException):
    pass


class SecurityException(RavenException):
    pass


class AuthorizationException(SecurityException):
    pass


class IndexDoesNotExistException(Exception):
    pass


class TimeoutException(Exception):
    pass


class AuthenticationException(SecurityException):
    pass


class CertificateNameMismatchException(AuthenticationException):
    pass


class InsufficientTransportLayerProtectionException(SecurityException):
    pass


class AllTopologyNodesDownException(Exception):
    pass


class UnsuccessfulRequestException(Exception):
    pass


class RequestedNodeUnavailableException(Exception):
    pass


class AggregateException(Exception):
    pass


class NotSupportedException(Exception):
    pass


class AggregateException(Exception):
    pass


class ChangeProcessingException(Exception):
    pass


class ChangeProcessingException(Exception):
    pass


# <---------- Subscription Exceptions ---------->


class SubscriptionException(RavenException):
    pass


class SubscriptionInUseException(SubscriptionException):
    pass


class SubscriptionClosedException(SubscriptionException):
    def __init__(self, *args, can_reconnect: Optional[bool] = None):
        super(SubscriptionClosedException, self).__init__(*args)
        self.can_reconnect = can_reconnect


class SubscriptionInvalidStateException(SubscriptionException):
    pass


class SubscriptionDoesNotExistException(SubscriptionException):
    pass


class SubscriptionDoesNotBelongToNodeException(SubscriptionException):
    def __init__(
        self,
        *args,
        appropriate_node: Optional[str] = None,
        reasons: Dict[str, str] = None,
        register_connection_duration_in_ticks: bool = None,
    ):
        super(SubscriptionDoesNotBelongToNodeException, self).__init__(*args)
        self.appropriate_node = appropriate_node
        self.reasons = reasons
        self.register_connection_duration_in_ticks = register_connection_duration_in_ticks


class SubscriptionChangeVectorUpdateConcurrencyException(SubscriptionException):
    pass


class SubscriptionConnectionDownException(SubscriptionException):
    pass


class SubscriptionCreationException(SubscriptionException):
    pass


class SubscriptionNameException(SubscriptionException):
    pass


class DocumentUnderActiveMigrationException(SubscriptionException):
    pass


class SubscriberErrorException(Exception):
    pass


class InvalidNetworkTopologyException(Exception):
    pass


class SubscriptionMessageTypeException(Exception):
    pass


class RavenTimeoutException(RavenException):
    def __init__(self, message: str = None, cause: BaseException = None):
        super().__init__(message, cause)
        # True when the server says that retrying the request will not help
        self.fail_immediately = False


class LegacyReplicationViolationException(Exception):
    pass


class UnsuccessfulFileAccessException(Exception):
    pass
