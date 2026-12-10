from __future__ import annotations

from abc import abstractmethod
from datetime import timedelta
from enum import Enum
from typing import Any, Dict, List, Optional


class RavenException(RuntimeError):
    def __init__(self, message: str = None, cause: BaseException = None):
        super(RavenException, self).__init__(message)
        self.cause = cause
        self.reached_leader = None

    @classmethod
    def generic(cls, error: str, json: str):
        return cls(f"{error}. Response: {json}")


class BadResponseException(RavenException):
    def __init__(self, message: str = None, cause: BaseException = None):
        super(BadResponseException, self).__init__(message, cause)


class ConflictException(RavenException):
    @abstractmethod
    def __init__(self, message: str = None, cause: BaseException = None):
        super().__init__(message, cause)


class ConcurrencyException(ConflictException):
    def __init__(self, message: str = None, cause: BaseException = None):
        super().__init__(message, cause)
        # Id of the document the concurrency check failed on
        self.id: Optional[str] = None
        # Change vector the request expected the document to have
        self.expected_change_vector: Optional[str] = None
        # Change vector the document has on the server
        self.actual_change_vector: Optional[str] = None


class ClusterTransactionConcurrencyException(ConcurrencyException):
    """Raised when a cluster-wide transaction fails a concurrency check."""

    class ViolationOnType(Enum):
        DOCUMENT = "Document"
        COMPARE_EXCHANGE = "CompareExchange"

    class ConcurrencyViolation:
        def __init__(
            self,
            violation_type: Optional[ClusterTransactionConcurrencyException.ViolationOnType] = None,
            id_: Optional[str] = None,
            expected: Optional[int] = None,
            actual: Optional[int] = None,
        ):
            # What the check failed on: a document or a compare exchange value
            self.type = violation_type
            # Id of the document, or key of the compare exchange value
            self.id = id_
            # Index the transaction expected
            self.expected = expected
            # Index found on the server
            self.actual = actual

        @classmethod
        def from_json(cls, json_dict: Dict[str, Any]) -> ClusterTransactionConcurrencyException.ConcurrencyViolation:
            violation_type = json_dict.get("Type")
            return cls(
                ClusterTransactionConcurrencyException.ViolationOnType(violation_type) if violation_type else None,
                json_dict.get("Id"),
                json_dict.get("Expected"),
                json_dict.get("Actual"),
            )

    def __init__(self, message: str = None, cause: BaseException = None):
        super().__init__(message, cause)
        self.concurrency_violations: Optional[List[ClusterTransactionConcurrencyException.ConcurrencyViolation]] = None


class BadRequestException(RavenException):
    pass


class InvalidQueryException(RavenException):
    pass


class CompareExchangeInvalidKeyException(RavenException):
    pass


class CompareExchangeKeyTooBigException(RavenException):
    pass


class ClientVersionMismatchException(RavenException):
    def __init__(self, message: Optional[str] = None, cause: Optional[Exception] = None):
        super().__init__(message, cause)


class PortInUseException(RavenException):
    pass


class IndexCompactionInProgressException(RavenException):
    pass


class AiException(RavenException):
    def __init__(self, message: str = None, cause: BaseException = None):
        super().__init__(message, cause)
        self.request_id: Optional[str] = None


class RefusedToAnswerException(AiException):
    def __init__(self, message: str = None):
        super().__init__(message)
        self.refusal: Optional[str] = None
        self.finish_reason: Optional[str] = None


class UnsuccessfulAiRequestException(AiException):
    def __init__(self, message: str = None, status_code: int = 0):
        super().__init__(message)
        self.status_code = status_code


class TooManyRequestsException(UnsuccessfulAiRequestException):
    def __init__(self, message: str = None):
        super().__init__(message, status_code=429)


class RateLimitException(TooManyRequestsException):
    def __init__(self, message: str = None):
        super().__init__(message)
        self.retry_after: Optional[timedelta] = None


class InsufficientQuotaException(TooManyRequestsException):
    pass


class TooManyTokensException(TooManyRequestsException):
    pass


class QueryToolFailedException(AiException):
    """Raised when an agent's query tool could not run the query it was asked for."""

    pass


class UnsupportedAiQueryParameterException(AiException):
    """Raised when a query tool references a parameter whose value is not a scalar, so the query cannot bind it."""

    pass


class AiAgentParameterCollisionException(AiException):
    """Raised when a name is both an agent parameter and an argument of a query tool."""

    pass


class MissingAiAgentParameterException(RavenException):
    pass


class SchemaValidationException(RavenException):
    def __init__(self, message: str = None):
        super().__init__(message)


class ReplicationHubNotFoundException(RavenException):
    def __init__(self, message: str = None, cause: BaseException = None):
        super().__init__(message, cause)
