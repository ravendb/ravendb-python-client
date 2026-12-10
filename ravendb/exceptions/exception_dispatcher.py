from __future__ import annotations

import http
import os
from datetime import timedelta

from typing import Dict, Optional

from ravendb.exceptions.cluster import CommandExecutionException, NodeIsPassiveException, NoLeaderException
from ravendb.exceptions.commercial import LicenseActivationException, LicenseLimitException, LimitType
from ravendb.exceptions.compilation import CompilationException
from ravendb.exceptions.corax import NotImplementedInCoraxException, NotSupportedInCoraxException
from ravendb.exceptions.database import (
    BackupAlreadyRunningException,
    DatabaseConcurrentLoadTimeoutException,
    DatabaseDisabledException,
    DatabaseIdleException,
    DatabaseLoadFailureException,
    DatabaseLoadTimeoutException,
    DatabaseNotRelevantException,
    DatabaseRestoringException,
    DatabaseSchemaErrorException,
)
from ravendb.exceptions.documents import (
    DocumentCollectionMismatchException,
    DocumentConflictException,
    DocumentDoesNotExistException,
)
from ravendb.exceptions.documents.analyzers import AnalyzerDoesNotExistException
from ravendb.exceptions.documents.attachments import AttachmentDoesNotExistException, InvalidAttachmentRangeException
from ravendb.exceptions.documents.bulkinsert import (
    BulkInsertAbortedException,
    BulkInsertClientException,
    BulkInsertInvalidOperationException,
    BulkInsertProtocolViolationException,
)
from ravendb.exceptions.documents.compilation import (
    AnalyzerCompilationException,
    IndexCompilationException,
    SorterCompilationException,
)
from ravendb.exceptions.documents.counters import CounterOverflowException
from ravendb.exceptions.documents.indexes import (
    IndexAlreadyExistException,
    IndexCreationException,
    IndexDeletionException,
    IndexDoesNotExistException,
    IndexInvalidException,
    PendingRollingIndexException,
)
from ravendb.exceptions.documents.patching import JavaScriptException, JavaScriptParseException
from ravendb.exceptions.documents.revisions import RevisionsDisabledException
from ravendb.exceptions.documents.sorters import SorterDoesNotExistException
from ravendb.exceptions.exceptions import (
    AllTopologyNodesDownException,
    AuthenticationException,
    AuthorizationException,
    CertificateNameMismatchException,
    DatabaseDoesNotExistException,
    DocumentUnderActiveMigrationException,
    InsufficientTransportLayerProtectionException,
    InvalidNetworkTopologyException,
    LegacyReplicationViolationException,
    RavenTimeoutException,
    RequestedNodeUnavailableException,
    SecurityException,
    SubscriptionChangeVectorUpdateConcurrencyException,
    SubscriptionClosedException,
    SubscriptionConnectionDownException,
    SubscriptionCreationException,
    SubscriptionDoesNotBelongToNodeException,
    SubscriptionDoesNotExistException,
    SubscriptionException,
    SubscriptionInUseException,
    SubscriptionInvalidStateException,
    SubscriptionNameException,
    UnsuccessfulFileAccessException,
    UnsuccessfulRequestException,
)
from ravendb.exceptions.raven_exceptions import (
    AiAgentParameterCollisionException,
    AiException,
    BadRequestException,
    BadResponseException,
    ClientVersionMismatchException,
    ClusterTransactionConcurrencyException,
    CompareExchangeInvalidKeyException,
    CompareExchangeKeyTooBigException,
    ConcurrencyException,
    ConflictException,
    IndexCompactionInProgressException,
    InsufficientQuotaException,
    InvalidQueryException,
    MissingAiAgentParameterException,
    QueryToolFailedException,
    PortInUseException,
    RateLimitException,
    RavenException,
    RefusedToAnswerException,
    ReplicationHubNotFoundException,
    SchemaValidationException,
    TooManyRequestsException,
    TooManyTokensException,
    UnsuccessfulAiRequestException,
    UnsupportedAiQueryParameterException,
)
from ravendb.exceptions.routing import RouteNotFoundException
from ravendb.exceptions.server import ServerLoadFailureException
from ravendb.exceptions.sharding import (
    ExecutionForShardException,
    NotSupportedInShardingException,
    ShardedBatchBehaviorViolationException,
    ShardedPatchBehaviorViolationException,
    ShardMismatchException,
)

# Every exception type the server can name in an error response.
_EXCEPTION_TYPES = (
    RavenException,
    BadRequestException,
    BadResponseException,
    ClientVersionMismatchException,
    CompareExchangeInvalidKeyException,
    CompareExchangeKeyTooBigException,
    ConflictException,
    ConcurrencyException,
    ClusterTransactionConcurrencyException,
    InvalidQueryException,
    RavenTimeoutException,
    ReplicationHubNotFoundException,
    SchemaValidationException,
    # AI
    AiException,
    RefusedToAnswerException,
    UnsuccessfulAiRequestException,
    TooManyRequestsException,
    RateLimitException,
    InsufficientQuotaException,
    TooManyTokensException,
    MissingAiAgentParameterException,
    QueryToolFailedException,
    UnsupportedAiQueryParameterException,
    AiAgentParameterCollisionException,
    # cluster
    CommandExecutionException,
    NodeIsPassiveException,
    NoLeaderException,
    # commercial
    LicenseActivationException,
    LicenseLimitException,
    PortInUseException,
    # compilation
    CompilationException,
    AnalyzerCompilationException,
    IndexCompilationException,
    SorterCompilationException,
    # Corax
    NotImplementedInCoraxException,
    NotSupportedInCoraxException,
    # database
    BackupAlreadyRunningException,
    DatabaseConcurrentLoadTimeoutException,
    DatabaseDisabledException,
    DatabaseDoesNotExistException,
    DatabaseIdleException,
    DatabaseLoadFailureException,
    DatabaseLoadTimeoutException,
    DatabaseNotRelevantException,
    DatabaseRestoringException,
    DatabaseSchemaErrorException,
    # documents
    AnalyzerDoesNotExistException,
    AttachmentDoesNotExistException,
    BulkInsertAbortedException,
    BulkInsertClientException,
    BulkInsertInvalidOperationException,
    BulkInsertProtocolViolationException,
    CounterOverflowException,
    DocumentCollectionMismatchException,
    DocumentConflictException,
    DocumentDoesNotExistException,
    InvalidAttachmentRangeException,
    JavaScriptException,
    JavaScriptParseException,
    RevisionsDisabledException,
    SorterDoesNotExistException,
    # indexes
    IndexAlreadyExistException,
    IndexCompactionInProgressException,
    IndexCreationException,
    IndexDeletionException,
    IndexDoesNotExistException,
    IndexInvalidException,
    PendingRollingIndexException,
    # subscriptions
    DocumentUnderActiveMigrationException,
    SubscriptionChangeVectorUpdateConcurrencyException,
    SubscriptionClosedException,
    SubscriptionConnectionDownException,
    SubscriptionCreationException,
    SubscriptionDoesNotBelongToNodeException,
    SubscriptionDoesNotExistException,
    SubscriptionException,
    SubscriptionInUseException,
    SubscriptionInvalidStateException,
    SubscriptionNameException,
    # routing, security, server
    RouteNotFoundException,
    SecurityException,
    AuthenticationException,
    AuthorizationException,
    CertificateNameMismatchException,
    InsufficientTransportLayerProtectionException,
    ServerLoadFailureException,
    # sharding
    ExecutionForShardException,
    NotSupportedInShardingException,
    ShardedBatchBehaviorViolationException,
    ShardedPatchBehaviorViolationException,
    ShardMismatchException,
    # not RavenException on the server side either: these are raised wrapped in a RavenException
    AllTopologyNodesDownException,
    InvalidNetworkTopologyException,
    LegacyReplicationViolationException,
    RequestedNodeUnavailableException,
    UnsuccessfulFileAccessException,
    UnsuccessfulRequestException,
)

# The server names the type of an error by its C# class, for example
# "Raven.Client.Exceptions.Documents.DocumentConflictException". The last segment is the class name here.
_EXCEPTION_MAP: Dict[str, type] = {exception_type.__name__: exception_type for exception_type in _EXCEPTION_TYPES}


class ExceptionDispatcher:
    class ExceptionSchema:
        def __init__(self, url: str = None, object_type: str = None, message: str = None, error: str = None):
            self.url = url
            self.type = object_type
            self.message = message
            self.error = error

    @staticmethod
    def get(
        schema: ExceptionDispatcher.ExceptionSchema, code: int, inner: Exception = None, json_body: dict = None
    ) -> RavenException:
        type_as_string = schema.type

        if code == http.HTTPStatus.CONFLICT:
            return ExceptionDispatcher.__get_conflict(schema, json_body)

        error = f"{schema.error}{os.linesep}The server at {schema.url} responded with status code: {code}"

        error_type = ExceptionDispatcher.__get_type(type_as_string)
        if error_type is None:
            return RavenException(error, inner)

        try:
            exception = error_type(error)
        except BaseException as e:
            return RavenException(error, inner)

        if not issubclass(error_type, RavenException):
            return RavenException(error, exception)

        if json_body:
            ExceptionDispatcher.__fill_exception(exception, json_body)

        return exception

    @staticmethod
    def __get_conflict(schema: ExceptionDispatcher.ExceptionSchema, data: Optional[dict]) -> ConflictException:
        type_as_string = schema.type or ""
        if "DocumentConflictException" in type_as_string:
            return DocumentConflictException.from_message(schema.message)

        data = data or {}
        if "ClusterTransactionConcurrencyException" in type_as_string:
            exception = ClusterTransactionConcurrencyException(schema.message)
            violations = data.get("ConcurrencyViolations")
            if violations is not None:
                exception.concurrency_violations = [
                    ClusterTransactionConcurrencyException.ConcurrencyViolation.from_json(violation)
                    for violation in violations
                    if isinstance(violation, dict)
                ]
        else:
            exception = ConcurrencyException(schema.message)

        exception.id = data.get("Id")
        exception.expected_change_vector = data.get("ExpectedChangeVector")
        exception.actual_change_vector = data.get("ActualChangeVector")
        return exception

    @staticmethod
    def __fill_exception(exception: RavenException, data: dict) -> None:
        if isinstance(exception, RateLimitException):
            # StatusCode is always 429 for RateLimitException — set it directly (mirrors C# FillException)
            exception.status_code = 429
            retry_after_raw = data.get("RetryAfter")
            if retry_after_raw:
                try:
                    # RetryAfter is a C# TimeSpan serialized as "hh:mm:ss[.fffffff]"
                    parts = retry_after_raw.split(":")
                    if len(parts) == 3:
                        h, m, s = int(parts[0]), int(parts[1]), float(parts[2])
                        exception.retry_after = timedelta(hours=h, minutes=m, seconds=s)
                    else:
                        exception.retry_after = timedelta(seconds=float(retry_after_raw))
                except Exception:
                    pass
        elif isinstance(exception, UnsuccessfulAiRequestException):
            status_code = data.get("StatusCode")
            if status_code is not None:
                try:
                    exception.status_code = int(status_code)
                except Exception:
                    pass
        elif isinstance(exception, IndexCompilationException):
            exception.index_definition_property = data.get("IndexDefinitionProperty")
            exception.problematic_text = data.get("ProblematicText")
        elif isinstance(exception, RefusedToAnswerException):
            exception.refusal = data.get("Refusal")
            exception.finish_reason = data.get("FinishReason")
        elif isinstance(exception, RavenTimeoutException):
            exception.fail_immediately = bool(data.get("FailImmediately", False))
        elif isinstance(exception, BackupAlreadyRunningException):
            exception.operation_id = data.get("OperationId")
            exception.node_tag = data.get("NodeTag")
        elif isinstance(exception, LicenseLimitException):
            try:
                exception.limit_type = LimitType(data.get("LimitType"))
            except ValueError:
                pass  # no limit named, or one this client does not know

        if isinstance(exception, AiException):
            exception.request_id = data.get("RequestId")

    @staticmethod
    def __get_type(type_as_string: str) -> type:
        if type_as_string == "System.TimeoutException":
            return TimeoutError

        # C# type strings: "Raven.Client.Exceptions[.Namespace].ClassName"
        # Match on the simple class name regardless of namespace depth.
        simple_name = type_as_string.split(".")[-1]
        return _EXCEPTION_MAP.get(simple_name)
