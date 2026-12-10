import http
from typing import Optional
from unittest import TestCase

from ravendb.exceptions.cluster import NoLeaderException, NoLoaderException
from ravendb.exceptions.commercial import LicenseLimitException, LimitType
from ravendb.exceptions.compilation import CompilationException
from ravendb.exceptions.database import BackupAlreadyRunningException
from ravendb.exceptions.documents.bulkinsert import BulkInsertClientException, BulkInsertInvalidOperationException
from ravendb.exceptions.documents.compilation import AnalyzerCompilationException, SorterCompilationException
from ravendb.exceptions.documents.patching import JavaScriptException, JavaScriptParseException
from ravendb.exceptions.exception_dispatcher import ExceptionDispatcher
from ravendb.exceptions.exceptions import (
    AuthenticationException,
    AuthorizationException,
    CertificateNameMismatchException,
    RavenTimeoutException,
    SecurityException,
    SubscriptionDoesNotExistException,
    SubscriptionException,
)
from ravendb.exceptions.raven_exceptions import (
    ClusterTransactionConcurrencyException,
    ConcurrencyException,
    RavenException,
)

# The exception types of the C# client, by namespace. An error response names one of them.
# Four more exist that only a client raises: ChangeProcessingException, NonUniqueObjectException,
# SubscriberErrorException and SubscriptionMessageTypeException.
_EXCEPTION_TYPES_OF_THE_SERVER = {
    "Raven.Client.Exceptions": "AiAgentParameterCollisionException AiException AllTopologyNodesDownException "
    "BadRequestException BadResponseException ClientVersionMismatchException ClusterTransactionConcurrencyException "
    "CompareExchangeInvalidKeyException CompareExchangeKeyTooBigException ConcurrencyException ConflictException "
    "InsufficientQuotaException InvalidNetworkTopologyException InvalidQueryException "
    "LegacyReplicationViolationException MissingAiAgentParameterException QueryToolFailedException "
    "RateLimitException RavenException RavenTimeoutException RefusedToAnswerException "
    "ReplicationHubNotFoundException RequestedNodeUnavailableException TooManyRequestsException "
    "TooManyTokensException UnsuccessfulAiRequestException UnsuccessfulFileAccessException "
    "UnsuccessfulRequestException UnsupportedAiQueryParameterException",
    "Raven.Client.Exceptions.Cluster": "CommandExecutionException NoLeaderException NodeIsPassiveException",
    "Raven.Client.Exceptions.Commercial": "LicenseActivationException LicenseLimitException PortInUseException",
    "Raven.Client.Exceptions.Compilation": "CompilationException",
    "Raven.Client.Exceptions.Corax": "NotImplementedInCoraxException NotSupportedInCoraxException",
    "Raven.Client.Exceptions.Database": "BackupAlreadyRunningException DatabaseConcurrentLoadTimeoutException "
    "DatabaseDisabledException DatabaseDoesNotExistException DatabaseIdleException DatabaseLoadFailureException "
    "DatabaseLoadTimeoutException DatabaseNotRelevantException DatabaseRestoringException "
    "DatabaseSchemaErrorException",
    "Raven.Client.Exceptions.Documents": "DocumentCollectionMismatchException DocumentConflictException "
    "DocumentDoesNotExistException",
    "Raven.Client.Exceptions.Documents.Analyzers": "AnalyzerDoesNotExistException",
    "Raven.Client.Exceptions.Documents.Attachments": "AttachmentDoesNotExistException InvalidAttachmentRangeException",
    "Raven.Client.Exceptions.Documents.BulkInsert": "BulkInsertAbortedException BulkInsertClientException "
    "BulkInsertInvalidOperationException BulkInsertProtocolViolationException",
    "Raven.Client.Exceptions.Documents.Compilation": "AnalyzerCompilationException IndexCompilationException "
    "SorterCompilationException",
    "Raven.Client.Exceptions.Documents.Counters": "CounterOverflowException",
    "Raven.Client.Exceptions.Documents.Indexes": "IndexAlreadyExistException IndexCompactionInProgressException "
    "IndexCreationException IndexDeletionException IndexDoesNotExistException IndexInvalidException "
    "PendingRollingIndexException",
    "Raven.Client.Exceptions.Documents.Patching": "JavaScriptException JavaScriptParseException",
    "Raven.Client.Exceptions.Documents.Revisions": "RevisionsDisabledException",
    "Raven.Client.Exceptions.Documents.Sorters": "SorterDoesNotExistException",
    "Raven.Client.Exceptions.Documents.Subscriptions": "DocumentUnderActiveMigrationException "
    "SubscriptionChangeVectorUpdateConcurrencyException SubscriptionClosedException "
    "SubscriptionConnectionDownException SubscriptionCreationException SubscriptionDoesNotBelongToNodeException "
    "SubscriptionDoesNotExistException SubscriptionException SubscriptionInUseException "
    "SubscriptionInvalidStateException SubscriptionNameException",
    "Raven.Client.Exceptions.Routing": "RouteNotFoundException",
    "Raven.Client.Exceptions.SchemaValidation": "SchemaValidationException",
    "Raven.Client.Exceptions.Security": "AuthenticationException AuthorizationException "
    "CertificateNameMismatchException InsufficientTransportLayerProtectionException SecurityException",
    "Raven.Client.Exceptions.Server": "ServerLoadFailureException",
    "Raven.Client.Exceptions.Sharding": "ExecutionForShardException NotSupportedInShardingException "
    "ShardMismatchException ShardedBatchBehaviorViolationException ShardedPatchBehaviorViolationException",
}

# These do not derive from RavenException, so they come wrapped in one.
_WRAPPED_EXCEPTION_TYPES = {
    "AllTopologyNodesDownException",
    "InvalidNetworkTopologyException",
    "LegacyReplicationViolationException",
    "RequestedNodeUnavailableException",
    "UnsuccessfulFileAccessException",
    "UnsuccessfulRequestException",
}


def _dispatch(
    type_as_string: str, code: int = http.HTTPStatus.INTERNAL_SERVER_ERROR, json_body: Optional[dict] = None
) -> RavenException:
    schema = ExceptionDispatcher.ExceptionSchema(
        url="http://localhost:8080",
        object_type=type_as_string,
        message="no leader",
        error="no leader",
    )
    schema.type = type_as_string
    return ExceptionDispatcher.get(schema, code, json_body=json_body)


class TestExceptionDispatcher(TestCase):
    def test_no_leader_from_the_server_is_typed(self):
        # The map was keyed on "NoLoaderException", which the server never sends, so a real
        # no-leader failure arrived as a plain RavenException.
        exception = _dispatch("Raven.Client.Exceptions.Cluster.NoLeaderException")

        self.assertIsInstance(exception, NoLeaderException)

    def test_the_old_misspelled_name_is_still_importable(self):
        self.assertIs(NoLeaderException, NoLoaderException)

    def test_an_unknown_type_stays_a_raven_exception(self):
        exception = _dispatch("Raven.Client.Exceptions.Cluster.SomethingElseException")

        self.assertIs(RavenException, type(exception))

    def test_every_exception_type_of_the_server_is_typed(self):
        for namespace, names in _EXCEPTION_TYPES_OF_THE_SERVER.items():
            for name in names.split():
                with self.subTest(name):
                    exception = _dispatch(f"{namespace}.{name}")

                    self.assertIsInstance(exception, RavenException)
                    if name in _WRAPPED_EXCEPTION_TYPES:
                        self.assertIs(RavenException, type(exception))
                        exception = exception.cause
                    self.assertEqual(name, type(exception).__name__)
                    self.assertIn("no leader", str(exception))

    def test_exception_types_derive_from_the_same_types_as_on_the_server(self):
        for exception_type, base_type in (
            (JavaScriptParseException, JavaScriptException),
            (ClusterTransactionConcurrencyException, ConcurrencyException),
            (AnalyzerCompilationException, CompilationException),
            (SorterCompilationException, CompilationException),
            (BulkInsertInvalidOperationException, BulkInsertClientException),
            (CertificateNameMismatchException, AuthenticationException),
            (AuthenticationException, SecurityException),
            (AuthorizationException, SecurityException),
            (SecurityException, RavenException),
            (SubscriptionDoesNotExistException, SubscriptionException),
            (SubscriptionException, RavenException),
            (RavenTimeoutException, RavenException),
        ):
            with self.subTest(exception_type.__name__):
                self.assertTrue(issubclass(exception_type, base_type))


class TestConflictExceptions(TestCase):
    def test_concurrency_exception_tells_which_document_and_change_vectors(self):
        exception = _dispatch(
            "Raven.Client.Exceptions.ConcurrencyException",
            http.HTTPStatus.CONFLICT,
            {"Id": "users/1", "ExpectedChangeVector": "A:1-abc", "ActualChangeVector": "A:2-abc"},
        )

        self.assertIs(ConcurrencyException, type(exception))
        self.assertEqual("users/1", exception.id)
        self.assertEqual("A:1-abc", exception.expected_change_vector)
        self.assertEqual("A:2-abc", exception.actual_change_vector)

    def test_conflict_without_details_is_a_concurrency_exception(self):
        exception = _dispatch("Raven.Client.Exceptions.ConcurrencyException", http.HTTPStatus.CONFLICT)

        self.assertIs(ConcurrencyException, type(exception))
        self.assertIsNone(exception.id)
        self.assertIsNone(exception.expected_change_vector)
        self.assertIsNone(exception.actual_change_vector)

    def test_cluster_transaction_conflict_lists_its_violations(self):
        exception = _dispatch(
            "Raven.Client.Exceptions.ClusterTransactionConcurrencyException",
            http.HTTPStatus.CONFLICT,
            {
                "Id": None,
                "ExpectedChangeVector": None,
                "ActualChangeVector": None,
                "ConcurrencyViolations": [
                    {"Type": "CompareExchange", "Id": "usernames/john", "Expected": 0, "Actual": 8},
                    {"Type": "Document", "Id": "users/1", "Expected": 3, "Actual": 5},
                ],
            },
        )

        self.assertIsInstance(exception, ClusterTransactionConcurrencyException)
        self.assertIsInstance(exception, ConcurrencyException)
        first, second = exception.concurrency_violations
        self.assertEqual(ClusterTransactionConcurrencyException.ViolationOnType.COMPARE_EXCHANGE, first.type)
        self.assertEqual(("usernames/john", 0, 8), (first.id, first.expected, first.actual))
        self.assertEqual(ClusterTransactionConcurrencyException.ViolationOnType.DOCUMENT, second.type)
        self.assertEqual(("users/1", 3, 5), (second.id, second.expected, second.actual))

    def test_cluster_transaction_conflict_without_violations(self):
        exception = _dispatch(
            "Raven.Client.Exceptions.ClusterTransactionConcurrencyException", http.HTTPStatus.CONFLICT, {}
        )

        self.assertIsInstance(exception, ClusterTransactionConcurrencyException)
        self.assertIsNone(exception.concurrency_violations)


class TestExceptionDetails(TestCase):
    def test_timeout_tells_whether_to_fail_immediately(self):
        exception = _dispatch("Raven.Client.Exceptions.RavenTimeoutException", json_body={"FailImmediately": True})

        self.assertIsInstance(exception, RavenTimeoutException)
        self.assertTrue(exception.fail_immediately)
        self.assertFalse(_dispatch("Raven.Client.Exceptions.RavenTimeoutException").fail_immediately)

    def test_backup_already_running_tells_the_operation_and_the_node(self):
        exception = _dispatch(
            "Raven.Client.Exceptions.Database.BackupAlreadyRunningException",
            json_body={"OperationId": 7, "NodeTag": "B"},
        )

        self.assertIsInstance(exception, BackupAlreadyRunningException)
        self.assertEqual(7, exception.operation_id)
        self.assertEqual("B", exception.node_tag)

    def test_license_limit_tells_which_limit(self):
        type_as_string = "Raven.Client.Exceptions.Commercial.LicenseLimitException"

        exception = _dispatch(type_as_string, http.HTTPStatus.PAYMENT_REQUIRED, {"LimitType": "QueueSink"})
        self.assertIsInstance(exception, LicenseLimitException)
        self.assertEqual(LimitType.QUEUE_SINK, exception.limit_type)

        exception = _dispatch(type_as_string, http.HTTPStatus.PAYMENT_REQUIRED, {"LimitType": "SomethingNew"})
        self.assertIsInstance(exception, LicenseLimitException)
        self.assertIsNone(exception.limit_type)
