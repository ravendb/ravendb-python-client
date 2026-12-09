# todo: DatabaseChanges class
from __future__ import annotations

import datetime
import math
import time
from typing import Any, Callable, Dict, List, TYPE_CHECKING, Optional, Union

from ravendb.documents.operations.definitions import OperationExceptionResult
from ravendb.documents.operations.patch import PatchStatus
from ravendb.exceptions.exception_dispatcher import ExceptionDispatcher
from ravendb.http.raven_command import RavenCommand
from ravendb.primitives.exceptions import OperationCancelledException
from ravendb.tools.utils import Utils
from ravendb.documents.operations.misc import GetOperationStateOperation

if TYPE_CHECKING:
    from ravendb.documents.conventions import DocumentConventions
    from ravendb.http.request_executor import RequestExecutor
    from ravendb.changes.database_changes import DatabaseChanges


class Operation:
    def __init__(
        self,
        request_executor: "RequestExecutor",
        changes: Optional[Callable[[], "DatabaseChanges"]],
        conventions: "DocumentConventions",
        key: int,
        node_tag: str = None,
    ):
        self.__request_executor = request_executor
        self.__conventions = conventions
        self.__key = key
        self.node_tag = node_tag

    def fetch_operations_status(self) -> dict:
        command = self._get_operation_state_command(self.__conventions, self.__key, self.node_tag)
        self.__request_executor.execute_command(command)

        return command.result

    def _get_operation_state_command(
        self, conventions: "DocumentConventions", key: int, node_tag: str = None
    ) -> RavenCommand[dict]:
        return GetOperationStateOperation.GetOperationStateCommand(self.__key, node_tag)

    def wait_for_completion(self, timeout: Optional[datetime.timedelta] = None) -> None:
        """Blocks until the operation finishes. Given a timeout, raises TimeoutError once it runs out."""
        self._wait_for_completion_result(timeout)

    def _wait_for_completion_result(self, timeout: Optional[datetime.timedelta] = None) -> Optional[dict]:
        """
        The same wait, handing back the result the server reported. Kept separate so
        wait_for_completion goes on returning nothing, which is what callers expect.
        """
        deadline = None if timeout is None else time.monotonic() + timeout.total_seconds()
        while True:
            status = self.fetch_operations_status()
            operation_status = status.get("Status")

            if operation_status == "Completed":
                return status.get("Result")
            elif operation_status == "Canceled":
                raise OperationCancelledException()
            elif operation_status == "Faulted":
                result = status.get("Result")
                exception_result: OperationExceptionResult = Utils.initialize_object(
                    result, OperationExceptionResult, True
                )
                schema = ExceptionDispatcher.ExceptionSchema(
                    self.__request_executor.url, exception_result.type, exception_result.message, exception_result.error
                )
                raise ExceptionDispatcher.get(schema, exception_result.status_code)

            remaining = math.inf if deadline is None else deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(f"Did not get a reply for operation '{self.__key}'.")

            time.sleep(min(0.5, remaining))


class BulkOperationResult:
    """
    What a delete or patch by query did. Read it off the finished operation:

        operation = store.operations.send_async(DeleteByQueryOperation("from Orders where Freight > 100"))
        result = operation.wait_for_completion()
        print(result.total)

    The details hold one entry per document, and only when QueryOperationOptions.retrieve_details asked for them.
    """

    class PatchDetails:
        def __init__(
            self,
            id_: Optional[str] = None,
            change_vector: Optional[str] = None,
            status: Optional[PatchStatus] = None,
        ):
            self.id = id_
            self.change_vector = change_vector
            self.status = status

        @classmethod
        def from_json(cls, json_dict: Dict[str, Any]) -> BulkOperationResult.PatchDetails:
            return cls(json_dict["Id"], json_dict["ChangeVector"], PatchStatus(json_dict["Status"]))

    class DeleteDetails:
        def __init__(self, id_: Optional[str] = None, etag: Optional[int] = None):
            self.id = id_
            self.etag = etag

        @classmethod
        def from_json(cls, json_dict: Dict[str, Any]) -> BulkOperationResult.DeleteDetails:
            return cls(json_dict["Id"], json_dict["Etag"])

    def __init__(
        self,
        total: int = 0,
        documents_processed: int = 0,
        attachments_processed: int = 0,
        counters_processed: int = 0,
        time_series_processed: int = 0,
        query: Optional[str] = None,
        message: Optional[str] = None,
        details: Optional[List[Union[BulkOperationResult.PatchDetails, BulkOperationResult.DeleteDetails]]] = None,
    ):
        self.total = total
        self.documents_processed = documents_processed
        self.attachments_processed = attachments_processed
        self.counters_processed = counters_processed
        self.time_series_processed = time_series_processed
        self.query = query
        self.message = message
        self.details = details if details is not None else []

    @classmethod
    def from_json(cls, json_dict: Dict[str, Any]) -> BulkOperationResult:
        return cls(
            json_dict["Total"],
            json_dict.get("DocumentsProcessed", 0),
            json_dict.get("AttachmentsProcessed", 0),
            json_dict.get("CountersProcessed", 0),
            json_dict.get("TimeSeriesProcessed", 0),
            json_dict.get("Query"),
            json_dict.get("Message"),
            [
                (cls.PatchDetails if "Status" in detail else cls.DeleteDetails).from_json(detail)
                for detail in json_dict.get("Details") or []
            ],
        )


class BulkOperation(Operation):
    """A delete or patch by query, whose result is a typed BulkOperationResult."""

    def wait_for_completion(self, timeout: Optional[datetime.timedelta] = None) -> BulkOperationResult:
        return BulkOperationResult.from_json(self._wait_for_completion_result(timeout))
