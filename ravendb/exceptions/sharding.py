from ravendb.exceptions.raven_exceptions import RavenException


class ExecutionForShardException(RavenException):
    pass


class NotSupportedInShardingException(RavenException):
    pass


class ShardMismatchException(RavenException):
    pass


class ShardedBatchBehaviorViolationException(RavenException):
    pass


class ShardedPatchBehaviorViolationException(RavenException):
    pass
