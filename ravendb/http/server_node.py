from enum import Enum
from typing import Optional, TYPE_CHECKING

if TYPE_CHECKING:
    from ravendb.http.topology import ClusterTopology


class ServerNode:
    class Role(Enum):
        NONE = "None"
        PROMOTABLE = "Promotable"
        MEMBER = "Member"
        REHAB = "Rehab"

        def __str__(self):
            return self.value

    def __init__(
        self,
        url: str,
        database: Optional[str] = None,
        cluster_tag: Optional[str] = None,
        server_role: Optional[Role] = None,
    ):
        self.url = url
        self.database = database
        self.cluster_tag = cluster_tag
        self.server_role = server_role
        self.__last_server_version_check = 0
        self.__last_server_version: str = None

    def __eq__(self, other) -> bool:
        if self is other:
            return True
        if other is None or type(self) is not type(other):
            return False
        return self.url == other.url and self.database == other.database

    def __hash__(self) -> int:
        return hash((self.url, self.database))

    @property
    def last_server_version(self) -> str:
        return self.__last_server_version

    def to_json(self) -> dict:
        return {
            "Url": self.url,
            "Database": self.database,
            "ClusterTag": self.cluster_tag,
            "ServerRole": self.server_role.value if self.server_role is not None else None,
        }

    @classmethod
    def from_json(cls, json_dict: dict) -> "ServerNode":
        role = json_dict.get("ServerRole")
        return cls(
            json_dict.get("Url"),
            json_dict.get("Database"),
            json_dict.get("ClusterTag"),
            cls.Role(role) if role else None,
        )

    @classmethod
    def create_from(cls, topology: "ClusterTopology"):
        nodes = []
        if topology is None:
            return nodes

        for key, value in topology.members.items():
            server_node = cls(value, cluster_tag=key)
            nodes.append(server_node)

        for key, value in topology.watchers.items():
            server_node = cls(value, cluster_tag=key)
            nodes.append(server_node)

        return nodes

    def should_update_server_version(self) -> bool:
        if self.last_server_version is None or self.__last_server_version_check > 100:
            return True

        self.__last_server_version_check += 1
        return False

    def update_server_version(self, server_version: str):
        self.__last_server_version = server_version
        self.__last_server_version_check = 0

    def discard_server_version(self) -> None:
        self.__last_server_version = None
        self.__last_server_version_check = 0
