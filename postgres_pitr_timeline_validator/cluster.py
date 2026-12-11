"""Node and residual-connection fencing registry."""

from __future__ import annotations

from .errors import FenceViolationError
from .models import Connection, ConnectionState, Node, NodeState, NodeRole


class ClusterRegistry:
    def __init__(self) -> None:
        self.nodes: dict[str, Node] = {}
        self.connections: dict[str, Connection] = {}
        self.fence_events: list[dict[str, object]] = []
        self.rejected_writes: list[dict[str, object]] = []

    def register_node(self, node: Node) -> Node:
        self.nodes[node.node_id] = node
        return node

    def register_connection(self, connection: Connection) -> Connection:
        self.connections[connection.connection_id] = connection
        return connection

    def fence_node(self, node_id: str, *, reason: str = "PITR timeline fencing") -> int:
        node = self.nodes[node_id]
        node.state = NodeState.FENCED
        node.fence_epoch += 1
        for connection in self.connections.values():
            if connection.node_id == node_id:
                connection.state = ConnectionState.FENCED
        event = {"node_id": node_id, "fence_epoch": node.fence_epoch, "reason": reason}
        self.fence_events.append(event)
        return node.fence_epoch

    def authorize_write(self, connection_id: str, lsn: int) -> None:
        connection = self.connections.get(connection_id)
        if connection is None:
            raise FenceViolationError(f"Unknown connection {connection_id}", details={"connection_id": connection_id})
        node = self.nodes.get(connection.node_id)
        if node is None:
            raise FenceViolationError(
                f"Connection {connection_id} belongs to unknown node {connection.node_id}",
                details={"connection_id": connection_id, "node_id": connection.node_id},
            )
        stale = (
            connection.state is not ConnectionState.ACTIVE
            or node.state is NodeState.FENCED
            or connection.epoch != node.fence_epoch
        )
        if stale:
            connection.state = ConnectionState.FENCED
            record = {
                "connection_id": connection_id,
                "node_id": node.node_id,
                "attempted_lsn": lsn,
                "connection_epoch": connection.epoch,
                "node_fence_epoch": node.fence_epoch,
                "residual": connection.residual,
            }
            self.rejected_writes.append(record)
            raise FenceViolationError(
                f"Write rejected: node {node.node_id} is fenced and connection {connection_id} is stale",
                details=record,
            )
        connection.last_write_lsn = lsn
        node.current_lsn = max(node.current_lsn, lsn)

    def write_attempt(self, connection_id: str, lsn: int) -> dict[str, object]:
        try:
            self.authorize_write(connection_id, lsn)
        except FenceViolationError as error:
            return {"accepted": False, "error": error.code, "details": error.details}
        return {"accepted": True, "connection_id": connection_id, "lsn": lsn}

    def stats(self) -> dict[str, int]:
        active_connections = sum(1 for connection in self.connections.values() if connection.state is ConnectionState.ACTIVE)
        fenced_nodes = sum(1 for node in self.nodes.values() if node.state is NodeState.FENCED)
        return {
            "nodes": len(self.nodes),
            "connections": len(self.connections),
            "active_connections": active_connections,
            "fenced_nodes": fenced_nodes,
            "rejected_writes": len(self.rejected_writes),
        }
