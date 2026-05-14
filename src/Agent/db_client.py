# Agent/db_client.py
from __future__ import annotations

import copy
import uuid
from typing import Any, Dict, Optional


class TxContext:
    def __init__(self, tx_id: str, snapshot: Dict[str, str]):
        self.tx_id = tx_id
        self.snapshot = snapshot
        self.writes: Dict[str, str] = {}
        self.active = True


class MiniDBClient:
    def __init__(self):
        self._store: Dict[str, str] = {}
        self._tx_map: Dict[str, TxContext] = {}

    def kv_get(self, key: str) -> Optional[str]:
        return self._store.get(key)

    def start(self) -> str:
        tx_id = str(uuid.uuid4())
        snapshot = copy.deepcopy(self._store)
        self._tx_map[tx_id] = TxContext(tx_id, snapshot)
        return tx_id

    def _require_tx(self, tx_id: str) -> TxContext:
        tx = self._tx_map.get(tx_id)
        if tx is None or not tx.active:
            raise RuntimeError(f"invalid or inactive tx_id: {tx_id}")
        return tx

    def get(self, tx_id: str, key: str) -> Optional[str]:
        tx = self._require_tx(tx_id)
        if key in tx.writes:
            return tx.writes[key]
        return self._store.get(key)

    def put(self, tx_id: str, key: str, value: str) -> None:
        tx = self._require_tx(tx_id)
        tx.writes[key] = value

    def commit(self, tx_id: str) -> None:
        tx = self._require_tx(tx_id)
        for key, value in tx.writes.items():
            self._store[key] = value
        tx.active = False
        del self._tx_map[tx_id]

    def rollback(self, tx_id: str) -> None:
        tx = self._require_tx(tx_id)
        tx.active = False
        del self._tx_map[tx_id]

    def dump_all(self) -> Dict[str, Any]:
        return {"ok": True, "data": dict(self._store), "size": len(self._store)}


mini_db = MiniDBClient()
