"""Short-lived proof and routing index; no chat transcripts or attachment data.

The compact rows live in the existing integrity-checked protection snapshot.
The lookup index is derived in memory; only metadata survives a confirmed
checkpoint. Telegram remains the authority on actions and current membership.
"""
from collections import defaultdict
import heapq
import os
import time

TTL = 48 * 3600
# Resource budget, not a group limit. Keep the snapshot below its upload limit.
try:
    MAX_ROWS = max(1000, min(100000, int(os.getenv("OK_OBSERVATION_MAX_ROWS", "30000"))))
except ValueError:
    MAX_ROWS = 30000


class Observations:
    def __init__(self):
        self.rows = None
        self.by_proof = defaultdict(set)
        self.expiry = []

    def bind(self, state, now=None):
        if state is None:
            return False
        rows = state.setdefault("observation_index_v1", {})
        if not isinstance(rows, dict):
            return False  # Fail closed; never overwrite a malformed backup.
        if rows is not self.rows:
            self.rows = rows
            self.by_proof.clear()
            self.expiry.clear()
            for key, row in list(rows.items()):
                if not self.valid(key, row):
                    rows.pop(key, None)
                    continue
                self._add(key, row)
        self.prune(now)
        return True

    @staticmethod
    def valid(key, row):
        try:
            cid, mid = map(int, key.split(":"))
            uid, stamp, proof, tenant = row
            return (cid != 0 and mid > 0 and type(uid) is int and uid > 0
                    and type(stamp) is int and stamp > 0
                    and isinstance(proof, str) and len(proof) == 64
                    and all(c in "0123456789abcdef" for c in proof)
                    and (tenant is None or isinstance(tenant, (str, int))))
        except (ValueError, TypeError, AttributeError):
            return False

    def _add(self, key, row):
        self.by_proof[(row[0], row[2])].add(key)
        heapq.heappush(self.expiry, (row[1], key))

    def remove(self, key):
        if self.rows is None:
            return False
        row = self.rows.pop(key, None)
        if row is None:
            return False
        keys = self.by_proof.get((row[0], row[2]))
        if keys is not None:
            keys.discard(key)
            if not keys:
                self.by_proof.pop((row[0], row[2]), None)
        return True

    def prune(self, now=None):
        now = time.time() if now is None else now
        evicted = 0
        while self.expiry:
            stamp, key = self.expiry[0]
            if stamp > now - TTL and len(self.rows) <= MAX_ROWS:
                break
            heapq.heappop(self.expiry)
            row = self.rows.get(key)
            if row and row[1] == stamp:
                if stamp > now - TTL:
                    evicted += 1
                self.remove(key)
        # Bound stale heap entries from edits/duplicate updates.
        if len(self.expiry) > 2 * len(self.rows) + 1024:
            self.expiry = [(row[1], key) for key, row in self.rows.items()]
            heapq.heapify(self.expiry)
        return evicted

    def remember(self, state, source, now=None):
        if not self.bind(state, now) or source.get("sender_kind") != "user":
            return False, 0
        cid, mid = source["chat_id"], source["message_id"]
        group = state.get("groups", {}).get(str(cid))
        if not isinstance(group, dict):
            return False, 0
        key = f"{cid}:{mid}"
        row = [source["user_id"], source["date"], source["proof"], group.get("tenant_id")]
        if not self.valid(key, row) or self.rows.get(key) == row:
            return False, 0
        self.remove(key)
        self.rows[key] = row
        self._add(key, row)
        return True, self.prune(now)

    def source(self, state, key, generation):
        if not self.bind(state):
            return None
        row = self.rows.get(key)
        if not row:
            return None
        cid, mid = map(int, key.split(":"))
        uid, stamp, proof, tenant = row
        group = state.get("groups", {}).get(str(cid))
        if not isinstance(group, dict) or group.get("tenant_id") != tenant:
            return None
        return {"chat_id": cid, "message_id": mid, "user_id": uid,
                "sender_kind": "user", "sender_chat_id": None, "date": stamp,
                "proof": proof, "seen_at": stamp, "generation": generation,
                "restored_observation": True, "tenant_id": tenant}

    def matching(self, state, uid, proof, generation):
        if not self.bind(state):
            return {}
        return {key: source for key in tuple(self.by_proof.get((uid, proof), ()))
                if (source := self.source(state, key, generation)) is not None}
