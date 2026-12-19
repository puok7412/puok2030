"""Verified cold pages in the existing Telegram backup destination.

Hot records remain readable until upload verification AND durable manifest
commit succeed. No new storage service or final lifetime pattern count.
"""
import asyncio
from collections import OrderedDict
import copy
import hashlib
import json
import time

HOT_INCIDENTS = 384
HOT_MODELS = 600
HOT_ENTRIES = 1000
PAGE_RECORDS = 96
MAX_PAGE_BYTES = 2*1024*1024


def _encode_archive_document(document):
    raw = json.dumps(
        document, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode()
    return raw, hashlib.sha256(raw).hexdigest()


class ProtectionRecords:
    def __init__(self, protection):
        self.p, self.h = protection, protection.h
        self.cache = OrderedDict()
        self.lock = asyncio.Lock()
        self.decode_lock = asyncio.Lock()
        self.retry_at = 0
        self.worker = None

    def request(self, bot):
        state = self.p.state()
        if (not state or self.lock.locked() or self.h["_release_locked"]() or time.monotonic()<self.retry_at
                or not self.h.get("_upload_protection_archive") or (self.worker and not self.worker.done())):
            return
        if (len(state.get("incidents", {}))>HOT_INCIDENTS or len(state["models"])>HOT_MODELS
                or len(self.p.knowledge()["entries"])>HOT_ENTRIES):
            self.worker = self.h["_background_task"](self.sweep(bot), service=True)

    async def sweep(self, bot):
        while await self.archive(bot):
            await asyncio.sleep(0)

    def metadata(self):
        return self.p.initialized().setdefault("record_archives", [])

    def validate(self):
        refs = (self.p.state() or {}).get("record_archives", [])
        if not isinstance(refs, list):
            raise ValueError("Invalid protection archive manifest")
        for ref in refs:
            if (not isinstance(ref, dict) or not isinstance(ref.get("file_id"), str)
                    or not isinstance(ref.get("sha256"), str) or len(ref["sha256"]) != 64
                    or type(ref.get("size")) is not int or not 0<ref["size"]<=MAX_PAGE_BYTES
                    or not isinstance(ref.get("cases"), list) or not isinstance(ref.get("lookups"), str)
                    or not isinstance(ref.get("groups"), list) or not isinstance(ref.get("ids"), str)):
                raise ValueError("Invalid protection archive reference")
            for row in ref["cases"]:
                if not isinstance(row, list) or len(row)!=7 or not isinstance(row[0], str) or type(row[1]) is not int or any(type(n) is not int or n not in (0, 1) for n in row[4:]):
                    raise ValueError("Invalid protection case summary")
        return True

    def exclusions(self):
        return self.p.initialized().setdefault("record_archive_exclusions", {})

    def summaries(self):
        from protection_console import case_facts, case_stamp
        hot = (self.p.state() or {}).get("incidents", {})
        excluded = self.exclusions()
        seen = set(hot)
        for ref in reversed(self.metadata()):
            for row in ref["cases"]:
                if row[0] not in seen and excluded.get(row[0]) != ref["sha256"]:
                    seen.add(row[0])
                    yield [row[0], self._canonical(row[1]), *row[2:]]
        for iid, item in hot.items():
            yield [iid, self._canonical(item["chat_id"]), case_stamp(item), item.get("message_id", 0), *case_facts(item)]

    def _canonical(self, cid):
        state = self.h.get("global_settings", {}).get("group_protection", {})
        aliases = state.get("migration_aliases", {}) if isinstance(state, dict) else {}
        seen = set()
        while str(cid) in aliases:
            if cid in seen:
                raise ValueError("cyclic group migration")
            seen.add(cid)
            cid = aliases[str(cid)]
            if type(cid) is not int or cid >= 0:
                raise ValueError("invalid group migration")
        return cid

    def _remap_view(self, item):
        if not isinstance(item, dict) or type(item.get("chat_id")) is not int:
            return item
        old = item["chat_id"]
        new = self._canonical(old)
        if new != old:
            item.setdefault("original_chat_id", old)
            item["chat_id"] = new
            if isinstance(item.get("source"), dict):
                item["source"]["generation"] = -1
        return item

    def cached(self, kind, key):
        override = (self.p.state() or {}).get("record_overrides", {}).get(f"{kind}:{key}")
        for page in reversed(tuple(self.cache.values())):
            value = page.get(kind, {}).get(key)
            if value:
                return self._remap_view({**copy.deepcopy(value), **(override or {})})
        return None

    def view(self, data):
        overrides = (self.p.state() or {}).get("record_overrides", {})
        return {**data, **{kind: {key: {**copy.deepcopy(value), **overrides.get(f"{kind}:{key}", {})}
                                for key, value in data[kind].items()} for kind in ("models", "entries")}}

    async def _bounded_cpu(self, fn, *args):
        # A cancelled caller waits for the bounded work to finish before the
        # slot is released: cancelled to_thread jobs cannot pile up unseen.
        async with self.decode_lock:
            task = asyncio.create_task(asyncio.to_thread(fn, *args))
            try:
                return await asyncio.shield(task)
            except asyncio.CancelledError:
                await task
                raise

    async def _view_async(self, data):
        result = await self._bounded_cpu(copy.deepcopy, data)
        # Re-read corrections after the thread finishes; stale corrections
        # must never authorize a classification or overwrite a newer decision.
        overrides = (self.p.state() or {}).get("record_overrides", {})
        for kind in ("models", "entries"):
            for key, value in result[kind].items():
                value.update(overrides.get(f"{kind}:{key}", {}))
                self._remap_view(value)
        for value in result.get("incidents", {}).values():
            self._remap_view(value)
        for value in result.get("events", []):
            self._remap_view(value)
        return result

    def override(self, kind, key, **changes):
        self.p.initialized().setdefault("record_overrides", {}).setdefault(f"{kind}:{key}", {}).update(changes)

    async def load(self, bot, ref):
        digest = ref["sha256"]
        if digest in self.cache:
            self.cache.move_to_end(digest)
            return await self._view_async(self.cache[digest])
        raw = await self.h["_download_file_bytes"](bot, ref["file_id"])
        if len(raw) != ref["size"] or len(raw)>MAX_PAGE_BYTES or hashlib.sha256(raw).hexdigest()!=digest:
            raise ValueError("Protection records checksum mismatch")
        data = await self._bounded_cpu(json.loads, raw)
        if data.get("schema") != "ok-protection-records-v1" or any(not isinstance(data.get(k), dict) for k in ("incidents", "models", "entries")):
            raise ValueError("Invalid protection archive")
        if set(data["incidents"]) != {row[0] for row in ref["cases"]}:
            raise ValueError("Archive incident index mismatch")
        self.cache[digest] = data
        while len(self.cache)>2:
            self.cache.popitem(last=False)
        return await self._view_async(data)

    async def incident(self, bot, iid, *, activate=True):
        state = self.p.state() or {}
        if iid in state.get("incidents", {}):
            return state["incidents"][iid]
        ref = next((ref for ref in reversed(self.metadata()) if f"|{iid}|" in ref["ids"]), None)
        if not ref or self.exclusions().get(iid) == ref["sha256"]:
            return None
        data = await self.load(bot, ref)
        # Another callback may have restored or corrected this case during I/O.
        state = self.p.state() or {}
        if iid in state.get("incidents", {}):
            return state["incidents"][iid]
        if self.exclusions().get(iid) == ref["sha256"]:
            return None
        item = copy.deepcopy(data["incidents"][iid])
        if activate:
            # Exception overlay prevents double counting across hot/cold pages.
            state.setdefault("incidents", {})[iid] = item
            self.exclusions()[iid] = ref["sha256"]
            self.p._durable_knowledge_index_key = None
        return item

    async def restore_notices(self, bot, cid, limit=5):
        """Recall bounded durable outbox entries without retaining cold bodies."""
        seen = set()
        chosen = []
        hot = (self.p.state() or {}).get("incidents", {})
        for ref in reversed(self.metadata()):
            for row in ref["cases"]:
                iid = row[0]
                if iid in seen:
                    continue
                seen.add(iid)
                if (self._canonical(row[1]) == cid and iid not in hot and self.exclusions().get(iid) != ref["sha256"]
                        and f"|{iid}|" in ref.get("notice_ids", "")):
                    chosen.append((iid, ref))
                    if len(chosen)>=limit: break
            if len(chosen)>=limit: break
        for iid, ref in chosen:
            data = await self.load(bot, ref)
            await self.incident(bot, iid)
            events = (self.p.state() or {})["events"]
            for event in data.get("events", []):
                if event.get("incident_id") == iid and not any(current.get("incident_id") == iid for current in events):
                    events.append(copy.deepcopy(event))
        return len(chosen)

    async def classification_view(self, bot, sample, models, knowledge):
        from group_protection import learning_fingerprint, learning_template_fingerprint
        keys = [sample.get("exact_fingerprint"), learning_fingerprint(sample), learning_template_fingerprint(sample)]
        keys = [key[:24] for key in keys if key]
        bands = {f"{offset}:{value[offset:offset+4]}" for value in sample.get("visual_hashes", ()) for offset in (0, 4, 8, 12)}
        candidates = [ref for ref in reversed(self.metadata()) if any(f"|{key}|" in ref["lookups"] for key in keys)
                      or any(f"|{band}|" in ref.get("visual_bands", "") for band in bands)]
        if not candidates:
            return models, knowledge
        extended, entries = dict(models), dict(knowledge.get("entries", {}))
        # Exact/template index narrows reads; candidate resemblance still passes
        # all local contextual guards. Never silently bless an unreadable page.
        for ref in candidates:
            data = await self.load(bot, ref)
            for kind, destination in (("models", extended), ("entries", entries)):
                for key, value in data[kind].items():
                    if key not in destination:
                        override = (self.p.state() or {}).get("record_overrides", {}).get(f"{kind}:{key}", {})
                        destination[key] = {**value, **override}
        return extended, {**knowledge, "entries": entries}

    async def report_state(self, bot, scope=None, *, report_only=False):
        state = self.p.state() or {}
        merged = {iid: item for iid, item in state.get("incidents", {}).items()
                  if scope is None or item.get("chat_id") in scope}
        models = dict(state.get("models", {}))
        entries = {} if report_only else dict(self.p.knowledge().get("entries", {}))
        events = [event for event in state.get("events", [])
                  if scope is None or isinstance(event, dict) and event.get("incident_id") in merged]
        seen_events = {json.dumps(event, sort_keys=True, ensure_ascii=False) for event in events if isinstance(event, dict)}
        excluded = self.exclusions()
        for ref in reversed(self.metadata()):
            if scope is not None and not {self._canonical(cid) for cid in ref["groups"]} & set(scope):
                continue
            data = await self.load(bot, ref)
            included = set()
            for iid, item in data["incidents"].items():
                if iid not in merged and excluded.get(iid) != ref["sha256"] and (scope is None or item["chat_id"] in scope):
                    merged[iid] = item
                    included.add(iid)
            for event in data.get("events", []):
                iid = event.get("incident_id") if isinstance(event, dict) else None
                if iid in included:
                    event_key = json.dumps(event, sort_keys=True, ensure_ascii=False)
                    if event_key not in seen_events:
                        events.append(event)
                        seen_events.add(event_key)
            for key, model in data["models"].items():
                models.setdefault(key, model)
            if not report_only:
                for key, entry in data["entries"].items():
                    entries.setdefault(key, entry)
        if report_only:
            return {"incidents": merged, "models": models, "events": events}
        return {**state, "incidents": merged, "models": models, "events": events, "knowledge": {**self.p.knowledge(), "entries": entries}}

    async def archive(self, bot, *, force=False, exclude=()):
        if self.lock.locked() or time.monotonic()<self.retry_at or not self.h.get("_upload_protection_archive") or self.h["_release_locked"]():
            return False
        async with self.lock:
            state = self.p.state()
            if not state:
                return False
            knowledge = self.p.knowledge()
            incidents, models, entries = state.get("incidents", {}), state["models"], knowledge["entries"]
            if not force and len(incidents)<=HOT_INCIDENTS and len(models)<=HOT_MODELS and len(entries)<=HOT_ENTRIES:
                return False
            # Never move a record while its action/notification is in flight.
            busy = {iid for iid, lock in self.p.decision_locks.items() if lock.locked()} | set(exclude)
            from group_protection import incident_pending
            candidates = sorted((item for iid, item in incidents.items() if iid not in busy
                                 and not incident_pending(item)
                                 and item.get("status") != "processing" and not item.get("pending_operation")),
                                key=lambda item: (item.get("at", 0), item["id"]))[:PAGE_RECORDS]
            selected = {item["id"]: copy.deepcopy(item) for item in candidates}
            observed = copy.deepcopy(selected)
            remaining = {iid: item for iid, item in incidents.items() if iid not in selected}
            referenced = {item.get("model") for item in remaining.values()} | {item.get("sample_ref") for item in remaining.values()}
            movable_models = {key: copy.deepcopy(value) for key, value in list(models.items()) if key not in referenced
                              and (force or len(models)>HOT_MODELS)}
            movable_models = dict(list(movable_models.items())[:PAGE_RECORDS])
            movable_entries = {key: copy.deepcopy(value) for key, value in list(entries.items())
                               if value.get("source_incident") not in remaining and (force or len(entries)>HOT_ENTRIES)}
            movable_entries = dict(list(movable_entries.items())[:PAGE_RECORDS])
            if not any((selected, movable_models, movable_entries)):
                return False
            # Preserve sample bodies in the same page, independently of later
            # model pruning or cache eviction. Pending cases never lose text.
            for item in selected.values():
                if not item.get("sample"):
                    item["sample"] = copy.deepcopy(self.p.incident_sample(item))
            selected_events = [copy.deepcopy(event) for event in state["events"] if event.get("incident_id") in selected]
            document = {"schema": "ok-protection-records-v1", "incidents": selected, "models": movable_models, "entries": movable_entries,
                        "events": selected_events}
            raw, digest = await self._bounded_cpu(_encode_archive_document, document)
            if len(raw)>MAX_PAGE_BYTES:
                self.retry_at = time.monotonic()+60
                return False
            from protection_console import case_facts, case_stamp
            ref = {"sha256": digest, "size": len(raw), "at": time.time(),
                   "ids": "|"+"|".join(selected)+"|", "groups": sorted({item["chat_id"] for item in selected.values()}),
                   "notice_ids": "|"+"|".join(event["incident_id"] for event in selected_events if not event.get("notice_closed"))+"|",
                   "cases": [[iid, item["chat_id"], case_stamp(item), item.get("message_id", 0), *case_facts(item)] for iid, item in selected.items()],
                   "model_ids": "|"+"|".join(movable_models)+"|", "entry_ids": "|"+"|".join(movable_entries)+"|"}
            lookups = set()
            for value in [*movable_models.values(), *movable_entries.values()]:
                for key in ("fingerprint", "exact_fingerprint", "learned_fingerprint", "template_fingerprint"):
                    if value.get(key): lookups.add(value[key][:24])
            ref["lookups"] = "|"+"|".join(sorted(lookups))+"|"
            visual_bands = {f"{offset}:{value[offset:offset+4]}" for model in movable_models.values() for value in model.get("visual_hashes", ()) for offset in (0, 4, 8, 12)}
            ref["visual_bands"] = "|"+"|".join(sorted(visual_bands))+"|"
            try:
                uploaded = await self.h["_upload_protection_archive"](bot, raw, ref["sha256"])
                if not uploaded or not uploaded.get("file_id"):
                    raise ValueError("Unconfirmed protection archive upload")
                ref.update(uploaded)
                # Recheck after I/O; do not archive a record changed in flight.
                if self.p.state() is not state or any(incidents.get(iid) != value for iid, value in observed.items()):
                    return False
                if [event for event in state["events"] if event.get("incident_id") in selected] != selected_events:
                    return False
                if any(self.p.decision_locks.get(iid) is not None
                       and self.p.decision_locks[iid].locked() for iid in selected):
                    return False
                originals = {"incidents": {key: incidents[key] for key in selected},
                             "models": {key: models[key] for key in movable_models},
                             "entries": {key: entries[key] for key in movable_entries}}
                if any(models.get(key) != value for key, value in movable_models.items()) or any(entries.get(key) != value for key, value in movable_entries.items()):
                    return False
                self.metadata().append(ref)
                for source, keys in ((incidents, selected), (models, movable_models), (entries, movable_entries)):
                    for key in keys: source.pop(key, None)
                excluded = {key: self.exclusions().pop(key) for key in selected if key in self.exclusions()}
                previous_events = list(state["events"])
                state["events"][:] = [event for event in state["events"] if event.get("incident_id") not in selected]
                knowledge["revision"] += 1
                self.p._durable_knowledge_index_key = None
                try:
                    committed = await self.p.persist(bot)
                except Exception as exc:
                    self.h["logger"].warning("protection_records_commit type=%s", type(exc).__name__)
                    committed = False
                if not committed:
                    self.metadata().remove(ref)
                    incidents.update(originals["incidents"])
                    models.update(originals["models"])
                    entries.update(originals["entries"])
                    self.exclusions().update(excluded)
                    current_events = list(state["events"])
                    event_keys = {json.dumps(event, sort_keys=True, ensure_ascii=False) for event in current_events}
                    state["events"][:] = [event for event in previous_events
                                           if event.get("incident_id") in selected
                                           and json.dumps(event, sort_keys=True, ensure_ascii=False) not in event_keys] + current_events
                    self.p._durable_knowledge_index_key = None
                    await self.h["save_state_async"]()
                    return False
                self.cache[ref["sha256"]] = document
                while len(self.cache)>2: self.cache.popitem(last=False)
                # Small process-local locks for closed records need no lifetime retention.
                for iid in selected: self.p.decision_locks.pop(iid, None)
                return True
            except Exception as exc:
                self.retry_at = time.monotonic()+60
                self.h["logger"].warning("protection_records_archive type=%s", type(exc).__name__)
                return False
