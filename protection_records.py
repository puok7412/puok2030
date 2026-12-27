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


class ProtectionRecords:
    def __init__(self, protection):
        self.p, self.h = protection, protection.h
        self.cache = OrderedDict()
        self.lock = asyncio.Lock()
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

    def summary_overrides(self):
        """Durable metadata-only reconciliation for archived case summaries.

        This never deletes or rewrites archived evidence/knowledge.  It only
        records a verified administrative disposition for legacy summaries
        whose old schema marked them detected but neither processed nor pending.
        """
        return self.p.initialized().setdefault("record_summary_overrides", {})

    def management(self):
        return self.p.initialized().setdefault("record_management", {})

    def is_excluded(self, iid):
        return bool(self.management().get(iid, {}).get("excluded"))

    def reconcile_legacy_summary_gaps(self):
        # Never infer a completed action from missing flags.
        return 0

    @staticmethod
    def normalized_row(row):
        row = list(row)
        detected, processed, pending = map(bool, row[4:7])
        # An ambiguous or incomplete legacy outcome is never a success.
        row[4:7] = [int(detected), int(detected and processed and not pending),
                    int(detected and (pending or not processed))]
        return row

    @staticmethod
    def case_key(row):
        # Missing message IDs cannot identify duplicates.
        return (row[1], row[3]) if row[3] else (row[1], row[0])

    def summaries(self, *, raw=False):
        from protection_console import case_facts, case_stamp
        hot = (self.p.state() or {}).get("incidents", {})
        excluded = self.exclusions()
        seen = set(hot)
        latest = {}
        def add(row):
            if self.is_excluded(row[0]):
                return
            row = self.normalized_row(row)
            key = self.case_key(row)
            if key not in latest or (row[2], row[0]) > (latest[key][2], latest[key][0]):
                latest[key] = row
        for ref in reversed(self.metadata()):
            for original in ref["cases"]:
                iid = original[0]
                if iid in seen or excluded.get(iid) == ref["sha256"]:
                    continue
                seen.add(iid)
                overlay = (self.p.state() or {}).get("record_summary_overrides",{}).get(iid,{})
                if (isinstance(overlay,dict) and overlay.get("kind") == "verified_departure_rc3" and overlay.get("sha256") == ref["sha256"]
                        and original[4] == 1 and original[6] == 1):
                    add([*original[:4],1,1,0])
                else:
                    add(original)
        for iid, item in hot.items():
            add([iid, item["chat_id"], case_stamp(item), item.get("message_id", 0), *case_facts(item)])
        yield from latest.values()

    def cached(self, kind, key):
        override = (self.p.state() or {}).get("record_overrides", {}).get(f"{kind}:{key}")
        for page in reversed(tuple(self.cache.values())):
            value = page.get(kind, {}).get(key)
            if value:
                return {**copy.deepcopy(value), **(override or {})}
        return None

    def view(self, data):
        overrides = (self.p.state() or {}).get("record_overrides", {})
        return {**data, **{kind: {key: {**copy.deepcopy(value), **overrides.get(f"{kind}:{key}", {})}
                                for key, value in data[kind].items()} for kind in ("models", "entries")}}

    def override(self, kind, key, **changes):
        self.p.initialized().setdefault("record_overrides", {}).setdefault(f"{kind}:{key}", {}).update(changes)

    def verified_departed_summaries(self, ref, data):
        from group_protection import departed_case_closed
        # This method is called only with checksum-validated archive data.
        # Digest-bound derived metadata; no mutation of original archive pages.
        if self.h["_release_locked"]():
            return
        overrides = self.summary_overrides()
        for row in ref["cases"]:
            iid = row[0]
            if row[4] and row[6] and departed_case_closed(data["incidents"][iid]):
                overrides[iid] = {"kind":"verified_departure_rc3","sha256":ref["sha256"]}

    async def reconcile_one_departed_page(self, bot):
        if self.h["_release_locked"]():
            return
        checked = self.__dict__.setdefault("_departure_pages_checked",set())
        ref = next((r for r in self.metadata() if r["sha256"] not in checked and any(row[4] and row[6] for row in r["cases"])),None)
        if not ref:
            return
        try:
            await asyncio.wait_for(self.load(bot,ref),timeout=8)
            checked.add(ref["sha256"])
        except Exception as exc:
            self.h["logger"].warning("security_departed_archive_reconcile_failed type=%s",type(exc).__name__)
            # Continue with other pages this session; leave this page intact and
            # eligible for normal verified lazy recall or next startup.
            checked.add(ref["sha256"])

    async def load(self, bot, ref):
        digest = ref["sha256"]
        if digest in self.cache:
            self.cache.move_to_end(digest)
            self.verified_departed_summaries(ref,self.cache[digest])
            return self.view(self.cache[digest])
        raw = await self.h["_download_file_bytes"](bot, ref["file_id"])
        if len(raw) != ref["size"] or len(raw)>MAX_PAGE_BYTES or hashlib.sha256(raw).hexdigest()!=digest:
            raise ValueError("Protection records checksum mismatch")
        data = json.loads(raw)
        if data.get("schema") != "ok-protection-records-v1" or any(not isinstance(data.get(k), dict) for k in ("incidents", "models", "entries")):
            raise ValueError("Invalid protection archive")
        if set(data["incidents"]) != {row[0] for row in ref["cases"]}:
            raise ValueError("Archive incident index mismatch")
        self.verified_departed_summaries(ref,data)
        self.cache[digest] = data
        while len(self.cache)>2:
            self.cache.popitem(last=False)
        return self.view(data)

    async def incident(self, bot, iid, *, activate=True):
        state = self.p.state() or {}
        if iid in state.get("incidents", {}):
            return state["incidents"][iid]
        ref = next((ref for ref in reversed(self.metadata()) if f"|{iid}|" in ref["ids"]), None)
        if not ref or self.exclusions().get(iid) == ref["sha256"]:
            return None
        data = await self.load(bot, ref)
        # Another administrator may have activated this record during download.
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
                if (row[1] == cid and not self.is_excluded(iid) and iid not in hot and self.exclusions().get(iid) != ref["sha256"]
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

    async def knowledge_record(self, bot, kind, key):
        """Recall one exact archived knowledge ID, with checksum and overrides."""
        if kind not in ("models", "entries") or not key:
            return None
        cached = self.cached(kind, key)
        if cached is not None:
            return cached
        field = "model_ids" if kind == "models" else "entry_ids"
        ref = next((r for r in reversed(self.metadata()) if f"|{key}|" in r.get(field, "")), None)
        if ref is None:
            return None
        try:
            data = await self.load(bot, ref)
            return data[kind].get(key)
        except Exception as exc:
            self.h["logger"].warning("knowledge_record_recall_failed kind=%s error=%s", kind, type(exc).__name__)
            return None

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

    async def report_state(self, bot, scope=None, *, incidents_only=False):
        state = self.p.state() or {}
        canonical = {row[0] for row in self.summaries() if scope is None or row[1] in scope}
        merged = {iid:item for iid,item in state.get("incidents", {}).items() if iid in canonical}
        models = {} if incidents_only else dict(state.get("models", {}))
        entries = {} if incidents_only else dict(self.p.knowledge().get("entries", {}))
        excluded = self.exclusions()
        for ref in reversed(self.metadata()):
            if scope is not None and not set(ref["groups"]) & set(scope):
                continue
            data = await self.load(bot, ref)
            for iid, item in data["incidents"].items():
                if iid in canonical and iid not in merged and excluded.get(iid) != ref["sha256"] and (scope is None or item["chat_id"] in scope):
                    merged[iid] = item
            if not incidents_only:
                for key, model in data["models"].items():
                    models.setdefault(key, model)
                for key, entry in data["entries"].items():
                    entries.setdefault(key, entry)
        if incidents_only:
            # Reports never need to retain archived learning models/knowledge in RAM.
            return {**state, "incidents": merged}
        return {**state, "incidents": merged, "models": models, "knowledge": {**self.p.knowledge(), "entries": entries}}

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
            # A pending exact-copy sweep is a durable job. Keep its parent and
            # already-journaled children available until the job is completed.
            pending_sweeps = {iid for iid, item in incidents.items() if item.get("cross_group_phase") == "pending"}
            busy.update(pending_sweeps)
            busy.update(iid for iid, item in incidents.items() if item.get("network_retry_at")
                        and not item.get("cancelled") and not item.get("corrected_decision")
                        and time.time() - item.get("decided_at", item.get("at", 0)) < 48*3600
                        and item.get("network_retry_attempts", 0) < 3)
            busy.update(iid for iid, item in incidents.items() if item.get("cross_group_parent") in pending_sweeps)
            candidates = sorted((item for iid, item in incidents.items() if iid not in busy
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
            # Preserve the evidence body in the same durable page before the
            # original Telegram message can disappear.  This is the canonical
            # evidence copy used by notices after a case moves out of hot RAM.
            for item in selected.values():
                sample = copy.deepcopy(item.get("sample") or self.p.incident_sample(item) or {})
                if sample and not item.get("sample"):
                    item["sample"] = copy.deepcopy(sample)
                if not item.get("evidence_snapshot"):
                    item["evidence_snapshot"] = {
                        "text": str(sample.get("text") or "")[:8192],
                        "analysis_text": str(sample.get("analysis_text") or "")[:2048],
                        "attachments": copy.deepcopy(list(sample.get("attachments") or [])),
                    }
            selected_events = [copy.deepcopy(event) for event in state["events"] if event.get("incident_id") in selected]
            document = {"schema": "ok-protection-records-v1", "incidents": selected, "models": movable_models, "entries": movable_entries,
                        "events": selected_events}
            raw = json.dumps(document, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()
            if len(raw)>MAX_PAGE_BYTES:
                self.retry_at = time.monotonic()+60
                return False
            from protection_console import case_facts, case_stamp
            ref = {"sha256": hashlib.sha256(raw).hexdigest(), "size": len(raw), "at": time.time(),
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
                if not await self.p.persist(bot):
                    self.metadata().pop()
                    incidents.update(originals["incidents"])
                    models.update(originals["models"])
                    entries.update(originals["entries"])
                    self.exclusions().update(excluded)
                    state["events"][:] = previous_events
                    self.h["save_state"](sync=True)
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
