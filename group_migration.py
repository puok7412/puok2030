"""Conservative Telegram group migration; immutable archive bytes are untouched."""
import asyncio
import copy


def _equivalent_or_absent(mapping, old, new):
    return new not in mapping or mapping.get(old) == mapping.get(new)


def migrate_data(host, protection, old, new):
    if type(old) is not int or type(new) is not int or old >= 0 or new >= 0 or old == new:
        raise ValueError("invalid group ids")
    state = protection.state()
    if state is None and "group_protection" not in host.get("global_settings", {}):
        state = protection.initialized()
    if not state:
        raise ValueError("protection state unavailable")
    aliases = state.setdefault("migration_aliases", {})
    if str(old) in aliases:
        if aliases[str(old)] == new and state.get("migration_completed", {}).get(str(old)) == new:
            return False
        raise ValueError("conflicting or incomplete migration")
    if str(new) in aliases or old == protection.h.get("TG_BACKUP_CHAT_ID") or new == protection.h.get("TG_BACKUP_CHAT_ID"):
        raise ValueError("invalid migration destination")
    groups = state["groups"]
    known = host["known_chats"]
    permissions = host["group_permissions"]
    admins = host["known_chats_admins"]
    if old not in known and str(old) not in groups:
        raise ValueError("unknown source group")
    if str(old) in groups and not _equivalent_or_absent(groups, str(old), str(new)):
        raise ValueError("destination protection settings conflict")
    for mapping in (permissions, admins):
        if old in mapping and not _equivalent_or_absent(mapping, old, new):
            raise ValueError("destination permissions conflict")
    for grant in host["global_settings"].get("protection_access", {}).values():
        scopes = grant.get("groups", {}) if isinstance(grant, dict) else {}
        if str(old) in scopes and not _equivalent_or_absent(scopes, str(old), str(new)):
            raise ValueError("destination delegation conflict")
    restrictions = state.get("restrictions", {})
    for key, value in list(restrictions.items()):
        if key.startswith(f"{old}:"):
            target = f"{new}:" + key.split(":", 1)[1]
            if target in restrictions and restrictions[target] != value:
                raise ValueError("destination restriction conflict")
    for rec in host.get("active_rebroadcasts", {}).values():
        if rec.get("in_flight") and old in rec.get("payload", {}).get("chosen_chats", ()):
            raise ValueError("publication currently in flight")

    aliases[str(old)] = new
    if str(old) in groups:
        groups[str(new)] = copy.deepcopy(groups[str(old)])
        groups[str(old)]["mode"] = "OFF"
        groups[str(old)]["migrated_to"] = new
    for key in ("central_excluded", "cross_group_excluded"):
        excluded = state.get(key, [])
        if str(old) in excluded and str(new) not in excluded:
            excluded.append(str(new))
    if old in known:
        known.setdefault(new, copy.deepcopy(known[old]))
        known[new]["type"] = "supergroup"
        known[old]["migrated_to"] = new
    for mapping in (permissions, admins):
        if old in mapping:
            mapping.setdefault(new, copy.deepcopy(mapping[old]))
    for setting in host.get("admin_settings", {}).values():
        disabled = setting.get("disabled_chats") if isinstance(setting, dict) else None
        if isinstance(disabled, set) and (old in disabled or str(old) in disabled):
            disabled.add(new)
        elif isinstance(disabled, list) and (old in disabled or str(old) in disabled) and new not in disabled:
            disabled.append(new)
    for grant in host["global_settings"].get("protection_access", {}).values():
        scopes = grant.get("groups", {}) if isinstance(grant, dict) else {}
        if str(old) in scopes:
            scopes.setdefault(str(new), copy.deepcopy(scopes[str(old)]))
    for grant in host["global_settings"].get("admin_access_delegates", {}).values():
        scope = grant.get("protection_groups") if isinstance(grant, dict) else None
        if isinstance(scope, list) and (old in scope or str(old) in scope) and new not in scope and str(new) not in scope:
            scope.append(new)
    for bucket in ("temp_grants", "start_tokens"):
        for grant in host.get(bucket, {}).values():
            if isinstance(grant, dict) and grant.get("chat_id") == old:
                grant["original_chat_id"] = old
                grant["chat_id"] = new
    for session in host.get("sessions", {}).values():
        for field in ("chosen_chats", "allowed_chats"):
            values = getattr(session, field, None)
            if isinstance(values, set) and old in values:
                values.discard(old)
                values.add(new)
    for key in list(restrictions):
        if key.startswith(f"{old}:"):
            target = f"{new}:" + key.split(":", 1)[1]
            record = restrictions.pop(key)
            record.setdefault("original_chat_id", old)
            record["chat_id"] = new
            restrictions[target] = record
    for name in ("incidents", "models"):
        for item in state.get(name, {}).values():
            _remap_record(item, old, new)
    knowledge = state.get("knowledge") or {}
    for name in ("entries", "auto_entries"):
        for item in knowledge.get(name, {}).values():
            _remap_record(item, old, new)
    for event in state.get("events", []):
        _remap_record(event, old, new)
    for rec in host.get("active_rebroadcasts", {}).values():
        chosen = rec.get("payload", {}).get("chosen_chats")
        if isinstance(chosen, list) and old in chosen:
            chosen[:] = list(dict.fromkeys(new if cid == old else cid for cid in chosen))
    state.setdefault("migration_completed", {})[str(old)] = new
    return True


def _remap_record(item, old, new):
    if isinstance(item, dict) and item.get("chat_id") == old:
        item.setdefault("original_chat_id", old)
        item["chat_id"] = new
        if isinstance(item.get("source"), dict):
            item["source"]["generation"] = -1


async def migrate(host, protection, bot, old, new):
    async with protection.migration_lock:
        if host["_release_locked"]():
            raise RuntimeError("release locked")
        protection.migration_pending.update((old, new))
        protection.generation += 1
        protection.armed.discard(old)
        protection.armed.discard(new)
        try:
            # Historical approval always takes this lock before per-case locks.
            async with protection.decision_locks.setdefault("__historical_batch__", asyncio.Lock()):
                async with protection.records.lock:
                    acquired = []
                    try:
                        while True:
                            items = (protection.state() or {}).get("incidents", {})
                            locks = [protection.decision_locks.setdefault(iid, asyncio.Lock())
                                     for iid, item in items.items() if item.get("chat_id") == old]
                            missing = [lock for lock in locks if lock not in acquired]
                            if not missing:
                                break
                            for lock in missing:
                                await asyncio.wait_for(lock.acquire(), timeout=20)
                                acquired.append(lock)
                        if host["_release_locked"]():
                            raise RuntimeError("release locked during migration")
                        changed = migrate_data(host, protection, old, new)
                    finally:
                        for lock in reversed(acquired):
                            lock.release()
            if not await protection.persist(bot, wait_remote=True):
                raise RuntimeError("migration checkpoint unconfirmed")
            protection.migration_pending.discard(old)
            protection.migration_pending.discard(new)
            protection.central_status_cache = None
            protection._durable_knowledge_index_key = None
            host["logger"].info("group_migration old=%s new=%s result=confirmed", old, new)
            return True
        except Exception:
            # No destructive rollback: keep history and block arming until
            # an administrator can resolve and durably save the migration.
            host["logger"].exception("group_migration old=%s new=%s result=unconfirmed", old, new)
            raise
