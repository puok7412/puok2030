"""Versioned domain documents for the EXISTING Telegram checkpoint uploader.

No I/O, scheduler or persistence backend lives here. A checkpoint becomes visible
only when the existing uploader publishes its pinned/description root reference.
"""

import copy
import hashlib
import json

FORMAT = "puok-checkpoint-v1"
DOMAIN_FORMAT = "puok-domain-v1"
MAX_DEPTH = 8
MAX_BYTES = 19 * 1024 * 1024  # Cloud Bot API getFile limit is 20 MB.
ADMIN_BUCKETS = {
    "admin_settings",
    "group_permissions",
    "known_chats_admins",
    "temp_grants",
    "start_tokens",
    "panel_state",
    "campaign_access",
}
ADMIN_SETTINGS = {"group_protection", "admin_access_delegates", "protection_access", "security_live_panels", "ok_daily_protection_reports"}


def encode(value):
    raw = json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")
    if len(raw) > MAX_BYTES:
        raise ValueError("Checkpoint document exceeds safe Telegram recovery size")
    return raw


def digest(value):
    return hashlib.sha256(encode(value)).hexdigest()


def split(snapshot):
    publishing = copy.deepcopy(
        {k: v for k, v in snapshot.items() if k != "_state_meta"}
    )
    administration = {k: publishing.pop(k) for k in ADMIN_BUCKETS if k in publishing}
    settings = publishing.setdefault("global_settings", {})
    administration["global_settings"] = {
        k: settings.pop(k) for k in ADMIN_SETTINGS if k in settings
    }
    return {"publishing": publishing, "administration": administration}


def combine(domains, meta):
    publishing, administration = (
        copy.deepcopy(domains[k]) for k in ("publishing", "administration")
    )
    settings = administration.pop("global_settings", {})
    if publishing.keys() & administration.keys():
        raise ValueError("Overlapping checkpoint domains")
    if publishing.get("global_settings", {}).keys() & settings.keys():
        raise ValueError("Overlapping settings")
    publishing.setdefault("global_settings", {}).update(settings)
    publishing.update(administration)
    publishing["_state_meta"] = copy.deepcopy(meta)
    return publishing


def changes(old, new, path=()):
    put, delete = [], []
    if isinstance(old, dict) and isinstance(new, dict):
        for key in old.keys() - new.keys():
            delete.append([*path, key])
        for key, value in new.items():
            if key not in old:
                put.append([[*path, key], value])
            else:
                p, d = changes(old[key], value, (*path, key))
                put.extend(p)
                delete.extend(d)
    elif old != new:
        put.append([list(path), new])
    return put, delete


def patch(base, put, delete):
    result = copy.deepcopy(base)
    for path in delete:
        if not path or not all(isinstance(k, str) for k in path):
            raise ValueError("Invalid deletion path")
        node = result
        for key in path[:-1]:
            node = node[key]
        del node[path[-1]]
    for path, value in put:
        if not all(isinstance(k, str) for k in path):
            raise ValueError("Invalid update path")
        if not path:
            result = copy.deepcopy(value)
            continue
        node = result
        for key in path[:-1]:
            node = node[key]
        node[path[-1]] = copy.deepcopy(value)
    if not isinstance(result, dict):
        raise ValueError("Invalid domain")
    return result


def document(domain, state, meta, previous=None, previous_state=None, full=False):
    state_hash = digest(state)
    if previous and previous.get("state_sha256") == state_hash and not full:
        return None
    delta = bool(
        previous
        and previous_state is not None
        and not full
        and previous.get("depth", MAX_DEPTH) < MAX_DEPTH
    )
    result = {
        "format": DOMAIN_FORMAT,
        "domain": domain,
        "lineage": meta["lineage"],
        "revision": meta["revision"],
        "state_sha256": state_hash,
        "kind": "full",
        "depth": 0,
        "state": state,
    }
    if delta:
        put, delete = changes(previous_state, state)
        candidate = {k: v for k, v in result.items() if k != "state"}
        candidate.update(
            kind="delta",
            depth=previous["depth"] + 1,
            base=previous,
            put=put,
            delete=delete,
        )
        if len(encode(candidate)) < len(encode(result)):
            return candidate
    return result


async def read_domain(reference, domain, lineage, download, *, seen=None, cache=None, cpu=None):
    seen = set() if seen is None else seen
    cache = {} if cache is None else cache
    fid = reference["file_id"]
    if fid in seen or len(seen) > MAX_DEPTH or not 0 <= reference["depth"] <= MAX_DEPTH:
        raise ValueError("Invalid/cyclic checkpoint chain")
    key = (fid, reference["sha256"])
    if key in cache:
        return await cpu(copy.deepcopy, cache[key]) if cpu is not None else copy.deepcopy(cache[key])
    seen.add(fid)
    raw = await download(fid)
    if len(raw) > MAX_BYTES or hashlib.sha256(raw).hexdigest() != reference["sha256"]:
        raise ValueError("Checkpoint document checksum mismatch")
    doc = await cpu(json.loads, raw) if cpu is not None else json.loads(raw)
    if (
        doc.get("format") != DOMAIN_FORMAT
        or doc.get("domain") != domain
        or doc.get("lineage") != lineage
        or doc.get("depth") != reference["depth"]
        or doc.get("state_sha256") != reference["state_sha256"]
    ):
        raise ValueError("Checkpoint domain/reference mismatch")
    if doc["kind"] == "full" and doc["depth"] == 0:
        state = doc["state"]
    elif doc["kind"] == "delta" and doc["base"]["depth"] + 1 == doc["depth"]:
        state = await read_domain(
            doc["base"], domain, lineage, download, seen=seen, cache=cache, cpu=cpu
        )
        state = await cpu(patch, state, doc["put"], doc["delete"]) if cpu is not None else patch(state, doc["put"], doc["delete"])
    else:
        raise ValueError("Invalid checkpoint document kind/depth")
    if not isinstance(state, dict):
        raise ValueError("Reconstructed domain checksum mismatch")
    actual = await cpu(digest, state) if cpu is not None else digest(state)
    if actual != reference["state_sha256"]:
        raise ValueError("Reconstructed domain checksum mismatch")
    if len(cache) >= 4:
        cache.clear()
    cache[key] = await cpu(copy.deepcopy, state) if cpu is not None else copy.deepcopy(state)
    return state


async def hydrate(data, download, cache=None, *, cpu=None):
    if data.get("format") != FORMAT:
        return data  # Original flat JSON backups remain first-class recovery inputs.
    if set(data["domains"]) != {"publishing", "administration"}:
        raise ValueError("Missing checkpoint domain")
    domains = {}
    for domain, ref in data["domains"].items():
        domains[domain] = await read_domain(
            ref, domain, data["_state_meta"]["lineage"], download, cache=cache, cpu=cpu
        )
    result = await cpu(combine, domains, data["_state_meta"]) if cpu is not None else combine(domains, data["_state_meta"])
    result["_state_meta"].setdefault("backup", {})["domain_heads"] = copy.deepcopy(
        data["domains"]
    )
    return result
