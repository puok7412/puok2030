"""One bounded, killable subprocess for security report projection and PDF."""
import asyncio
import gc
import base64
import json
import logging
import os
import sys
import time
from pathlib import Path

MAX_INPUT = 32 * 1024 * 1024
MAX_OUTPUT = 24 * 1024 * 1024
TIMEOUT = 90
logger = logging.getLogger(__name__)


class ReportWorkerError(RuntimeError):
    pass


def detail_parts(details, size=100):
    return [details[index:index + size] for index in range(0, len(details), size)] or [[]]


def _memory_budget():
    budget = 512 * 1024 * 1024
    if sys.platform.startswith("linux"):
        for limit_path, usage_path in (("/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory.current"),
                                       ("/sys/fs/cgroup/memory/memory.limit_in_bytes", "/sys/fs/cgroup/memory/memory.usage_in_bytes")):
            try:
                limit = int(Path(limit_path).read_text().strip())
                usage = int(Path(usage_path).read_text().strip())
                if limit < 1 << 60:
                    budget = min(budget, limit - usage - 64 * 1024 * 1024)
                    logger.info("report_memory limit_mb=%.1f usage_mb=%.1f budget_mb=%.1f", limit/1048576, usage/1048576, budget/1048576)
                break
            except (OSError, ValueError):
                continue
    if budget < 128 * 1024 * 1024:
        raise MemoryError("insufficient report memory headroom")
    return budget


def _reclaim_unused_memory():
    # Release unreachable objects and unused allocator pages, not live caches.
    gc.collect()
    if sys.platform.startswith("linux"):
        import ctypes
        trim = getattr(ctypes.CDLL(None), "malloc_trim", None)
        if trim is not None:
            trim(0)


async def _report_budget():
    try:
        return _memory_budget()
    except MemoryError:
        logger.info("report_memory reclaim_attempt")
        await asyncio.to_thread(_reclaim_unused_memory)
        try:
            return _memory_budget()
        except MemoryError:
            logger.warning("report_memory insufficient_after_reclaim")
            raise


async def render(payload, *, timeout=TIMEOUT):
    """A timeout or cancellation terminates and reaps the actual process."""
    budget = await _report_budget()
    proc = await asyncio.create_subprocess_exec(
        sys.executable, str(Path(__file__).resolve()), "--worker",
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
        env={**{key: os.environ[key] for key in ("PATH", "SYSTEMROOT", "WINDIR", "TEMP", "TMP", "LANG", "LC_ALL", "TZ", "PYTHONPATH") if key in os.environ},
             "OMP_NUM_THREADS": "1", "OPENBLAS_NUM_THREADS": "1",
             "MKL_NUM_THREADS": "1", "PYTHONDONTWRITEBYTECODE": "1",
             "OK_REPORT_PROCESS_MEMORY": str(budget)},
    )
    async def exchange():
        total = 0
        encoder = json.JSONEncoder(ensure_ascii=True, separators=(",", ":"))
        buffer = bytearray()
        for chunk in encoder.iterencode(payload):
            raw = chunk.encode("ascii")
            total += len(raw)
            if total > MAX_INPUT:
                raise ValueError("report input exceeds safety limit")
            buffer.extend(raw)
            if len(buffer) >= 65536:
                proc.stdin.write(buffer)
                buffer.clear()
                await proc.stdin.drain()
                await asyncio.sleep(0)
        if buffer:
            proc.stdin.write(buffer)
            await proc.stdin.drain()
        proc.stdin.close()
        result = bytearray()
        while True:
            part = await proc.stdout.read(65536)
            if not part:
                break
            result.extend(part)
            if len(result) > MAX_OUTPUT:
                raise ValueError("report output exceeds safety limit")
        code = await proc.wait()
        if code != 0:
            logger.warning("report_worker_exit code=%s response_bytes=%s", code, len(result))
            raise ReportWorkerError(f"worker_exit_{code}")
        try:
            result = json.loads(result)
        except (ValueError, UnicodeError) as exc:
            logger.warning("report_worker_invalid_response bytes=%s", len(result))
            raise ReportWorkerError("invalid_worker_response") from exc
        if not isinstance(result, dict) or not result.get("ok"):
            error = result.get("error", "unknown") if isinstance(result, dict) else "invalid_type"
            stage = result.get("stage", "unknown") if isinstance(result, dict) else "unknown"
            logger.warning("report_worker_error stage=%s type=%s", stage, error)
            raise ReportWorkerError(f"{stage}:{error}")
        if "pdf" in result:
            result["pdf"] = base64.b64decode(result["pdf"], validate=True)
        if "pdfs" in result:
            result["pdfs"] = [base64.b64decode(raw, validate=True) for raw in result["pdfs"]]
        return result
    try:
        return await asyncio.wait_for(exchange(), timeout)
    except (BrokenPipeError, ConnectionResetError) as exc:
        logger.warning("report_worker_pipe_closed code=%s", proc.returncode)
        raise ReportWorkerError("worker_pipe_closed") from exc
    except asyncio.TimeoutError:
        logger.warning("report_worker_timeout seconds=%s", timeout)
        raise
    finally:
        if proc.returncode is None:
            try:
                proc.kill()
            except ProcessLookupError:
                pass
            await proc.wait()


_worker_stage = "startup"


def _worker(protocol=None):
    global _worker_stage
    # Keep model/runtime caches out of the report process and cap address space
    # on Linux. The parent also caps IPC and kills the worker on timeout.
    if sys.platform.startswith("linux"):
        import resource
        cap = int(os.environ["OK_REPORT_PROCESS_MEMORY"])
        resource.setrlimit(resource.RLIMIT_AS, (cap, cap))
        resource.setrlimit(resource.RLIMIT_CPU, (80, 85))
    _worker_stage = "imports"
    from datetime import date
    from bot_reports import daily_protection_data, daily_protection_pdf
    from group_protection import incident_pending

    _worker_stage = "input"
    payload = json.load(sys.stdin)
    state = payload["state"]
    scope = set(payload["scope"])
    central = set(payload.get("central", ()))
    state["incidents"] = {key: item for key, item in state.get("incidents", {}).items()
                          if item.get("chat_id") in scope and
                          (item.get("chat_id") in central or not incident_pending(item))}

    class View:
        def __init__(self):
            self.h = {"TG_BACKUP_CHAT_ID": payload.get("backup_id")}
            self.armed = set(payload.get("armed", ()))
            self.console = self
        def groups(self):
            return scope
        def mode(self, cid):
            return "ENFORCE" if cid in self.armed else "OFF"
        def group_title(self, cid):
            return payload.get("titles", {}).get(str(cid), "المجموعة المعنية")
        def actor_name(self, uid):
            return payload.get("official_names", {}).get(str(uid)) or payload.get("actors", {}).get(str(uid), "المشرف المخول")
        def official_name(self, uid):
            return payload.get("official_names", {}).get(str(uid), "")
        def incident_sample(self, incident):
            return incident.get("sample") or state.get("models", {}).get(incident.get("sample_ref"))
        @staticmethod
        def saudi_time(stamp):
            return time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(stamp + 10800)) + " بتوقيت السعودية"

    started = time.perf_counter()
    day = date.fromisoformat(payload["day"]) if payload.get("day") else None
    _worker_stage = "projection"
    data = daily_protection_data(View(), day, state=state, scope=scope,
        start=payload.get("start"), end=payload.get("end"),
        include_details=payload.get("kind") == "detail")
    data_ms = (time.perf_counter() - started) * 1000
    result = {"ok": True, "cases": data.get("detail_count", 0), "data_ms": data_ms}
    if not payload.get("preview"):
        data.update(payload.get("identity", {}))
        data["report_type_label"] = {"summary": "تقرير إحصائي مختصر", "detail": "تقرير المخالفات والأدلة", "staff": "تقرير أداء المشرفين", "daily": "التقرير الأمني اليومي"}.get(payload.get("kind"), "التقرير الأمني")
        started = time.perf_counter()
        details = data.get("details", [])
        chunks = detail_parts(details) if payload.get("kind") == "detail" else [details]
        pdfs = []
        pages = 0
        _worker_stage = "pdf_import"
        import pymupdf
        for index, chunk in enumerate(chunks, 1):
            part = {**data, "details": chunk}
            if len(chunks) > 1:
                part["period"] += f" · الجزء {index}/{len(chunks)}؛ الإجماليات لكامل الطلب"
            _worker_stage = "pdf_render"
            raw = daily_protection_pdf(part)
            _worker_stage = "pdf_validate"
            if not raw or not raw.startswith(b"%PDF-"):
                raise ValueError("invalid PDF output")
            with pymupdf.open(stream=raw, filetype="pdf") as doc:
                if len(doc) == 0:
                    raise ValueError("empty PDF")
                pages += len(doc)
            pdfs.append(base64.b64encode(raw).decode("ascii"))
            if sum(map(len, pdfs)) > MAX_OUTPUT - 65536:
                raise ValueError("report output exceeds safety limit")
        result["pdf_ms"] = (time.perf_counter() - started) * 1000
        result["bytes"] = sum(len(value) * 3 // 4 for value in pdfs)
        result["pages"] = pages
        result["pdfs"] = pdfs
    _worker_stage = "response"
    print(json.dumps(result, separators=(",", ":")), file=protocol or sys.stdout, flush=True)


if __name__ == "__main__" and len(sys.argv) == 2 and sys.argv[1] == "--worker":
    # Reserve stdout for the IPC response, including native library output.
    protocol = os.fdopen(os.dup(sys.stdout.fileno()), "w", encoding="utf-8")
    os.dup2(sys.stderr.fileno(), sys.stdout.fileno())
    try:
        _worker(protocol)
    except Exception as exc:
        print(json.dumps({"ok": False, "error": type(exc).__name__, "stage": _worker_stage}), file=protocol, flush=True)
    finally:
        protocol.close()
