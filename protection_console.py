"""Private security presentation, explicit grants and scoped batch controls.

No independent database, external image service or Telegram startup lives here.
The pinned preview and full card are two views of ONE ordinary photo message.
"""
import asyncio
from collections import OrderedDict
import hashlib
import html
import io
import json
from pathlib import Path
import secrets
import time
import math

CAPABILITIES = {
    "live": "مشاهدة لوحة الرصد والحماية | OK",
    "details": "مشاهدة تفاصيل المخالفات المعالجة",
    "decide": "اعتماد المخالفات واتخاذ القرارات",
    "execute": "تنفيذ الإجراءات ورفع القيود",
}


class _WorkspaceMessage:
    def __init__(self, bot, uid, message_id, record):
        self._bot, self.chat_id, self.message_id, self._record = bot, uid, message_id, record
    async def reply_text(self, text, **kwargs):
        sent = await self._bot.send_message(chat_id=self.chat_id, text=text, **kwargs)
        self.message_id = sent.message_id
        self._record["workspace_id"] = sent.message_id
        return sent

class _WorkspaceQuery:
    def __init__(self, source, bot, uid, message_id, record):
        self.from_user = source.from_user
        self.data = source.data
        self.message = _WorkspaceMessage(bot, uid, message_id, record)
        self._bot, self._uid, self._record = bot, uid, record
    async def answer(self, *args, **kwargs):
        return None
    async def edit_message_text(self, text, **kwargs):
        return await self._bot.edit_message_text(chat_id=self._uid, message_id=self.message.message_id, text=text, **kwargs)
    async def edit_message_reply_markup(self, **kwargs):
        return await self._bot.edit_message_reply_markup(chat_id=self._uid, message_id=self.message.message_id, **kwargs)

BATCH_LABELS = {"approve": "اعتماد جميع المخالفات", "examples": "اعتماد جميع المخالفات المؤكدة للرصد", "rules": "اعتماد جميع القواعد المشتركة المؤكدة",
                "resume": "إعادة محاولة المعالجة غير المكتملة", "close": "إغلاق الحالات التي انتهت مراجعتها"}


def fully_processed(item):
    return (item.get("decision") == "violation" and item.get("corrected_decision") != "safe"
            and item.get("results", {}).get("delete") is True
            and item.get("results", {}).get("restrict") is True
            and not item.get("delete_confirmed_absent"))


def case_facts(item):
    from group_protection import incident_pending
    return (int(item.get("corrected_decision") != "safe" and item.get("decision") != "safe"),
            int(fully_processed(item) or ((item.get("administrative_closure") or {}).get("verdict") == "violation" and (item.get("administrative_closure") or {}).get("phase") == "committed")), int(incident_pending(item)))


def case_stamp(item):
    return max([item.get(key) or 0 for key in ("at", "decided_at", "executed_at")] + [(item.get("administrative_closure") or {}).get("at") or 0]
               + [change.get("at") or 0 for change in item.get("corrections", ())])


def render_card(values, *, central=False, protection="", logo=None):
    """Reusable 1000x500 local vector template; Arabic shaping uses MuPDF."""
    import pymupdf as fitz
    doc = fitz.open()
    page = doc.new_page(width=1000, height=500)
    navy, panel, cyan, green, orange = "071626", "10283D", "36D5FF", "42F2AB", "FFB347"
    palettes = {"night": ("101114", "24262B", "B6C9E0"), "blue": ("102D59", "193E70", "67C8FF"), "emerald": ("102C26", "184237", "65E6BC")}
    navy, panel, cyan = palettes.get(values.get("theme"), (navy, panel, cyan))
    rgb = lambda value: tuple(int(value[i:i+2], 16)/255 for i in (0, 2, 4))
    def box(rect, fill, stroke=None):
        page.draw_rect(fitz.Rect(*rect), color=rgb(stroke) if stroke else None, fill=rgb(fill), width=.8)
    def label(rect, text, size=20, color="DFEDF8", bold=False, align="right"):
        value = html.escape(str(text))
        spare, _ = page.insert_htmlbox(fitz.Rect(*rect), f'<div dir="rtl">{value}</div>',
            css=f'body{{font-family:sans-serif;font-size:{size}px;color:#{color};text-align:{align};font-weight:{"bold" if bold else "normal"};margin:0;}}', scale_low=.8)
        if spare < 0:
            raise ValueError("Security card text overflow")
    box((0, 0, 1000, 500), navy)
    for x in range(0, 1000, 40):
        page.draw_line((x, 0), (x, 500), color=rgb("0D2235"), width=.3)
    for y in range(0, 500, 40):
        page.draw_line((0, y), (1000, y), color=rgb("0D2235"), width=.3)
    box((0, 0, 1000, 5), cyan)
    logo = Path(logo) if logo else Path(__file__).with_name("nook.jpg")
    if logo.is_file():
        page.insert_image(fitz.Rect(852, 34, 958, 140), filename=str(logo), keep_proportion=True)
    label((45, 32, 816, 93), "إدارة النشر وحماية المحتوى", 38, "FFFFFF", True)
    label((45, 100, 816, 137), "لوحة الرصد والحماية | OK SECURITY CENTER", 22, cyan)
    if values.get("delegate_name"):
        label((45, 137, 816, 170), values["delegate_name"] + " | " + values["delegate_role"] + " • التفويض نشط", 17, green)
    metrics = [("المخالفات المرصودة", values["detected"], cyan), ("المخالفات المعالجة", values["processed"], green)]
    if values.get("public"):
        metrics.append(("مجموعات تحت الحماية", values["network_groups"], cyan))
    if central:
        metrics.append(("بانتظار المراجعة", values["pending"], orange if values["pending"] else green))
    if values.get("layout") == "modern":
        detected, processed = values["detected"], values["processed"]
        ratio = min(1, max(0, processed / detected)) if detected else 0
        cx, cy, radius = 235, 298, 100
        for r, shade in ((116, "153B40"), (110, "20534E"), (104, "306A61")):
            page.draw_circle((cx, cy), r, color=rgb(shade), width=2)
        page.draw_circle((cx, cy), radius, color=rgb("53616E"), width=13)
        if ratio:
            pts = [(cx+radius*math.cos(-math.pi/2+2*math.pi*ratio*i/180), cy+radius*math.sin(-math.pi/2+2*math.pi*ratio*i/180)) for i in range(181)]
            page.draw_polyline(pts, color=rgb(green), width=13, lineCap=1)
        label((130, 250, 340, 315), f"{ratio*100:.1f}%" if detected else "—", 43, green, True, "center")
        label((130, 316, 340, 355), "نسبة المعالجة", 19, "DFEDF8", False, "center")
        rows = [("إجمالي المرصود", detected, cyan), ("المعالج", processed, green)]
        if central:
            rows += [("بانتظار المراجعة والمطابقة", values["pending"], orange)]
        elif values.get("public"):
            rows.append(("مجموعات تحت الحماية", values["network_groups"], cyan))
        for i, (title, count, color) in enumerate(rows):
            y = 180+i*53
            box((405,y,955,y+47), panel)
            page.draw_circle((930,y+23), 6, color=rgb(color), fill=rgb(color))
            label((575,y+5,910,y+43), title, 21, color, True)
            label((420,y+3,570,y+44), f"{count:,}", 27, color, True, "center")
        label((45, 430, 955, 474), "نسبة المعالجة لا تقيس كفاءة الرصد", 19, "9FBAD0", False, "center")
        raw = page.get_pixmap(matrix=fitz.Matrix(1.28, 1.28), alpha=False).tobytes("png")
        doc.close()
        return raw
    width = (916 - 18*(len(metrics)-1))/len(metrics)
    for index, (title, count, color) in enumerate(metrics):
        x = 958-width-index*(width+18)
        box((x, 175, x+width, 386), panel, "244861")
        box((x, 175, x+width, 179), color)
        # Shield is a vector icon, independent of platform emoji fonts.
        points = [(x+30, 198), (x+43, 204), (x+41, 221), (x+30, 229), (x+19, 221), (x+17, 204), (x+30, 198)]
        page.draw_polyline(points, color=rgb(color), width=1.4)
        label((x+48, 194, x+width-18, 235), title, 20, color, True)
        label((x+18, 243, x+width-18, 345), f"{count:,}", 76, color, True, "center")
        label((x+18, 348, x+width-18, 377), "تنفيذ مؤكد أو اعتماد إداري" if index == 1 else "حماية مفعلة" if values.get("public") and index == 2 else "ضمن النطاق المصرح", 15, "9FBAD0", False, "center")
    if values.get("detected"):
        ratio = min(1, max(0, values["processed"] / values["detected"]))
        box((45, 470, 955, 482), panel)
        if ratio:
            box((45, 470, 45+910*ratio, 482), green)
    footer = ("لا تدخل إداري مطلوب" if not values.get("pending") else "حالات بانتظار المراجعة") if central else "الرصد والحماية" if values.get("public") else "إحصائيات مجموعاتك المصرح بها"
    label((45, 416, 705, 464), footer, 22, green if not values.get("pending") else orange, True)
    if "recent24" in values:
        label((45, 387, 950, 416), f"المخالفات ذات النشاط خلال آخر 24 ساعة: {values['recent24']:,}", 18, cyan, True)
    if central:
        state_color = green if protection == "حماية فعلية" else orange
        page.draw_circle((939, 434), 5, color=rgb(state_color), fill=rgb(state_color))
        label((715, 420, 923, 465), protection, 19, state_color)
    raw = page.get_pixmap(matrix=fitz.Matrix(1.28, 1.28), alpha=False).tobytes("png")
    doc.close()
    return raw


class ProtectionConsole:
    def __init__(self, protection):
        self.p, self.h = protection, protection.h
        self.dirty = True
        self.lock = asyncio.Lock()  # compatibility only; user UIs use per-user locks
        self.user_locks = {}
        self.workspace_locks = {}
        self.inputs = {}
        self.explicit_views = OrderedDict()
        self.confirmations = OrderedDict()
        self.image_cache = OrderedDict()
        self.batch_lock = asyncio.Lock()
        self.update_cursors = {}
        self.description_value = None
        self.description_at = -300
        self.role_cache = {}  # Brief cache of group-admin status for public-only display.
        self.panel_checks = OrderedDict()  # Bounded, process-local health checks.
        self.panel_diagnostics = OrderedDict()

    def user_lock(self, uid):
        """Serialize one administrator UI without blocking other administrators."""
        key = int(uid)
        lock = self.user_locks.get(key)
        if lock is None:
            lock = self.user_locks[key] = asyncio.Lock()
        if len(self.user_locks) > 256:
            for old_uid, old_lock in list(self.user_locks.items()):
                if old_uid != key and not old_lock.locked():
                    self.user_locks.pop(old_uid, None)
                    if len(self.user_locks) <= 192:
                        break
        return lock

    def public_enabled(self):
        return (self.p.state() or {}).get("public_achievements", True) is True

    def managers_enabled(self):
        return (self.p.state() or {}).get("manager_achievements", True) is True

    def always_visible(self, uid):
        # Security dashboard is confidential and owner-only. Other admin roles
        # keep their non-security permissions elsewhere.
        return bool(self.h.get("_is_security_panel_owner", self.h["_is_bot_owner"])(uid))

    async def is_group_manager(self, bot, uid):
        now = time.monotonic()
        cached = self.role_cache.get(uid)
        if cached and now - cached[0] < 120:
            return cached[1]
        status = await self.h["_is_current_group_admin"](bot, uid)
        if len(self.role_cache) >= 256:
            self.role_cache.clear()
        self.role_cache[uid] = (now, bool(status))
        return bool(status)

    def validate(self):
        settings = self.h["global_settings"]
        grants = settings.get("protection_access", {})
        panels = settings.get("security_live_panels", {})
        if not isinstance(grants, dict) or not isinstance(panels, dict):
            raise ValueError("Invalid security permission/panel state")
        for uid, grant in grants.items():
            if not str(uid).isdigit() or not isinstance(grant, dict) or type(grant.get("active")) is not bool or not isinstance(grant.get("groups"), dict):
                raise ValueError("Invalid explicit security grant")
            for cid, caps in grant["groups"].items():
                if not str(cid).lstrip("-").isdigit() or not isinstance(caps, list) or any(cap not in CAPABILITIES for cap in caps):
                    raise ValueError("Invalid security capability scope")
        for uid, record in panels.items():
            if not str(uid).isdigit() or not isinstance(record, dict):
                raise ValueError("Invalid security panel record")
            for name in ("message_id", "workspace_id"):
                if name in record and (type(record[name]) is not int or record[name]<=0):
                    raise ValueError("Invalid private security message identity")
        return True

    def groups(self):
        return {int(cid) for cid, chat in self.h["known_chats"].items() if chat.get("type") in ("group", "supergroup")}

    def network_groups(self):
        # Count groups with protection actually armed and in ENFORCE mode;
        # the cached membership flag alone is not a reliable live-presence test.
        backup_id = self.h.get("TG_BACKUP_CHAT_ID")
        return sum(1 for cid in self.groups()
                   if str(cid) != str(backup_id)
                   and cid in self.p.armed and self.p.mode(cid) == "ENFORCE")

    def grants(self):
        return self.h["global_settings"].setdefault("protection_access", {})

    async def central_scope(self, bot, uid):
        groups = self.groups()
        if self.h["_is_bot_owner"](uid):
            return groups
        grant = self.h["_admin_delegates"]().get(str(uid))
        if not isinstance(grant, dict) or grant.get("active") is not True or grant.get("protection_central", True) is not True:
            return {cid for cid in groups if self.grants().get(str(uid), {}).get("active") and set(CAPABILITIES) <= set(self.grants().get(str(uid), {}).get("groups", {}).get(str(cid), []))}
        if self.h["_admin_delegates"]().get(str(uid)) is not grant or not grant.get("active"):
            return set()
        scope = grant.get("protection_groups")
        return groups if scope is None else groups & {int(cid) for cid in scope}

    async def allowed(self, bot, uid, capability):
        central = await self.central_scope(bot, uid)
        grant = self.grants().get(str(uid), {})
        if not isinstance(grant, dict) or not grant.get("active"):
            return central
        groups = grant.get("groups", {})
        return central | {cid for cid in self.groups() if capability in groups.get(str(cid), ())}

    async def may(self, bot, uid, cid, capability):
        return int(cid) in await self.allowed(bot, uid, capability)

    def stats(self):
        counts = {}
        latest = {}
        for row in self.p.records.summaries():
            key = (row[1], row[3])
            if key not in latest or (bool(row[6]), row[2]) >= (bool(latest[key][6]), latest[key][2]):
                latest[key] = row
        for row in latest.values():
            iid, cid, _, _, detected, processed, pending = row
            target = counts.setdefault(int(cid), [0, 0, 0, 0])
            # Legacy detected/unprocessed/non-pending summaries are reconciled
            # durably by ProtectionRecords before presentation.  The dashboard
            # therefore has one invariant source: detected = processed + pending.
            target[3] += int(bool(detected) and not processed and not pending)
            pending_bucket = int(bool(pending))
            if pending_bucket:
                detected, processed = 1, 0
            for i, value in enumerate((detected, processed, pending_bucket)):
                target[i] += value
        return counts

    def global_metrics(self):
        counts = self.stats()
        scope = self.groups()
        return {
            "detected": sum(counts.get(cid, [0, 0, 0])[0] for cid in scope),
            "processed": sum(counts.get(cid, [0, 0, 0])[1] for cid in scope),
            "pending": sum(counts.get(cid, [0, 0, 0])[2] for cid in scope),
            "network_groups": self.network_groups(),
        }

    async def projection(self, bot, uid, counts=None):
        scope = await self.allowed(bot, uid, "live")
        central_scope = await self.central_scope(bot, uid)
        # A scoped delegate with details-only permission must see a PRIVATE
        # dashboard and its report entry, not the public statistics panel.
        if not scope:
            scope = await self.allowed(bot, uid, "details")
        if not scope:
            # The security dashboard is confidential. Never expose aggregate
            # counters to unapproved users, group admins, or support-only staff.
            return None
        counts = self.stats() if counts is None else counts
        detected = sum(counts.get(cid, [0, 0, 0])[0] for cid in scope)
        processed = sum(counts.get(cid, [0, 0, 0])[1] for cid in scope)
        data = {"detected": detected, "processed": processed, "groups": sorted(scope)}
        # One live source for every dashboard/report group count.
        data["network_groups"] = self.network_groups()
        data["unaccounted"] = sum(counts.get(cid, [0, 0, 0, 0])[3] for cid in scope if len(counts.get(cid, [])) > 3)
        if central_scope:
            data["pending"] = sum(counts.get(cid, [0, 0, 0])[2] for cid in central_scope)
            data["central_groups"] = sorted(central_scope)
            enforcing = [cid for cid in central_scope if self.p.mode(cid) == "ENFORCE" and cid in self.p.armed]
            data["protection"] = "حماية فعلية" if len(enforcing) == len(central_scope) else "حماية جزئية" if enforcing else "مراقبة" if any(self.p.mode(cid) == "MONITOR" for cid in central_scope) else "متوقفة"
        if scope:
            data["delegate_id"] = uid
            names = self.h.get("known_chats_admins", {})
            data["delegate_name"] = self.p.actor_name(uid)[:45]
            if self.h["_is_bot_owner"](uid):
                data["delegate_name"] = self.p.actor_name(uid)
            data["delegate_role"] = self.h.get("_owner_display_role", lambda _: "الإدارة العليا")(uid) if self.h["_is_bot_owner"](uid) else "مشرف تنفيذي"
        cutoff = time.time() - 86400
        recent = {}
        for row in self.p.records.summaries():
            if row[1] in scope and row[2] >= cutoff:
                key = (row[1], row[3])
                if key not in recent or row[2] > recent[key][2]:
                    recent[key] = row
        data["recent24"] = sum(row[4] for row in recent.values())
        data["theme"] = self.panels().get(str(uid), {}).get("theme", "original")
        data["layout"] = self.panels().get(str(uid), {}).get("layout", "classic")
        return data

    def caption(self, data):
        value = "🛡️ <b>OK | لوحة الرصد والحماية</b>"
        if data.get("delegate_id"):
            value += "\n" + self.p.account_link(data["delegate_id"], data.get("delegate_name"), role=True)
        if "recent24" in data:
            value += f"\n\n📊 <b>ملخص آخر 24 ساعة</b>\nالمخالفات المرصودة: {data['recent24']:,}"
        return value

    async def buttons(self, bot, uid, data):
        """Show only actions backed by the viewer's actual capabilities.

        Reading the live summary alone must not expose decisions or reports;
        holding details permission must reveal the calendar/PDF entry even
        when the delegate has no central executive authority.
        """
        rows = []
        if not data.get("public"):
            can_decide = bool(await self.allowed(bot, uid, "decide"))
            can_execute = bool(await self.allowed(bot, uid, "execute"))
            can_details = bool(await self.allowed(bot, uid, "details"))
            central = bool(await self.central_scope(bot, uid))
            if can_decide or can_execute:
                count = int(data.get("pending", 0) or 0)
                label = f"🛡️ مراجعة واعتماد المخالفات ({count})" if count else "🛡️ مراجعة واعتماد المخالفات"
                rows.append([(label, "protect:cases:p:0:0")])
            if can_details:
                rows.append([("📚 سجل إجراءات الحماية", "protect:cases:h:0:0")])
                rows.append([("📊 إصدار تقرير أمني 📅", "protect:live:report")])
            if self.h["_is_bot_owner"](uid):
                rows.append([("👥 إدارة المشرفين", "protect:live:delegates")])
        if self.h.get("_support_allowed", lambda _: False)(uid):
            rows.append([("📨 إدارة طلبات الدعم التقني والاعتراض", "oks:staff")])
        # Retain the stable token needed to recover an uncertain panel send.
        record = self.panels().setdefault(str(uid), {})
        token = record.setdefault("panel_key", secrets.token_hex(12))
        if not data.get("public"):
            rows.append([("🎨 خيارات اللوحة", "protect:live:theme")])
        rows.append([("🔄 تحديث بيانات الحماية", f"protect:live:open:{token}")])
        if not data.get("public"):
            rows.append([("❌ إغلاق اللوحة", "protect:live:close")])
        return self.p.markup(rows)

    def panels(self):
        return self.h["global_settings"].setdefault("security_live_panels", {})

    def panel_status(self, uid, reason):
        """Bound diagnostics just like panel health checks; never log content."""
        now = time.monotonic()
        previous = self.panel_diagnostics.get(uid)
        if previous and previous[0] == reason and now - previous[1] < 300:
            return
        self.panel_diagnostics[uid] = (reason, now)
        self.panel_diagnostics.move_to_end(uid)
        while len(self.panel_diagnostics) > 512:
            self.panel_diagnostics.popitem(last=False)
        self.h["logger"].warning("security_panel uid=%s status=%s", uid, reason)

    async def recover_panel(self, bot, uid, message=None):
        """Adopt only a positively identified panel; absence of a pin proves nothing."""
        record = self.panels().get(str(uid), {})
        if not record.get("send_uncertain") or record.get("message_id"):
            return False
        token = record.get("panel_key")
        if not token:
            self.panel_status(uid, "send_uncertain_legacy_no_identity")
            return False
        if message is None:
            if record.get("recovery_checked_at", 0) > time.time() - 300:
                return False
            record["recovery_checked_at"] = time.time()
            chat = await self.panel_request(bot, uid, "recover_lookup", bot.get_chat, chat_id=uid)
            message = getattr(chat, "pinned_message", None)
        markup = getattr(message, "reply_markup", None)
        matches = any(getattr(button, "callback_data", None) == f"protect:live:open:{token}"
                      for row in getattr(markup, "inline_keyboard", ()) for button in row)
        mid = getattr(message, "message_id", None)
        if not (matches and getattr(getattr(message, "from_user", None), "id", None) == bot.id
                and getattr(getattr(message, "chat", None), "id", None) == uid
                and getattr(message, "photo", None)
                and isinstance(mid, int) and not isinstance(mid, bool) and mid > 0):
            self.panel_status(uid, "send_uncertain_requires_original_panel_evidence")
            return False
        record["message_id"] = mid
        record.pop("send_uncertain", None)
        record.pop("recovery_checked_at", None)
        record.pop("fingerprint", None)
        self.panel_status(uid, "send_uncertain_recovered_existing_panel")
        return await self.save_panel(bot, uid)

    async def image(self, data):
        visual = {key: data[key] for key in ("detected", "processed", "pending", "protection", "public", "network_groups", "theme", "layout", "unaccounted", "recent24", "delegate_name", "delegate_role") if key in data}
        visual["identity"] = "monitoring_protection_ok_v2"
        key = hashlib.sha256(json.dumps(visual, sort_keys=True).encode()).hexdigest()
        if key not in self.image_cache:
            self.image_cache[key] = await asyncio.to_thread(render_card, data, central="pending" in data, protection=data.get("protection", ""))
            while len(self.image_cache) > 2:
                self.image_cache.popitem(last=False)
        self.image_cache.move_to_end(key)
        return key, self.image_cache[key]

    @staticmethod
    def missing_message(exc):
        from telegram.error import BadRequest
        return isinstance(exc, BadRequest) and any(value in str(exc).lower() for value in
            ("message to edit not found", "message not found", "message_id_invalid"))

    async def save_panel(self, bot, uid):
        """Require the local journal; let the existing backup run independently."""
        record = self.panels().setdefault(str(uid), {})
        record.pop("save_pending", None)
        try:
            saved = await self.p.persist(bot, wait_remote=False)
        except Exception as exc:
            saved = False
            self.h["logger"].warning("security_panel_checkpoint uid=%s type=%s", uid, type(exc).__name__)
        if not saved:
            record["save_pending"] = True
            record["retry_at"] = max(record.get("retry_at", 0), time.time() + 300)
            self.h["logger"].warning("security_panel_checkpoint uid=%s result=local_failed retry=backoff", uid)
        return bool(saved)

    async def panel_request(self, bot, uid, stage, method, **kwargs):
        """Classify failures at their origin; never retry an uncertain send."""
        from telegram.error import BadRequest, Forbidden, RetryAfter
        record = self.panels().setdefault(str(uid), {})
        try:
            return await method(**kwargs)
        except Exception as exc:
            if stage != "send_photo" and (self.missing_message(exc)
                    or isinstance(exc, BadRequest) and "message is not modified" in str(exc).lower()):
                raise
            definite = isinstance(exc, (BadRequest, Forbidden, RetryAfter))
            marker = {"send_photo": "send_uncertain", "workspace_send": "workspace_uncertain"}.get(stage)
            if marker and definite:
                record.pop(marker, None)
            reason = "request_rejected" if definite else "transport_or_unknown"
            if isinstance(exc, Forbidden):
                message = str(exc).lower()
                reason = next((label for needle, label in (
                    ("blocked", "bot_blocked"), ("deactivated", "account_deactivated"),
                    ("initiate", "private_chat_not_started"), ("rights", "insufficient_rights"))
                    if needle in message), "telegram_forbidden")
                pin_failure = stage in ("pin", "pin_lookup") and reason not in (
                    "bot_blocked", "account_deactivated", "private_chat_not_started")
                record["pin_blocked" if pin_failure else "delivery_blocked"] = True
                if pin_failure:
                    record["retry_at"] = max(record.get("retry_at", 0), time.time() + 300)
            elif isinstance(exc, RetryAfter):
                delay = exc.retry_after
                delay = delay.total_seconds() if hasattr(delay, "total_seconds") else float(delay)
                record["retry_at"] = time.time() + max(30, delay)
                record["rate_limit_until"] = record["retry_at"]
            else:
                failures = min(record.get("delivery_failures", 0) + 1, 6)
                record["delivery_failures"] = failures
                record["retry_at"] = time.time() + min(3600, 60 * 2**failures)
            record["last_delivery_error"] = {"stage": stage, "type": type(exc).__name__, "reason": reason}
            self.h["logger"].warning("security_delivery uid=%s stage=%s type=%s reason=%s retry=%s",
                uid, stage, type(exc).__name__, reason, "user_contact_required" if isinstance(exc, Forbidden) else "backoff")
            await self.save_panel(bot, uid)
            raise

    def resume_delivery(self, uid):
        # A new private message proves that the user can contact the bot again.
        # It does not prove whether a previous timed-out send was delivered.
        record = self.panels().get(str(uid), {})
        reason = record.get("last_delivery_error", {}).get("reason")
        if reason in ("bot_blocked", "account_deactivated", "private_chat_not_started"):
            record.pop("delivery_blocked", None)
        if record.get("pin_blocked") and record.get("retry_at", 0) <= time.time():
            record.pop("pin_blocked", None)  # One explicit retry after the cooldown.
        # Repeated /start or OX requests must not cancel a failure cooldown.
        if record.get("rate_limit_until", 0) > time.time():
            record["retry_at"] = max(record.get("retry_at", 0), record["rate_limit_until"])


    async def workspace(self, query, bot, uid):
        key = int(uid)
        lock = self.workspace_locks.setdefault(key, asyncio.Lock())
        if len(self.workspace_locks) > 256:
            for old_key, old_lock in list(self.workspace_locks.items()):
                if old_key != key and not old_lock.locked() and not getattr(old_lock, "_waiters", None):
                    self.workspace_locks.pop(old_key, None)
                    if len(self.workspace_locks) <= 192:
                        break
        async with lock:
            return await self._workspace_once(query, bot, uid)

    async def _workspace_once(self, query, bot, uid):
        """Return one reusable text workspace beneath the visual security panel.

        The photo dashboard stays intact; operational menus edit this single text
        message in place so buttons never disappear from the dashboard and chats
        do not fill with one message per click.
        """
        record = self.panels().setdefault(str(uid), {})
        wid = record.get("workspace_id")
        if wid == record.get("message_id"):
            wid = None
        if not wid:
            sent = await self.panel_request(
                bot, uid, "workspace_send", bot.send_message, chat_id=uid,
                text="🛡️ OK | جاري فتح مساحة العمل…"
            )
            if not sent:
                return None
            wid = sent.message_id
            record["workspace_id"] = wid
            await self.save_panel(bot, uid)
        self.h.setdefault("_ACTIVE_ADMIN_UI", {})[uid] = (uid, wid)
        return _WorkspaceQuery(query, bot, uid, wid, record)

    async def remove_panel(self, bot, uid, *, workspace=False):
        record = self.panels().get(str(uid), {})
        mid = record.get("message_id")
        record["disabled"] = True
        if mid:
            try:
                await bot.unpin_chat_message(chat_id=uid, message_id=mid)
            except Exception:
                pass
            try:
                await bot.delete_message(chat_id=uid, message_id=mid)
                record.pop("message_id", None)
            except Exception:
                try:
                    await bot.edit_message_caption(chat_id=uid, message_id=mid, caption="انتهت صلاحية هذه اللوحة.", reply_markup=None)
                except Exception:
                    pass
        if workspace and record.get("workspace_id"):
            try:
                await bot.delete_message(chat_id=uid, message_id=record["workspace_id"])
                record.pop("workspace_id", None)
            except Exception:
                pass
        await self.p.persist(bot, wait_remote=False)

    @staticmethod
    def scope_changed(old, new):
        # Counters may change during rendering; only authorization changes invalidate delivery.
        return not new or any(old.get(k) != new.get(k) for k in ("groups", "central_groups", "public", "delegate_id"))

    async def update_panel(self, bot, uid, *, explicit=False, counts=None):
        try:
            return await self._update_panel(bot, uid, explicit=explicit, counts=counts)
        except Exception as exc:
            record = self.panels().setdefault(str(uid), {})
            if not record.get("delivery_blocked") and record.get("retry_at", 0) <= time.time():
                # Rendering/projection failures happen before panel_request too.
                record["retry_at"] = time.time() + 300
                record["last_delivery_error"] = {"stage": "prepare_panel", "type": type(exc).__name__, "reason": "preparation_failed"}
                self.h["logger"].warning("security_delivery stage=prepare_panel type=%s retry=backoff", type(exc).__name__)
                await self.save_panel(bot, uid)
            raise

    async def _update_panel(self, bot, uid, *, explicit=False, counts=None):
        from telegram import InputMediaPhoto
        from telegram.error import BadRequest
        if uid == self.h.get("TG_BACKUP_CHAT_ID"):
            self.panel_status(uid, "backup_chat_excluded")
            return False
        data = await self.projection(bot, uid, counts)
        record = self.panels().get(str(uid))
        if record and record.get("audience") in ("central", "private") and data and data.get("public") and not explicit:
            await self.remove_panel(bot, uid, workspace=True)
            return False
        if not data:
            self.panel_status(uid, "view_not_permitted_or_disabled")
            if record and not record.get("disabled"):
                await self.remove_panel(bot, uid)
            return False
        if not explicit and (not record or record.get("disabled")):
            self.panel_status(uid, "panel_disabled_or_not_requested")
            return False
        record = self.panels().setdefault(str(uid), {})
        if explicit and (record.get("disabled") or not record.get("requested")):
            # Persist the user's display intent before rendering/sending. A
            # definite failure must remain eligible for the bounded worker.
            record.update(requested=True, disabled=False,
                          audience="public" if data.get("public") else "central" if "pending" in data else "private")
            if not await self.save_panel(bot, uid):
                return False
        if record.get("delivery_blocked"):
            self.panel_status(uid, "delivery_blocked_user_contact_required")
            return False
        if record.get("retry_at", 0) > time.time():
            self.panel_status(uid, "retry_backoff_active")
            return False
        if record.get("save_pending") and not await self.save_panel(bot, uid):
            return False
        mid = record.get("message_id")
        if mid is not None:
            try:
                if isinstance(mid, bool) or int(mid) <= 0 or str(int(mid)) != str(mid):
                    raise ValueError("invalid panel message id")
                record["message_id"] = int(mid)
            except (ValueError, TypeError, OverflowError):
                # Corrupted identity does not prove the old message is absent.
                record.pop("message_id", None)
                record["send_uncertain"] = True
                self.panel_status(uid, "invalid_message_id_requires_original_panel_evidence")
                await self.save_panel(bot, uid)
                return False
        if record.get("send_uncertain") and not record.get("message_id"):
            if not await self.recover_panel(bot, uid):
                return False
        fingerprint = hashlib.sha256(json.dumps({"identity": "monitoring_protection_ok_v2", "data": data}, sort_keys=True).encode()).hexdigest()
        unchanged = bool(record and record.get("message_id") and record.get("fingerprint") == fingerprint and not record.get("disabled"))
        if unchanged:
            # Telegram edit requests are not a health-check API. Limit passive
            # verification to 5 minutes; keep explicit refresh capable of
            # verifying the original card immediately.
            if not explicit and time.monotonic() - self.panel_checks.get(uid, float("-inf")) < 300:
                return True
        # A caption check verifies existence without rendering/uploading the card.
        raw = None if unchanged else (await self.image(data))[1]
        # Revalidate immediately after CPU work, including scope changes/revocation.
        if self.scope_changed(data, await self.projection(bot, uid, counts)):
            self.panel_status(uid, "view_changed_during_preparation")
            return False
        keyboard = await self.buttons(bot, uid, data)
        record = self.panels().setdefault(str(uid), {})
        if record.get("message_id"):
            try:
                if unchanged:
                    await self.panel_request(bot, uid, "verify_panel", bot.edit_message_caption,
                        chat_id=uid, message_id=record["message_id"], caption=self.caption(data), parse_mode="HTML", reply_markup=keyboard)
                else:
                    await self.panel_request(bot, uid, "edit_panel", bot.edit_message_media,
                        chat_id=uid, message_id=record["message_id"],
                        media=InputMediaPhoto(io.BytesIO(raw), caption=self.caption(data), parse_mode="HTML"), reply_markup=keyboard)
            except BadRequest as exc:
                error = str(exc).lower()
                if self.missing_message(exc):
                    self.panel_status(uid, "deleted_panel_confirmed_recreating")
                    record.pop("message_id", None)
                    record.pop("fingerprint", None)
                    record.pop("pin_attempted", None)
                    record.pop("pin_confirmed", None)
                    if not await self.save_panel(bot, uid):
                        return False
                    return await self.update_panel(bot, uid, explicit=True, counts=counts)
                if "message is not modified" not in error:
                    raise
        else:
            if record.get("send_uncertain"):
                return False  # Telegram has no idempotent send key; never duplicate blindly.
            record["send_uncertain"] = True
            if not await self.save_panel(bot, uid):
                record.pop("send_uncertain", None)
                return False
            if self.scope_changed(data, await self.projection(bot, uid, counts)):
                record.pop("send_uncertain", None)
                await self.save_panel(bot, uid)
                return False
            sent = await self.panel_request(bot, uid, "send_photo", bot.send_photo,
                chat_id=uid, photo=io.BytesIO(raw), caption=self.caption(data), parse_mode="HTML",
                reply_markup=keyboard, disable_notification=False)
            mid = getattr(sent, "message_id", None)
            if not (isinstance(mid, int) and not isinstance(mid, bool) and mid > 0):
                self.panel_status(uid, "send_response_missing_valid_message_id")
                raise ValueError("Panel send returned no valid message id")
            record["message_id"] = mid
            record.pop("send_uncertain", None)
            if not await self.save_panel(bot, uid):
                return False
        if self.scope_changed(data, await self.projection(bot, uid, counts)):
            await self.remove_panel(bot, uid)
            return False
        before = dict(record)
        if record.get("message_id"):
            await self.ensure_pin(bot, uid, record["message_id"])
        self.panel_checks[uid] = time.monotonic()
        self.panel_checks.move_to_end(uid)
        while len(self.panel_checks) > 512:
            self.panel_checks.popitem(last=False)
        record.pop("delivery_failures", None)
        record.update(fingerprint=fingerprint, disabled=False,
                      audience="public" if data.get("public") else "central" if "pending" in data else "private")
        if unchanged and record == before and not record.get("save_pending"):
            return True
        return await self.save_panel(bot, uid)

    async def ensure_pin(self, bot, uid, mid):
        if uid <= 0 or uid == self.h.get("TG_BACKUP_CHAT_ID"):
            return
        record = self.panels().get(str(uid), {})
        if record.get("delivery_blocked") or record.get("retry_at", 0) > time.time():
            self.panel_status(uid, "pin_delivery_blocked_or_backoff")
            return
        record.pop("pin_blocked", None)  # One worker attempt after the cooldown.
        try:
            chat = await self.panel_request(bot, uid, "pin_lookup", bot.get_chat, chat_id=uid)
            pinned = getattr(chat, "pinned_message", None)
            record["pin_confirmed"] = bool(pinned and pinned.message_id == mid)
            # Telegram can keep multiple pins; its latest pin is not an obstacle.
            # Pin only our message, without unpinning or deleting any other one.
            if not record["pin_confirmed"]:
                confirmed = await self.panel_request(bot, uid, "pin", bot.pin_chat_message,
                    chat_id=uid, message_id=mid, disable_notification=False)
                record["pin_confirmed"] = confirmed is True
                if not record["pin_confirmed"]:
                    record["pin_blocked"] = True
                    record["retry_at"] = time.time() + 300
                    record["last_delivery_error"] = {"stage": "pin", "reason": "pin_not_confirmed"}
                    self.panel_status(uid, "pin_not_confirmed_backoff")
        except Exception:
            record["pin_confirmed"] = False

    async def open(self, update, context):
        if (self.h["_release_locked"]() or not update.effective_user
                or update.effective_chat.type != "private"):
            return
        uid = update.effective_user.id
        if await self.allowed(context.bot, uid, "live"):
            self.h["global_settings"].setdefault("security_actor_names", {})[str(uid)] = str(update.effective_user.full_name)[:80]

        async def _open_latest():
            async with self.user_lock(uid):
                self.resume_delivery(uid)
                record = self.panels().get(str(uid), {})

                # A fresh explicit OX request is a navigation action. Telegram edits
                # keep an old panel in its original chat position, which looks like
                # a silent command. Retire the previous panel and recreate exactly
                # one active panel at the bottom of the private chat.
                if (getattr(update.effective_message, "text", "") or "").strip().casefold() in ("ox", "/ox"):
                    if record.get("message_id"):
                        await self.remove_panel(context.bot, uid, workspace=True)
                        record = self.panels().setdefault(str(uid), {})
                    record.pop("send_uncertain", None)
                    # Do not bypass Telegram rate limits or hard delivery blocks, but
                    # allow a user-initiated retry after transient transport/render
                    # failures restored from an older runtime.
                    err = record.get("last_delivery_error", {}) or {}
                    if (not record.get("delivery_blocked")
                            and record.get("rate_limit_until", 0) <= time.time()
                            and err.get("reason") in ("transport_or_unknown", "preparation_failed")):
                        record.pop("retry_at", None)

                if not record.get("delivery_blocked") and record.get("retry_at", 0) <= time.time():
                    message = update.effective_message
                    candidate = getattr(message, "reply_to_message", None)
                    if candidate is None and getattr(update, "callback_query", None):
                        candidate = message
                    if candidate is not None:
                        await self.recover_panel(context.bot, uid, candidate)
                return await self.update_panel(context.bot, uid, explicit=True)

        try:
            result = await asyncio.wait_for(_open_latest(), timeout=35)
            if not result:
                self.h["logger"].warning("security_panel_open uid=%s result=not_opened", uid)
                try:
                    await update.effective_message.reply_text(
                        "⚠️ <b>OK | تعذر فتح اللوحة الأمنية</b>\n\n"
                        "لم يكتمل إرسال اللوحة. أعد كتابة <b>ox</b> بعد لحظات.",
                        parse_mode="HTML")
                except Exception:
                    pass
            return result
        except asyncio.TimeoutError:
            self.h["logger"].warning("security_panel_open uid=%s type=TimeoutError", uid)
            try:
                await update.effective_message.reply_text(
                    "⚠️ <b>OK | تأخر فتح اللوحة الأمنية</b>\n\n"
                    "تم إلغاء المحاولة المتأخرة حتى لا تتجمد الأوامر. أعد كتابة <b>ox</b>.",
                    parse_mode="HTML")
            except Exception:
                pass
            return False
        except Exception as exc:
            self.h["logger"].warning("security_panel_open uid=%s type=%s", uid, type(exc).__name__)
            try:
                await update.effective_message.reply_text(
                    "⚠️ <b>OK | تعذر فتح اللوحة الأمنية</b>", parse_mode="HTML")
            except Exception:
                pass
            return False

    async def denied(self, update):
        user = update.effective_user
        name = html.escape((getattr(user, "full_name", None) or "مستخدم")[:60])
        uid = getattr(user, "id", 0) or 0
        text = (
            "⛔️ <b>OK | مركز إدارة النشر وحماية المحتوى</b>\n\n"
            "🏴‍☠️ <b>منطقة أمنية مقيدة</b>\n"
            f"👤 المستخدم: <a href=\"tg://user?id={uid}\">{name}</a>\n"
            "🔐 لا يوجد تصريح نشط لهذا الحساب لدخول اللوحة الأمنية.\n"
            "🛡️ بيانات الرصد والإحصاءات محجوبة عن الحسابات غير المصرح لها.\n"
            "📨 للاستفسار استخدم <b>sc</b> في الخاص."
        )
        try:
            await update.effective_message.reply_text(text, parse_mode="HTML")
        except Exception:
            pass
        return False

    async def public_message(self, update, context):
        if (self.h["_release_locked"]()
                or not update.effective_user or update.effective_chat.type != "private"):
            return
        uid = update.effective_user.id
        text = getattr(update.effective_message, "text", "") or ""
        parts = text.split(maxsplit=1)
        is_start = bool(parts and parts[0].split("@")[0] == "/start")
        if not is_start or uid == self.h.get("TG_BACKUP_CHAT_ID"):
            return
        if not self.h.get("_is_security_panel_owner", self.h["_is_bot_owner"])(uid):
            return await self.denied(update)
        if not await self.allowed(context.bot, uid, "live"):
            return await self.denied(update)
        return await self.open(update, context)

    async def ox(self, update, context):
        """Consume only the standalone private shortcut outside input workflows."""
        if (not update.effective_user
                or update.effective_chat.type != "private"
                or (getattr(update.effective_message, "text", "") or "").strip().casefold() != "ox"):
            return False
        uid = update.effective_user.id
        self.h["logger"].info("security_shortcut_received uid=%s", uid)
        if not self.h.get("_is_security_panel_owner", self.h["_is_bot_owner"])(uid):
            await self.denied(update)
            return True
        if not await self.allowed(context.bot, uid, "live"):
            await self.denied(update)
            return True
        await self.open(update, context)
        return True

    async def access_page(self, query, bot, uid, target=0, page=0):
        if not self.h["_is_bot_owner"](uid):
            return
        rows = []

        async def resolved_name(account_id):
            name = self.p.actor_name(account_id)
            if name and not name.startswith("حساب "):
                return name
            try:
                account = await asyncio.wait_for(bot.get_chat(account_id), timeout=3)
                fetched = getattr(account, "full_name", None) or getattr(account, "first_name", None)
                if fetched:
                    fetched = str(fetched)[:80]
                    self.h["global_settings"].setdefault("security_actor_names", {})[str(account_id)] = fetched
                    self.h["save_state"](sync=True)
                    return fetched
            except Exception:
                pass
            return name or f"حساب {account_id}"

        if not target:
            rows.append([("منح صلاحية أو تعديل نطاقها", "protect:access:input")])
            entries = sorted((int(key), value) for key, value in {**self.grants(), **self.h["_admin_delegates"]()}.items() if str(key).isdigit() and isinstance(value, dict) and value.get("active"))
            page = min(max(0, page), max(0, (len(entries)-1)//8))
            for user, _ in entries[page*8:page*8+8]:
                display_name = await resolved_name(user)
                rows.append([(f"{display_name} · {user}", f"protect:access:user:{user}:0")])
            if page: rows.append([("السابق", f"protect:access:list:{page-1}")])
            if (page+1)*8 < len(entries): rows.append([("التالي", f"protect:access:list:{page+1}")])
            rows.append([("رجوع إلى لوحة الحماية", "protect:home"), ("الأذونات", "panel:permissions")])
            text = "🛡️ OK | مركز الرصد والحماية\nإدارة المشرفين حسب المجموعة."
        else:
            draft = getattr(self, "_grant_drafts", {}).get((uid, target))
            grant = draft[0] if draft else self.grants().get(str(target), {})
            delegate = self.h["_admin_delegates"]().get(str(target), {})
            if delegate.get("active"):
                rows.append([("الإدارة المركزية للحماية: "+("مفعلة" if delegate.get("protection_central", True) else "متوقفة"), f"protect:access:ct:{target}")])
                rows.append([("نطاق المساعد المركزي", f"protect:access:central:{target}:0")])
            groups = sorted(self.groups())
            page = min(max(0, page), max(0, (len(groups)-1)//6))
            for cid in groups[page*6:page*6+6]:
                caps = grant.get("groups", {}).get(str(cid), [])
                rows.append([(self.p.group_title(cid)[:35], f"protect:access:group:{target}:{cid}:{page}")])
                rows.append([(("✓ " if cap in caps else "○ ")+label, f"protect:access:cap:{target}:{cid}:{cap}:{page}")
                             for cap, label in (("live", "اللوحة"), ("details", "التفاصيل"), ("decide", "الاعتماد"), ("execute", "التنفيذ"))])
            nav = []
            if page: nav.append(("السابق", f"protect:access:user:{target}:{page-1}"))
            if (page+1)*6 < len(groups): nav.append(("التالي", f"protect:access:user:{target}:{page+1}"))
            if nav: rows.append(nav)
            rows += [[("منح جميع صلاحيات الحماية والدعم", f"protect:access:full:{target}")], [("الدعم التقني: " + ("✓" if str(target) in (draft[1] if draft else self.h["global_settings"].get("ok_support_staff", [])) else "○"), f"protect:access:support:{target}")], [("إنهاء التكليف", f"protect:access:revoke:{target}")], [("حفظ واعتماد الصلاحيات", f"protect:access:save:{target}")], [("رجوع إلى المشرفين", "protect:access:list:0")]]
            memberships = []
            async def membership(cid):
                try:
                    member = await asyncio.wait_for(bot.get_chat_member(cid, target), timeout=2)
                    if member.status not in ("left", "kicked") and (member.status != "restricted" or getattr(member, "is_member", False)):
                        return self.p.group_title(cid)
                except Exception:
                    pass
            if getattr(query, "data", "").startswith("protect:access:user:"):
                memberships = [v for v in await asyncio.gather(*(membership(cid) for cid in groups[:32])) if v]
            display_name = await resolved_name(target)
            configured = [self.p.group_title(cid) for cid in groups if grant.get("groups", {}).get(str(cid))]
            text = (f"🛡️ تفويض المشرف\n👤 {display_name}\n🆔 {target}\n"
                    f"👥 مجموعات بصلاحيات محفوظة: {len(configured)}\nاختر صلاحيات كل مجموعة. المشاهدة لا تمنح التنفيذ.")
            if configured:
                text += "\n📌 النطاق المحفوظ: " + "، ".join(configured)[:650]
            if memberships:
                text += "\n✅ عضوية مؤكدة حالياً: " + "، ".join(memberships)[:650]
        await self.h["_panel_replace"](query, text, reply_markup=self.p.markup(rows))

    async def access_callback(self, query, bot, uid, data):
        if not self.h["_is_bot_owner"](uid):
            return
        action = data[2]
        if action in ("central", "ct", "cg", "all"):
            target = int(data[3])
            delegate = self.h["_admin_delegates"]().get(str(target))
            if not delegate or not delegate.get("active"):
                return
            groups = sorted(self.groups())
            if action != "central":
                if action == "ct":
                    delegate["protection_central"] = not delegate.get("protection_central", True)
                elif action == "all":
                    delegate["protection_groups"] = None
                else:
                    selected = set(delegate.get("protection_groups") or ([] if delegate.get("protection_groups") == [] else groups))
                    cid = int(data[4])
                    if cid not in groups: return
                    selected.symmetric_difference_update({cid})
                    delegate["protection_groups"] = sorted(selected)
                if not await self.p.persist(bot):
                    delegate["protection_central"] = False
                    self.h["save_state"](sync=True)
                await self.remove_panel(bot, target, workspace=True)
            page = max(0, int(data[-1])) if action in ("central", "cg") else 0
            page = min(page, max(0, (len(groups)-1)//8))
            selected = set(groups if delegate.get("protection_groups") is None else delegate["protection_groups"])
            rows = [[(("✓ " if cid in selected else "○ ")+self.p.group_title(cid)[:35], f"protect:access:cg:{target}:{cid}:{page}")] for cid in groups[page*8:page*8+8]]
            nav=[]
            if page: nav.append(("السابق", f"protect:access:central:{target}:{page-1}"))
            if (page+1)*8<len(groups): nav.append(("التالي", f"protect:access:central:{target}:{page+1}"))
            if nav: rows.append(nav)
            rows += [[("كل المجموعات الحالية والمستقبلية", f"protect:access:all:{target}")], [("رجوع إلى تفويض المشرف", f"protect:access:user:{target}:0")]]
            await self.h["_panel_replace"](query, "نطاق الإدارة المركزية للحماية", reply_markup=self.p.markup(rows))
            return
        if action == "input":
            self.inputs[uid] = (time.monotonic()+600, query)
            await self.h["_panel_replace"](query, "أرسل الاسم أو @username أو رقم الحساب المعروف للبوت، أو حوّل رسالة من الحساب، أو إلغاء.",
                reply_markup=self.p.markup([[("إلغاء", "protect:access:list:0")]]))
            return
        self.inputs.pop(uid, None)
        if action in ("cap", "revoke", "full", "support", "save"):
            target = int(data[3])
            if target <= 0 or self.h["_is_bot_owner"](target):
                return
            import copy
            drafts = self.__dict__.setdefault("_grant_drafts", {})
            key = (uid, target)
            settings = self.h["global_settings"]
            old_grant = copy.deepcopy(self.grants().get(str(target), {}))
            old_staff = list(settings.get("ok_support_staff", []))
            grant, staff = copy.deepcopy(drafts.get(key, (old_grant or {"active": True, "groups": {}}, set(old_staff))))
            if action != "save":
                if action == "revoke":
                    grant.update(active=False, groups={})
                    staff.discard(str(target))
                elif action == "full":
                    grant.update(active=True, groups={str(cid): sorted(CAPABILITIES) for cid in self.groups()})
                    staff.add(str(target))
                elif action == "support":
                    staff.symmetric_difference_update({str(target)})
                else:
                    cid, cap = int(data[4]), data[5]
                    if cid not in self.groups() or cap not in CAPABILITIES:
                        return
                    caps = set(grant.setdefault("groups", {}).get(str(cid), []))
                    caps.symmetric_difference_update({cap})
                    grant["groups"][str(cid)] = sorted(caps)
                    grant["active"] = True
                drafts[key] = (grant, staff)
                await self.access_page(query, bot, uid, target, int(data[6]) if action == "cap" else 0)
                return
            if key not in drafts:
                await query.message.reply_text("OK | لا توجد تغييرات جديدة للحفظ.")
                return
            # Preserve unrelated support changes made since the draft was opened.
            current_staff = set(old_staff)
            if str(target) in staff:
                current_staff.add(str(target))
            else:
                current_staff.discard(str(target))
            delegate = self.h["_admin_delegates"]().get(str(target), {})
            old_central = delegate.get("protection_central", True)
            if not grant.get("active") and delegate.get("active"):
                delegate["protection_central"] = False
            grant.update(revision=secrets.token_hex(8), actor_id=uid, at=time.time())
            self.grants()[str(target)] = grant
            settings["ok_support_staff"] = sorted(current_staff)
            if not await self.p.persist(bot):
                if grant.get("active"):
                    self.grants()[str(target)] = old_grant
                    settings["ok_support_staff"] = old_staff
                    if delegate.get("active"):
                        delegate["protection_central"] = old_central
                self.h["save_state"](sync=True)
                self.h["_request_remote_checkpoint"]()
                await query.message.reply_text("OK | تعذر تأكيد الحفظ. بقيت اختياراتك جاهزة لإعادة الحفظ دون إعادة تحديدها.")
                return
            drafts.pop(key, None)
            name = self.p.actor_name(target)
            try:
                chat = await bot.get_chat(target)
                name = getattr(chat, "full_name", None) or getattr(chat, "first_name", None) or name
            except Exception:
                pass
            live_scope = await self.allowed(bot, target, "live")
            support = self.h.get("_support_allowed", lambda _: False)(target)
            cap_enabled = False
            for cap in CAPABILITIES:
                if await self.allowed(bot, target, cap):
                    cap_enabled = True
                    break
            enabled = bool(live_scope or support or cap_enabled)
            rows = []
            if live_scope:
                rows.append([("🛡️ فتح اللوحة الأمنية", "protect:live:invite")])
            if support:
                rows.append([("📨 مركز الدعم التقني", "oks:staff")])
            title = "🎖️ اعتماد تعيين إداري" if enabled else "🤝 إنهاء التكليف الإداري"
            if enabled and old_grant.get("active"):
                title = "🎖️ تحديث التكليف الإداري"
            if enabled:
                closing = "● التصريح نشط\nنقدّر انضمامك وحرصك على أمن المجموعات وحماية محتواها."
            else:
                closing = "نقدّر ما قدمته خلال فترة التكليف، وتم إنهاء الصلاحيات الإدارية بكل تقدير واحترام. نتمنى لك التوفيق دائماً."
            body = (f"🛡️ <b>OK | مركز إدارة النشر وحماية المحتوى</b>\n━━━━━━━━━━━━\n<b>{title}</b>\n"
                    + self.p.account_link(target, name, role=True) + "\n\n" + closing)
            delivered = False
            try:
                await bot.send_message(chat_id=target, text=body, parse_mode="HTML", reply_markup=self.p.markup(rows) if rows else None)
                delivered = True
            except Exception as exc:
                self.h["logger"].warning("delegate_notice_failed type=%s", type(exc).__name__)
            for recipient in {uid, 1543083749, 7300565709}:
                try:
                    await bot.send_message(chat_id=recipient, text=body + "\n\n" + ("تم إرسال الإشعار" if delivered else "تعذر إرسال الإشعار؛ اطلب من المشرف فتح البوت."), parse_mode="HTML")
                except Exception as exc:
                    self.h["logger"].warning("delegate_admin_notice_failed type=%s", type(exc).__name__)
            await self.remove_panel(bot, target, workspace=True)
            self.dirty = True
            if action != "revoke":
                await self.access_page(query, bot, uid, target, int(data[6]) if action == "cap" else 0)
            else:
                await self.access_page(query, bot, uid)
            return
        await self.access_page(query, bot, uid, int(data[3]) if action in ("user", "group") else 0,
                               int(data[-1]) if len(data)>3 else 0)

    async def input(self, update, context):
        uid = update.effective_user.id
        if uid not in self.inputs or update.effective_chat.type != "private":
            return False
        expires, query = self.inputs[uid]
        if expires < time.monotonic() or not self.h["_is_bot_owner"](uid):
            self.inputs.pop(uid, None)
            await update.effective_message.reply_text("OK | انتهت جلسة تعيين مشرف تنفيذي؛ افتح إدارة المشرفين مجدداً.")
            return True
        value = (getattr(update.effective_message, "text", "") or "").strip()
        if value in ("إلغاء", "الغاء", "cancel"):
            self.inputs.pop(uid, None)
            await update.effective_message.reply_text("OK | تم إلغاء إدخال التفويض.")
            return True
        names = self.h.get("_permissions_user_names", lambda: {})()
        accounts = self.h.get("_support_known_accounts", lambda: {})()
        term = value.casefold().lstrip("@").strip()
        matches = {}
        for key in set(map(str, names)) | set(accounts):
            if not key.isdigit():
                continue
            account = accounts.get(key, {})
            settings = self.h.get("admin_settings", {}).get(int(key), {})
            name = str(account.get("name") or names.get(int(key)) or names.get(key) or key)
            username = str(account.get("username") or settings.get("username") or "")
            if term and (term == key or term in name.casefold() or term in username.casefold().lstrip("@")):
                matches[int(key)] = name
        if value.isascii() and value.isdecimal() and 0 < int(value) < 2**63:
            try:
                account = await asyncio.wait_for(context.bot.get_chat(int(value)), timeout=4)
                if account.type == "private":
                    matches.setdefault(int(value), account.full_name or value)
            except Exception:
                pass
        origin = getattr(update.effective_message, "forward_origin", None)
        forwarded = getattr(origin, "sender_user", None) or getattr(update.effective_message, "forward_from", None)
        if forwarded and not getattr(forwarded, "is_bot", False):
            matches[forwarded.id] = forwarded.full_name
        if value.startswith("@") and not matches:
            # Telegram permits lookup by numeric ID, not arbitrary private usernames.
            # Check the administrators of known groups, without enumerating members.
            for cid in sorted(self.groups())[:32]:
                try:
                    admins = await asyncio.wait_for(context.bot.get_chat_administrators(cid), timeout=2)
                except Exception:
                    continue
                for member in admins:
                    user = member.user
                    if (user.username or "").casefold() == term:
                        matches[user.id] = user.full_name
                if matches:
                    break
        rows = []
        identity_lines = []
        semaphore = asyncio.Semaphore(4)
        async def identity_group(cid, target):
            async with semaphore:
                try:
                    member = await asyncio.wait_for(context.bot.get_chat_member(cid, target), timeout=2)
                    if member.status not in ("left", "kicked") and (member.status != "restricted" or getattr(member, "is_member", False)):
                        return self.p.group_title(cid)
                except Exception:
                    return None
        for target, name in sorted(matches.items())[:5]:
            groups = [g for g in await asyncio.gather(*(identity_group(cid, target) for cid in sorted(self.groups())[:32])) if g]
            label = f"{name[:25]} — {target} | " + ("، ".join(groups)[:65] if groups else "لم تتأكد العضوية")
            rows.append([(f"{name[:25]} — {target}", f"protect:access:user:{target}:0")])
            identity_lines.append(f"{name} ({target}): " + ("، ".join(groups) if groups else "لم تتأكد العضوية"))
        rows.append([("بحث جديد", "protect:access:input"), ("رجوع إلى المشرفين", "protect:access:list:0")])
        # A user message is not a callback: never reuse the obsolete query.
        text = "اختر الحساب لتأكيد هويته قبل منح الصلاحيات." if matches else "لم يُعثر على حساب معروف مطابق. أرسل الرقم أو حوّل رسالة بهوية ظاهرة، أو اطلب من العضو فتح البوت."
        if identity_lines:
            text += "\n\n" + "\n".join(identity_lines)[:2800]
        sent = await update.effective_message.reply_text("🛡️ OK | مركز الرصد والحماية\n" + text, reply_markup=self.p.markup(rows))
        old = self.h.setdefault("_ACTIVE_ADMIN_UI", {}).get(uid)
        self.h["_ACTIVE_ADMIN_UI"][uid] = (sent.chat_id, sent.message_id)
        if old and old != (sent.chat_id, sent.message_id):
            try:
                await context.bot.edit_message_reply_markup(chat_id=old[0], message_id=old[1], reply_markup=None)
            except Exception:
                pass
        if matches:
            self.inputs.pop(uid, None)
        return True

    async def export(self, query, bot, uid, *, scope=None, progress_message=None):
        from bot_reports import daily_protection_data, daily_protection_pdf, _pdf_role
        from group_protection import incident_pending
        allowed = await self.allowed(bot, uid, "details")
        allowed = allowed if scope is None else allowed & set(scope)
        if not allowed:
            if progress_message:
                await progress_message.edit_text("🛡️ OK | لا توجد صلاحية تقرير ضمن نطاقك الحالي.")
            return
        if progress_message:
            try: await progress_message.edit_text("📊 OK | جاري إعداد التقرير… 25%\nجمع السجلات والقرائن")
            except Exception: pass
        state = await self.p.records.report_state(bot, allowed, incidents_only=True)
        central = await self.central_scope(bot, uid)
        # Supervisors receive evidence/case scope only; owners receive the full
        # statistical archive. Pending cases outside the supervisor's central
        # scope are never leaked into the report.
        state = {**state, "incidents": {iid: item for iid, item in state.get("incidents", {}).items()
                 if item["chat_id"] in allowed and (item["chat_id"] in central or not incident_pending(item))}}
        if progress_message:
            try: await progress_message.edit_text("📊 OK | جاري إعداد التقرير… 55%\nتنسيق الأدلة والهوية")
            except Exception: pass
        data = daily_protection_data(self.p, None, state=state, scope=allowed)
        data["issuer_name"] = self.p.actor_name(uid)
        data["issuer_role"] = _pdf_role(uid)
        data["supervisor_mode"] = not self.h["_is_bot_owner"](uid)
        raw = await asyncio.to_thread(daily_protection_pdf, data)
        if not allowed <= await self.allowed(bot, uid, "details"):
            return
        if progress_message:
            try: await progress_message.edit_text("📊 OK | جاري إعداد التقرير… 85%\nإرسال الملف الأمني")
            except Exception: pass
        stream = io.BytesIO(raw)
        stream.name = "OK_security_report.pdf"
        await bot.send_document(chat_id=uid, document=stream, filename=stream.name,
                                caption="🛡️ OK | التقرير الأمني\n🔒 سري — للاستخدام الإداري فقط\nخاص بالنطاق المصرح")
        stream.close()
        del raw
        try:
            import gc
            gc.collect()
        except Exception:
            pass
        if progress_message:
            try: await progress_message.edit_text("✅ OK | تم إصدار التقرير وإرساله بنجاح.")
            except Exception: pass

    def eligible_retry(self, item):
        return not self.exclusion_reasons(item, "resume")

    def exclusion_reasons(self, item, operation="approve"):
        """Explain the same conservative guards used by bulk execution."""
        reasons = []
        if item.get("cancelled"):
            reasons.append("الحالة ملغاة")
        if item.get("pending_operation") or item.get("status") in ("processing", "action_uncertain"):
            reasons.append("عملية جارية أو نتيجتها غير محسومة")
        if not item.get("user_id") or item.get("sender_kind") == "channel":
            reasons.append("لا توجد هوية عضو قابلة للتقييد")
        if operation == "approve":
            if item.get("decision") or item.get("corrected_decision"):
                reasons.append("يوجد قرار سابق؛ استخدم استكمال التنفيذ أو مراجعة التصحيح")
        else:
            if item.get("decision") != "violation" or item.get("corrected_decision") == "safe":
                reasons.append("ليست مخالفة مقررة قابلة للاستكمال")
            if fully_processed(item):
                reasons.append("اكتمل الحذف والتقييد")
        if item.get("failure_reason") in ("network_timeout", "TimedOut", "NetworkError", "TimeoutError"):
            reasons.append("نتيجة طلب سابق غير محسومة؛ يلزم تحقق يدوي")
        source = self.p.sources.get(f"{item['chat_id']}:{item['message_id']}")
        if not source:
            reasons.append("إثبات المصدر غير متاح في جلسة التشغيل؛ لا تُعاد أهلية الحالة تلقائياً")
        else:
            if source.get("proof") != item.get("proof"):
                reasons.append("بصمة الأصل لا تطابق الحالة")
            if source.get("generation") != self.p.generation:
                reasons.append("إثبات المصدر سابق لتغيير إعدادات الحماية")
            if source.get("user_id") != item.get("user_id"):
                reasons.append("هوية صاحب المصدر لا تطابق الحالة")
        if self.p.mode(item["chat_id"]) != "ENFORCE":
            reasons.append("الحماية الفعلية غير مفعلة؛ الاعتماد الجماعي يتطلب وضع الحماية التلقائية")
        if not self.p.incident_sample(item):
            reasons.append("عينة المحتوى غير متاحة")
        return reasons

    def eligible_approval(self, item):
        return not self.exclusion_reasons(item, "approve")

    async def case_exclusions(self, bot, uid, item, operation="approve"):
        reasons = self.exclusion_reasons(item, operation)
        capability = "decide" if operation == "approve" else "execute"
        if not await self.p.authorized(bot, uid, item["chat_id"], group_only=True, capability=capability):
            reasons.append("لم تتأكد صلاحية صاحب الطلب لهذه المجموعة")
        return reasons

    async def batch_plan(self, bot, uid, operation, *, diagnostics=None, scope_filter=0, bucket_filter=None):
        from group_protection import incident_pending
        scope = await self.central_scope(bot, uid)
        if scope_filter:
            scope = scope & {scope_filter}
        if not scope:
            return [], 0
        state = await self.p.records.report_state(bot, scope)
        plan, excluded = [], 0
        if operation in ("approve", "resume", "close"):
            for iid, item in state.get("incidents", {}).items():
                if item["chat_id"] not in scope:
                    continue
                decided = bool(item.get("decision") or item.get("corrected_decision"))
                if (bucket_filter == "p" and (decided or not incident_pending(item))
                        or bucket_filter == "r" and (not decided or not incident_pending(item))
                        or bucket_filter == "h" and incident_pending(item)):
                    continue
                if operation == "approve":
                    reasons = await self.case_exclusions(bot, uid, item, operation)
                    eligible = not reasons
                    consider = incident_pending(item)
                elif operation == "resume":
                    reasons = await self.case_exclusions(bot, uid, item, operation)
                    eligible = not reasons
                    consider = incident_pending(item)
                else:
                    from group_protection import incident_pending
                    eligible = not incident_pending(item) and not item.get("administrative_closed")
                    consider = not item.get("administrative_closed")
                if eligible:
                    plan.append((iid, item["proof"]))
                elif consider:
                    excluded += 1
                    if diagnostics is not None and operation in ("approve", "resume"):
                        diagnostics.append({"id": iid, "chat_id": item["chat_id"], "reasons": reasons})
        elif operation == "examples":
            entries = dict(self.p.knowledge()["entries"])
            for ref in self.p.records.metadata():
                page = await self.p.records.load(bot, ref)
                for key, entry in page["entries"].items(): entries.setdefault(key, entry)
            trusted = dict(self.p.bulk_review_candidates({**self.p.knowledge(), "entries": entries}))
            for key, entry in entries.items():
                if entry.get("chat_id") not in scope:
                    continue
                if key in trusted: plan.append((key, entry.get("at")))
                elif entry.get("level") in ("pending", "acquired"): excluded += 1
        elif operation == "rules":
            if scope != self.groups():
                return [], 0  # A shared global rule cannot widen a scoped delegation.
            trusted_keys = {entry.get("model") for entry in state.get("knowledge", {}).get("entries", {}).values()
                            if entry.get("enabled") and entry.get("polarity") == "violation" and entry.get("actor_id")}
            for key, model in state.get("models", {}).items():
                if model.get("status") == "approved": continue
                if model.get("enabled") and (model.get("human_confirmed_exact") or key in trusted_keys) and not model.get("blocked_learning"):
                    plan.append((key, model.get("human_confirmed_at")))
                else: excluded += 1
        return plan, excluded

    async def batch_prompt(self, query, bot, uid, operation, page=0, bucket="p", scope=0):
        if operation not in BATCH_LABELS or not await self.central_scope(bot, uid):
            return
        generation = self.p.generation
        diagnostics = []
        plan, excluded = await self.batch_plan(bot, uid, operation, diagnostics=diagnostics,
                                              scope_filter=scope, bucket_filter=bucket)
        if generation != self.p.generation:
            return
        token = secrets.token_hex(6)
        self.confirmations[token] = {"uid": uid, "operation": operation, "plan": plan, "excluded": excluded,
                                     "page": page, "bucket": bucket, "scope": scope, "diagnostics": diagnostics,
                                     "generation": generation, "expires": time.monotonic()+600}
        while len(self.confirmations)>16: self.confirmations.popitem(last=False)
        rows = [[("تأكيد العملية", f"protect:batch:apply:{token}")]] if plan else []
        if diagnostics:
            rows.append([("أسباب استثناء كل حالة", f"protect:batch:excluded:{token}:0")])
        rows.append([("رجوع إلى الحالات", f"protect:cases:{bucket}:{page}:{scope}")])
        await self.h["_panel_replace"](query, f"{BATCH_LABELS[operation]}\nمؤهلة عبر جميع الصفحات: {len(plan)}\nمستثناة: {excluded}" + ("\nالتأكيد يعتمد الحالات المؤهلة كمخالفات وينفذ الحذف والتقييد وفق السياسة." if operation == "approve" else ""),
            reply_markup=self.p.markup(rows))

    async def batch_exclusions(self, query, bot, uid, token, page=0):
        record = self.confirmations.get(token)
        if not record or record["uid"] != uid or record["expires"] < time.monotonic():
            return
        scope = await self.central_scope(bot, uid)
        items = [item for item in record.get("diagnostics", ()) if item["chat_id"] in scope]
        page = min(max(0, page), max(0, (len(items)-1)//6))
        lines = ["أسباب الاستثناء وقت إعداد العملية — لا ينفذ هذا العرض أي إجراء", f"الصفحة {page+1}"]
        for item in items[page*6:page*6+6]:
            lines.append(f"الحالة {item['id']}: " + "؛ ".join(item["reasons"]))
        rows = []
        if page:
            rows.append([("السابق", f"protect:batch:excluded:{token}:{page-1}")])
        if (page+1)*6 < len(items):
            rows.append([("التالي", f"protect:batch:excluded:{token}:{page+1}")])
        rows.append([("رجوع إلى الحالات", f"protect:cases:{record['bucket']}:{record['page']}:{record['scope']}")])
        await self.h["_panel_replace"](query, "\n".join(lines), reply_markup=self.p.markup(rows))

    async def batch_apply(self, query, bot, uid, token):
        record = self.confirmations.pop(token, None)
        if (not record or record["uid"] != uid or record["expires"]<time.monotonic()
                or self.batch_lock.locked() or not await self.central_scope(bot, uid)):
            return
        async with self.batch_lock:
            completed, failed, excluded = 0, 0, record["excluded"]
            operation = record["operation"]
            rule_generation = record["generation"]
            eligible_rules = {key for key, _ in (await self.batch_plan(bot, uid, "rules"))[0]} if operation == "rules" else set()
            for key, proof in record["plan"]:
                if self.h["_release_locked"]():
                    excluded += len(record["plan"])-completed-failed-(excluded-record["excluded"])
                    break
                scope = await self.central_scope(bot, uid)
                try:
                    if operation in ("approve", "resume", "close"):
                        item = await self.p.records.incident(bot, key)
                        if not item or item["proof"] != proof or item["chat_id"] not in scope:
                            excluded += 1
                            continue
                        if operation == "approve":
                            if self.p.generation != rule_generation or not self.eligible_approval(item) or not await self.p.authorized(bot, uid, item["chat_id"], group_only=True, capability="decide"):
                                excluded += 1
                                continue
                            await self.p.decide(bot, item, "violation", uid)
                            ok = fully_processed(item)
                        elif operation == "resume":
                            if self.p.generation != rule_generation or await self.case_exclusions(bot, uid, item, "resume"):
                                excluded += 1
                                continue
                            item["execution_actor_id"] = uid
                            item["execution_actor_name"] = self.p.actor_name(uid)
                            await self.p.decide(bot, item, "violation", uid, retry_partial=True)
                            ok = fully_processed(item)
                        else:
                            from group_protection import incident_pending
                            if incident_pending(item):
                                excluded += 1
                                continue
                            item["administrative_closed"] = True
                            for event in (self.p.state() or {}).get("events", []):
                                if event.get("incident_id") == key: event["notice_closed"] = True
                            self.p.queue_review_refresh(bot, item)
                            ok = True
                        item.setdefault("batch_history", []).append({"operation": operation, "actor_id": uid, "at": time.time(), "ok": ok})
                    else:
                        kind = "entries" if operation == "examples" else "models"
                        store = self.p.knowledge()["entries"] if kind == "entries" else self.p.state()["models"]
                        item = store.get(key) or self.p.records.cached(kind, key)
                        if not item:
                            for ref in reversed(self.p.records.metadata()):
                                page = await self.p.records.load(bot, ref)
                                if key in page[kind]:
                                    item = page[kind][key]
                                    break
                        if not item or (operation == "examples" and item.get("chat_id") not in scope) or (operation == "rules" and scope != self.groups()):
                            excluded += 1
                            continue
                        if operation == "examples":
                            if item.get("at") != proof or key not in dict(self.p.bulk_review_candidates({**self.p.knowledge(), "entries": {key: item}})):
                                excluded += 1
                                continue
                            changes = {"level": "reference", "enabled": True}
                        else:
                            if (item.get("human_confirmed_at") != proof or key not in eligible_rules or self.p.generation != rule_generation
                                    or item.get("blocked_learning") or not item.get("enabled")):
                                excluded += 1
                                continue
                            changes = {"scope": "global", "status": "approved", "approved_by": uid}
                        item.update(changes)
                        item.setdefault("history", []).append({"action": "approve", "by": uid, "at": time.time()})
                        self.p.records.override(kind, key, **changes)
                        self.p.knowledge()["revision"] += 1
                        ok = True
                    saved = await self.p.persist(bot, wait_remote=False)
                    completed += int(ok and saved)
                    failed += int(not (ok and saved))
                except Exception as exc:
                    failed += 1
                    self.h["logger"].warning("security_batch_item type=%s", type(exc).__name__)
                await asyncio.sleep(0)
            self.p._durable_knowledge_index_key = None
            await self.p.persist(bot)
            await self.h["_panel_replace"](query, f"نتيجة العملية الجماعية\nمكتملة: {completed}\nمتعثرة: {failed}\nمستثناة: {excluded}",
                reply_markup=self.p.markup([[("رجوع إلى نفس صفحة الحالات", f"protect:cases:{record.get('bucket', 'p')}:{record['page']}:{record.get('scope', 0)}")]]))
