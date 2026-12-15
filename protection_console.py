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

CAPABILITIES = {
    "live": "مشاهدة لوحة الأداء الأمني الحية",
    "details": "مشاهدة تفاصيل المخالفات المعالجة",
    "decide": "اعتماد المخالفات واتخاذ القرارات",
    "execute": "تنفيذ الإجراءات ورفع القيود",
}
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
            int(fully_processed(item)), int(incident_pending(item)))


def case_stamp(item):
    return max([item.get(key) or 0 for key in ("at", "decided_at", "executed_at")]
               + [change.get("at") or 0 for change in item.get("corrections", ())])


def render_card(values, *, central=False, protection="", logo=None):
    """Reusable 1000x500 local vector template; Arabic shaping uses MuPDF."""
    import pymupdf as fitz
    doc = fitz.open()
    page = doc.new_page(width=1000, height=500)
    navy, panel, cyan, green, orange = "071626", "10283D", "36D5FF", "42F2AB", "FFB347"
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
    label((45, 100, 816, 137), "OK  |  لوحة الأداء الأمني الحية", 22, cyan)
    metrics = [("المخالفات المرصودة", values["detected"], cyan), ("المخالفات المعالجة", values["processed"], green)]
    if values.get("public"):
        metrics.append(("المجموعات المتصلة", values["network_groups"], cyan))
    if central:
        metrics.append(("بانتظار المراجعة", values["pending"], orange if values["pending"] else green))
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
        label((x+18, 348, x+width-18, 377), "حالة مؤكدة التنفيذ" if index == 1 else "مجموعة متصلة" if values.get("public") and index == 2 else "ضمن النطاق المصرح", 15, "9FBAD0", False, "center")
    footer = ("لا تدخل إداري مطلوب" if not values.get("pending") else "حالات بانتظار المراجعة") if central else "إنجازات حماية المحتوى" if values.get("public") else "إحصائيات مجموعاتك المصرح بها"
    label((45, 416, 705, 464), footer, 22, green if not values.get("pending") else orange, True)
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
        self.lock = asyncio.Lock()
        self.inputs = {}
        self.confirmations = OrderedDict()
        self.image_cache = OrderedDict()
        self.batch_lock = asyncio.Lock()
        self.update_cursors = {}
        self.description_value = None
        self.description_at = -300
        self.role_cache = {}  # Brief cache of group-admin status for public-only display.

    def public_enabled(self):
        return (self.p.state() or {}).get("public_achievements", True) is True

    def managers_enabled(self):
        return (self.p.state() or {}).get("manager_achievements", True) is True

    def always_visible(self, uid):
        # The two bot owners and explicitly active delegated assistants retain the panel.
        return (self.h["_is_bot_owner"](uid) or
                isinstance(self.h["_admin_delegates"]().get(str(uid)), dict) and
                self.h["_admin_delegates"]()[str(uid)].get("active") is True)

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
        return sum(1 for cid in self.groups() if cid != self.h.get("TG_BACKUP_CHAT_ID") and self.h["known_chats"].get(cid, {}).get("ok_bot_present", True))

    def grants(self):
        return self.h["global_settings"].setdefault("protection_access", {})

    async def central_scope(self, bot, uid):
        groups = self.groups()
        if self.h["_is_bot_owner"](uid):
            return groups
        grant = self.h["_admin_delegates"]().get(str(uid))
        if not isinstance(grant, dict) or grant.get("active") is not True or grant.get("protection_central", True) is not True:
            return set()
        if not await self.h["_is_current_group_admin"](bot, uid):
            return set()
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
            if key not in latest or row[2] > latest[key][2]:
                latest[key] = row
        for row in latest.values():
            iid, cid, _, _, detected, processed, pending = row
            target = counts.setdefault(int(cid), [0, 0, 0])
            for i, value in enumerate((detected, processed, pending)):
                target[i] += value
        return counts

    async def projection(self, bot, uid, counts=None):
        scope = await self.allowed(bot, uid, "live")
        central_scope = await self.central_scope(bot, uid)
        if not scope:
            if not self.always_visible(uid):
                admin_visible, public_visible = self.managers_enabled(), self.public_enabled()
                # Avoid a Telegram membership lookup if both audiences have the same visibility.
                if admin_visible == public_visible:
                    if not admin_visible:
                        return None
                else:
                    manager = await self.is_group_manager(bot, uid)
                    if not (admin_visible if manager else public_visible):
                        return None
            counts = self.stats() if counts is None else counts
            return {"detected": sum(row[0] for row in counts.values()),
                    "processed": sum(row[1] for row in counts.values()), "public": True,
                    "network_groups": self.network_groups()}
        counts = self.stats() if counts is None else counts
        detected = sum(counts.get(cid, [0, 0, 0])[0] for cid in scope)
        processed = sum(counts.get(cid, [0, 0, 0])[1] for cid in scope)
        data = {"detected": detected, "processed": processed, "groups": sorted(scope)}
        if central_scope:
            data["pending"] = sum(counts.get(cid, [0, 0, 0])[2] for cid in central_scope)
            data["central_groups"] = sorted(central_scope)
            enforcing = [cid for cid in central_scope if self.p.mode(cid) == "ENFORCE" and cid in self.p.armed]
            data["protection"] = "حماية فعلية" if len(enforcing) == len(central_scope) else "حماية جزئية" if enforcing else "مراقبة" if any(self.p.mode(cid) == "MONITOR" for cid in central_scope) else "متوقفة"
        return data

    def caption(self, data):
        value = f"🛡️ <b>OK</b>  🔵 رصد {data['detected']:,}  🟢 عولج {data['processed']:,}"
        if data.get("public"):
            value += f"  🌐 المجموعات المتصلة {data['network_groups']:,}"
        else:
            value += f"  🌐 مجموعات النطاق {len(data.get('groups', [])):,}"
        if "pending" in data:
            value += f"  🟠 تدخل {data['pending']:,}" if data["pending"] else "  ✅ لا تدخل مطلوب"
        return value

    async def buttons(self, bot, uid, data):
        if data.get("public"):
            return None
        rows = []
        if "pending" in data:
            rows = [[("المخالفات المعالجة", "protect:cases:h:0:0"),
                     (f"مراجعة المخالفات ({data['pending']})", "protect:cases:p:0:0")]]
        elif await self.allowed(bot, uid, "details"):
            rows = [[("المخالفات المعالجة المصرح بها", "protect:cases:h:0:0")]]
        if not self.always_visible(uid):
            rows.append([("إيقاف لوحتي", "protect:live:hide")])
        return self.p.markup(rows)

    def panels(self):
        return self.h["global_settings"].setdefault("security_live_panels", {})

    async def image(self, data):
        visual = {key: data[key] for key in ("detected", "processed", "pending", "protection", "public", "network_groups") if key in data}
        key = hashlib.sha256(json.dumps(visual, sort_keys=True).encode()).hexdigest()
        if key not in self.image_cache:
            self.image_cache[key] = await asyncio.to_thread(render_card, data, central="pending" in data, protection=data.get("protection", ""))
            while len(self.image_cache) > 4:
                self.image_cache.popitem(last=False)
        self.image_cache.move_to_end(key)
        return key, self.image_cache[key]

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

    async def update_panel(self, bot, uid, *, explicit=False, counts=None):
        from telegram import InputMediaPhoto
        from telegram.error import BadRequest
        if uid == self.h.get("TG_BACKUP_CHAT_ID"):
            return False
        data = await self.projection(bot, uid, counts)
        record = self.panels().get(str(uid))
        if record and record.get("audience") in ("central", "private") and data and data.get("public") and not explicit:
            await self.remove_panel(bot, uid, workspace=True)
            return False
        if not data:
            if record and not record.get("disabled"):
                await self.remove_panel(bot, uid)
            return False
        if not explicit and (not record or record.get("disabled")):
            return False
        fingerprint = hashlib.sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()
        if record and record.get("fingerprint") == fingerprint and not record.get("disabled"):
            if not explicit:
                return True
            # Explicit opening also verifies the stored message still exists.
        _, raw = await self.image(data)
        # Revalidate immediately after CPU work, including scope changes/revocation.
        if await self.projection(bot, uid, counts) != data:
            return False
        keyboard = await self.buttons(bot, uid, data)
        record = self.panels().setdefault(str(uid), {})
        if record.get("message_id"):
            try:
                await bot.edit_message_media(chat_id=uid, message_id=record["message_id"],
                    media=InputMediaPhoto(io.BytesIO(raw), caption=self.caption(data), parse_mode="HTML"), reply_markup=keyboard)
            except BadRequest as exc:
                error = str(exc).lower()
                if ("message to edit not found" in error or "message not found" in error
                        or "message_id_invalid" in error):
                    record.pop("message_id", None)
                    record.pop("fingerprint", None)
                    record.pop("pin_attempted", None)
                    await self.p.persist(bot, wait_remote=False)
                    return await self.update_panel(bot, uid, explicit=True, counts=counts)
                if "message is not modified" not in error:
                    raise
        elif explicit:
            if record.get("send_uncertain"):
                return False  # Telegram has no idempotent send key; never duplicate blindly.
            record["send_uncertain"] = True
            if not await self.p.persist(bot):
                record.pop("send_uncertain", None)
                return False
            if await self.projection(bot, uid, counts) != data:
                return False
            sent = await bot.send_photo(chat_id=uid, photo=io.BytesIO(raw), caption=self.caption(data), parse_mode="HTML",
                                        reply_markup=keyboard, disable_notification=True)
            record["message_id"] = sent.message_id
            record.pop("send_uncertain", None)
            # Never repin on refresh/restart, nor replace a user's existing pin.
            record["pin_attempted"] = True
            await self.p.persist(bot, wait_remote=False)
            try:
                chat = await bot.get_chat(uid)
                if not getattr(chat, "pinned_message", None):
                    await bot.pin_chat_message(chat_id=uid, message_id=sent.message_id, disable_notification=True)
            except Exception:
                pass
        else:
            return False
        if await self.projection(bot, uid, counts) != data:
            await self.remove_panel(bot, uid)
            return False
        if explicit and record.get("message_id"):
            await self.ensure_pin(bot, uid, record["message_id"])
        record.update(fingerprint=fingerprint, disabled=False,
                      audience="public" if data.get("public") else "central" if "pending" in data else "private")
        await self.p.persist(bot, wait_remote=False)
        return True

    async def ensure_pin(self, bot, uid, mid):
        if uid == self.h.get("TG_BACKUP_CHAT_ID"):
            return
        try:
            chat = await bot.get_chat(uid)
            if not getattr(chat, "pinned_message", None):
                await bot.pin_chat_message(chat_id=uid, message_id=mid, disable_notification=True)
        except Exception as exc:
            self.h["logger"].warning("security_pin type=%s", type(exc).__name__)

    async def open(self, update, context):
        if update.effective_chat.type != "private":
            return
        async with self.lock:
            await self.update_panel(context.bot, update.effective_user.id, explicit=True)

    async def public_message(self, update, context):
        if (self.h["_release_locked"]()
                or not update.effective_user or update.effective_chat.type != "private"):
            return
        uid = update.effective_user.id
        record = self.panels().get(str(uid))
        is_start = getattr(update.effective_message, "text", "") in ("/start",)
        if uid == self.h.get("TG_BACKUP_CHAT_ID"):
            return
        if record and record.get("disabled") and not is_start and not self.always_visible(uid):
            return
        if record and record.get("message_id") and record.get("pin_attempted") == "v2" and not is_start:
            return
        async with self.lock:
            try:
                if await self.update_panel(context.bot, uid, explicit=True):
                    self.panels()[str(uid)]["pin_attempted"] = "v2"
                    await self.p.persist(context.bot, wait_remote=False)
            except Exception as exc:
                self.h["logger"].warning("public_achievements_display type=%s", type(exc).__name__)

    async def workspace(self, query, bot, uid):
        """One reusable text workspace; photo/PDF messages cannot become text."""
        from types import SimpleNamespace
        panel = self.panels().setdefault(str(uid), {"disabled": True})
        mid = panel.get("workspace_id")
        if not mid:
            if panel.get("workspace_uncertain"):
                return None
            panel["workspace_uncertain"] = True
            if not await self.p.persist(bot):
                panel.pop("workspace_uncertain", None)
                return None
            sent = await bot.send_message(chat_id=uid, text="مساحة إدارة الحماية", disable_notification=True)
            mid = panel["workspace_id"] = sent.message_id
            panel.pop("workspace_uncertain", None)
            await self.p.persist(bot, wait_remote=False)
        async def edit(**kwargs):
            return await bot.edit_message_text(chat_id=uid, message_id=mid, **kwargs)
        async def reply(text, **kwargs):
            return await bot.send_message(chat_id=uid, text=text, **kwargs)
        self.h.setdefault("_ACTIVE_ADMIN_UI", {})[uid] = (uid, mid)
        return SimpleNamespace(from_user=query.from_user, message=SimpleNamespace(chat_id=uid, message_id=mid, reply_text=reply),
                               edit_message_text=edit, answer=query.answer)

    def install(self, app):
        if app.job_queue and not app.job_queue.get_jobs_by_name("ok_security_console"):
            app.job_queue.run_repeating(self.tick, interval=30, first=15, name="ok_security_console")

    async def tick(self, context):
        if self.lock.locked() or self.h["_release_locked"]():
            return
        async with self.lock:
            if time.monotonic() - self.description_at >= 300:
                self.description_at = time.monotonic()
                counts = self.stats()
                # Keep this compact: Telegram can collapse the lower lines behind START.
                footer = "✦ © 2026 جميع الحقوق محفوظة لأبو ثامر الطيب ✦"
                description = (
                    "🛡️ OK | إدارة النشر وحماية المحتوى\n"
                    f"🌐 مجموعات: {self.network_groups():,}  •  🔎 رصد: {sum(v[0] for v in counts.values()):,}  •  ✅ معالجة: {sum(v[1] for v in counts.values()):,}\n"
                    "📩 للتحقق: حوّل الرسالة من المجموعة إلى البوت\n"
                    + footer
                )
                if not self.public_enabled():
                    description = (
                        "🛡️ OK | إدارة النشر وحماية المحتوى\n"
                        "📢 نشر • 🗳️ استطلاعات • 📊 تقارير • 🛡️ حماية\n"
                        "📩 للتحقق: حوّل الرسالة من المجموعة إلى البوت\n"
                        + footer
                    )
                if description != self.description_value:
                    try:
                        await context.bot.set_my_description(description=description)
                        self.description_value = description
                    except Exception as exc:
                        self.h["logger"].warning("security_description type=%s", type(exc).__name__)
            if not self.dirty:
                return
            self.dirty = False
            await self.p.records.archive(context.bot)
            counts = self.stats()
            cohorts = {name: [] for name in ("owners", "central", "private", "public")}
            for value, panel in sorted(self.panels().items()):
                if panel.get("disabled"): continue
                name = "owners" if self.h["_is_bot_owner"](int(value)) else panel.get("audience", "private")
                cohorts.get(name, cohorts["private"]).append((value, panel))
            # The same worker serves all audiences. Public adoption cannot
            # starve the owner's counters or create an unbounded API burst.
            for name, panels in cohorts.items():
                start = self.update_cursors.get(name, 0)
                if start>=len(panels): start=0
                for value, panel in panels[start:start+2]:
                    try:
                        await self.update_panel(context.bot, int(value), counts=counts)
                    except Exception as exc:
                        self.h["logger"].warning("security_panel_update type=%s", type(exc).__name__)
                        self.dirty = True
                    await asyncio.sleep(.25)
                self.update_cursors[name] = start+2 if start+2<len(panels) else 0
                if self.update_cursors[name]: self.dirty = True

    async def access_page(self, query, bot, uid, target=0, page=0):
        if not self.h["_is_bot_owner"](uid):
            return
        rows = []
        if not target:
            rows.append([("منح صلاحية أو تعديل نطاقها", "protect:access:input")])
            entries = sorted((int(key), value) for key, value in self.grants().items() if str(key).isdigit() and value.get("active"))
            page = min(max(0, page), max(0, (len(entries)-1)//8))
            for user, _ in entries[page*8:page*8+8]:
                rows.append([(self.p.actor_name(user), f"protect:access:user:{user}:0")])
            if page: rows.append([("السابق", f"protect:access:list:{page-1}")])
            if (page+1)*8 < len(entries): rows.append([("التالي", f"protect:access:list:{page+1}")])
            rows.append([("رجوع إلى الأذونات", "panel:permissions")])
            text = "مشاهدة لوحة الأداء الأمني الحية\nتفويض مستقل بنطاق مجموعات محدد."
        else:
            grant = self.grants().get(str(target), {})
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
            rows += [[("سحب جميع الصلاحيات", f"protect:access:revoke:{target}")], [("رجوع إلى المفوضين", "protect:access:list:0")]]
            text = f"تفويض {self.p.actor_name(target)}\nاختر صلاحيات كل مجموعة. المشاهدة لا تمنح التنفيذ."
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
            if uid not in self.h.get("sessions", {}):
                self.inputs[uid] = (time.monotonic()+600, query)
                await self.h["_panel_replace"](query, "أرسل معرّف حساب Telegram المطلوب تفويضه، أو إلغاء.",
                    reply_markup=self.p.markup([[("إلغاء", "protect:access:list:0")]]))
            return
        self.inputs.pop(uid, None)
        if action in ("cap", "revoke"):
            target = int(data[3])
            if target <= 0 or self.h["_is_bot_owner"](target):
                return
            grant = self.grants().setdefault(str(target), {"active": True, "groups": {}})
            if action == "revoke":
                grant["active"] = False
            else:
                cid, cap = int(data[4]), data[5]
                if cid not in self.groups() or cap not in CAPABILITIES:
                    return
                caps = set(grant.setdefault("groups", {}).get(str(cid), []))
                caps.symmetric_difference_update({cap})
                grant["groups"][str(cid)] = sorted(caps)
                grant["active"] = True
            grant.update(revision=secrets.token_hex(8), actor_id=uid, at=time.time())
            if not await self.p.persist(bot):
                # A failed grant is denied; a revocation remains denied locally.
                grant["active"] = False
                self.h["save_state"](sync=True)
            await self.remove_panel(bot, target, workspace=True)
            self.dirty = True
            if action == "cap":
                await self.access_page(query, bot, uid, target, int(data[6]))
            else:
                await self.access_page(query, bot, uid)
            return
        await self.access_page(query, bot, uid, int(data[3]) if action in ("user", "group") else 0,
                               int(data[-1]) if len(data)>3 else 0)

    async def input(self, update, context):
        uid = update.effective_user.id
        if uid not in self.inputs or update.effective_chat.type != "private":
            return False
        expires, query = self.inputs.pop(uid)
        if expires < time.monotonic() or not self.h["_is_bot_owner"](uid) or uid in self.h.get("sessions", {}):
            return False
        value = (getattr(update.effective_message, "text", "") or "").strip()
        if not value.isascii() or not value.isdigit() or int(value) <= 0:
            await update.effective_message.reply_text("أُلغي إدخال التفويض.")
            return True
        target = int(value)
        # No capability is granted by entering an ID; owner chooses each scope.
        await self.access_page(query, context.bot, uid, target)
        return True

    async def export(self, query, bot, uid, *, scope=None):
        from bot_reports import daily_protection_data, daily_protection_pdf
        from group_protection import incident_pending
        allowed = await self.allowed(bot, uid, "details")
        allowed = allowed if scope is None else allowed & set(scope)
        if not allowed:
            return
        state = await self.p.records.report_state(bot, allowed)
        central = await self.central_scope(bot, uid)
        state = {**state, "incidents": {iid: item for iid, item in state.get("incidents", {}).items()
                 if item["chat_id"] in allowed and (item["chat_id"] in central or not incident_pending(item))}}
        data = daily_protection_data(self.p, None, state=state, scope=allowed)
        raw = await asyncio.to_thread(daily_protection_pdf, data)
        if not allowed <= await self.allowed(bot, uid, "details"):
            return
        stream = io.BytesIO(raw)
        stream.name = "OK_security_report.pdf"
        await bot.send_document(chat_id=uid, document=stream, filename=stream.name,
                                caption="التقرير الأمني الإحصائي — خاص بالنطاق المصرح")

    def eligible_retry(self, item):
        if (item.get("decision") != "violation" or item.get("corrected_decision") == "safe"
                or not item.get("user_id") or item.get("sender_kind") == "channel"
                or item.get("status") in ("processing", "action_uncertain") or item.get("pending_operation")
                or item.get("failure_reason") in ("network_timeout", "TimedOut", "NetworkError", "TimeoutError")):
            return False
        source = self.p.sources.get(f"{item['chat_id']}:{item['message_id']}")
        return bool(not fully_processed(item) and source and source.get("proof") == item.get("proof")
                    and source.get("generation") == self.p.generation and self.p.mode(item["chat_id"]) == "ENFORCE")

    def eligible_approval(self, item):
        source = self.p.sources.get(f"{item['chat_id']}:{item['message_id']}")
        return bool(not item.get("decision") and not item.get("corrected_decision")
                    and not item.get("cancelled") and not item.get("pending_operation")
                    and item.get("user_id") and item.get("sender_kind") != "channel"
                    and source and source.get("proof") == item.get("proof")
                    and source.get("generation") == self.p.generation
                    and source.get("user_id") == item.get("user_id")
                    and self.p.mode(item["chat_id"]) == "ENFORCE"
                    and self.p.incident_sample(item))

    async def batch_plan(self, bot, uid, operation):
        from group_protection import incident_pending
        scope = await self.central_scope(bot, uid)
        if not scope:
            return [], 0
        state = await self.p.records.report_state(bot, scope)
        plan, excluded = [], 0
        if operation in ("approve", "resume", "close"):
            for iid, item in state.get("incidents", {}).items():
                if item["chat_id"] not in scope:
                    continue
                if operation == "approve":
                    eligible = self.eligible_approval(item) and await self.p.authorized(bot, uid, item["chat_id"], group_only=True, capability="decide")
                    consider = incident_pending(item)
                elif operation == "resume":
                    eligible = self.eligible_retry(item)
                    consider = incident_pending(item)
                else:
                    from group_protection import incident_pending
                    eligible = not incident_pending(item) and not item.get("administrative_closed")
                    consider = not item.get("administrative_closed")
                if eligible:
                    plan.append((iid, item["proof"]))
                elif consider:
                    excluded += 1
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

    async def batch_prompt(self, query, bot, uid, operation, page=0):
        if operation not in BATCH_LABELS or not await self.central_scope(bot, uid):
            return
        generation = self.p.generation
        plan, excluded = await self.batch_plan(bot, uid, operation)
        if generation != self.p.generation:
            return
        token = secrets.token_hex(6)
        self.confirmations[token] = {"uid": uid, "operation": operation, "plan": plan, "excluded": excluded,
                                     "page": page, "generation": generation, "expires": time.monotonic()+600}
        while len(self.confirmations)>16: self.confirmations.popitem(last=False)
        rows = [[("تأكيد العملية", f"protect:batch:apply:{token}")]] if plan else []
        rows.append([("رجوع إلى الحالات", f"protect:cases:p:{page}:0")])
        await self.h["_panel_replace"](query, f"{BATCH_LABELS[operation]}\nمؤهلة عبر جميع الصفحات: {len(plan)}\nمستثناة: {excluded}" + ("\nالتأكيد يعتمد الحالات المؤهلة كمخالفات وينفذ الحذف والتقييد وفق السياسة." if operation == "approve" else ""),
            reply_markup=self.p.markup(rows))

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
                            if not self.eligible_retry(item):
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
                reply_markup=self.p.markup([[("رجوع إلى نفس صفحة الحالات", f"protect:cases:p:{record['page']}:0")]]))
