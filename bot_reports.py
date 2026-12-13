"""Read-only projections and private report controls; never a backup/publish engine."""

import asyncio
import csv
import html
import io
import json
import secrets
import time

import poll_options


def csv_bytes(rows):
    stream = io.StringIO(newline="")
    writer = csv.writer(stream)
    for row in rows:
        values = []
        for value in row:
            text = str(value if value is not None else "")
            if text.lstrip().startswith(("=", "+", "-", "@", "\t", "\r")):
                text = "'" + text
            values.append(text)
        writer.writerow(values)
    return stream.getvalue().encode("utf-8-sig")


def pdf_bytes(lines):
    """Local shaping with bundled MuPDF fonts, no external resources or OCR."""
    import pymupdf  # Loaded only for an explicitly requested PDF.

    document = pymupdf.open()
    # Mobile portrait, deliberately generous Arabic line spacing. All strings
    # are escaped; no user HTML, external images, URLs or attachment execution.
    for start in range(0, max(1, len(lines)), 12):
        page = document.new_page(width=360, height=640)
        body = "".join(
            f"<p>{html.escape(str(line))}</p>" for line in lines[start : start + 12]
        )
        spare, scale = page.insert_htmlbox(
            pymupdf.Rect(22, 25, 338, 615),
            '<div dir="rtl">' + body + "</div>",
            css="body{font-family:serif;font-size:15px;color:#183245;}"
            "p{text-align:right;line-height:1.65;margin:0 0 12px;}",
            scale_low=0.8,
        )
        if spare < 0 or scale < 0.8:
            document.close()
            raise ValueError("Report exceeds readable mobile page layout")
    document.set_metadata(
        {"title": "تقرير النشر والاستطلاعات", "author": "BOT_CAMPAIGN"}
    )
    raw = document.tobytes(garbage=4, deflate=True)
    document.close()
    return raw


class BotReports:
    def __init__(self, host):
        self.h = host
        self.previews = {}
        self.pdf_lock = asyncio.Lock()
        self.send_lock = asyncio.Lock()

    def markup(self, rows):
        return self.h["InlineKeyboardMarkup"](
            [
                [
                    self.h["InlineKeyboardButton"](label, callback_data=callback)
                    for label, callback in row
                ]
                for row in rows
            ]
        )

    async def scope(self, bot, uid):
        central = await self.h["_can_use_admin_panel"](bot, uid)
        allowed = []
        for cid, chat in list(self.h["known_chats"].items()):
            if chat.get("type") in ("group", "supergroup", "channel") and (
                central or await self.h["protection"].authorized(bot, uid, cid)
            ):
                allowed.append(cid)
        return central, sorted(allowed)

    async def publication_scope(self, bot, uid, central=False):
        """Destinations the current user may publish into; never grants report access."""
        settings = self.h["get_settings"](uid)
        if self.h["_publishing_restriction"](uid):
            return []
        temp = self.h.get("temp_grants", {}).get(uid)
        temp_chat = None
        if temp and self.h.get("_user_has_active_grant", lambda _uid: False)(uid):
            temp_chat = int(temp.get("chat_id", 0))
        allowed = []
        for raw_cid, chat in list(self.h["known_chats"].items()):
            cid = int(raw_cid)
            if chat.get("type") not in ("group", "supergroup", "channel"):
                continue
            if self.h["_publishing_restriction"](uid, chat_id=cid):
                continue
            blocked = self.h.get("group_permissions", {}).get(cid, {}).get(
                "blocked_admins", set()
            )
            if uid in blocked:
                continue
            if central or cid == temp_chat:
                allowed.append(cid)
                continue
            try:
                member = await bot.get_chat_member(cid, uid)
            except Exception:
                continue
            if member.status in ("creator", "administrator"):
                allowed.append(cid)
        if settings.get("permissions_mode") == "whitelist" and uid not in settings.get("whitelist", set()):
            return []
        return sorted(set(allowed))

    async def may_publish_to(self, bot, uid, cid, central=False):
        return cid in await self.publication_scope(bot, uid, central)

    async def menu(self, update, context):
        if update.effective_chat.type != "private":
            return
        central, allowed = await self.scope(context.bot, update.effective_user.id)
        public_allowed = await self.publication_scope(
            context.bot, update.effective_user.id, central
        )
        if not public_allowed and not allowed:
            return
        await update.effective_message.reply_text(
            "التقارير والإحصائيات — تقارير الحماية خاصة فقط.",
            reply_markup=self.home(central, bool(public_allowed), bool(allowed)),
        )

    def home(self, central, has_public=True, has_admin=True):
        rows = []
        if has_public:
            rows.append([("النشر والاستطلاعات", "report:groups:pub:0")])
        if has_admin:
            rows.append([("الحماية والإدارة — خاص", "report:groups:admin:0")])
        if central:
            rows.extend(
                [
                    [("تفاصيل الإحصاءات السابقة", "panel:stats")],
                    [("رجوع", "panel:back")],
                ]
            )
        return self.markup(rows)

    def campaigns(self, cid):
        found = {
            int(camp)
            for camp, pairs in self.h["campaign_messages"].items()
            if any(int(chat) == cid for chat, _ in pairs)
        }
        for key in self.h["campaign_base_msg"]:
            if isinstance(key, tuple) and len(key) == 2 and int(key[1]) == cid:
                found.add(int(key[0]))
        return sorted(found)

    def public_lines(self, cid, campaign):
        if campaign not in self.campaigns(cid):
            raise ValueError("Campaign not associated with destination")
        record = self.h["campaign_counters"].get(campaign)
        if record is None:
            raise ValueError("Campaign totals unavailable; no inferred counts")
        config = poll_options.configuration(record, ("👍", "👎"))
        values = poll_options.counts(record, config)
        total = sum(values)
        lines = [
            "تقرير النشر والاستطلاعات",
            f"الحملة رقم {campaign}",
            "النتائج المشتركة لجميع رسائل الحملة",
            f"إجمالي الأصوات: {total}",
            f"المشاركون المسجلون: {len(record.get('voters', {}))}",
        ]
        for option, count in zip(config["options"], values):
            label = (option["text"] or option["emoji"])
            lines.append(
                f"{label}: {count} · {count / total:.1%}"
                if total
                else f"{label}: 0 · 0%"
            )
        messages = len(
            set(tuple(pair) for pair in self.h["campaign_messages"].get(campaign, []))
        )
        lines.extend(
            [
                f"رسائل الحملة المسجلة: {messages}",
                "المشاهدات والتفاعلات الأخرى: غير متاحة في البيانات الحالية.",
            ]
        )
        return lines

    def administrative(self, cid):
        state = self.h["protection"].state() or {}
        rows = [
            ["type", "chat_id", "id", "at", "actor_id", "user_id", "status", "details"]
        ]
        rows.append(["mode", cid, "", "", "", "", self.h["protection"].mode(cid), ""])
        rows.append(
            [
                "service_cleanup",
                cid,
                "",
                "",
                "",
                "",
                self.h["protection"].cleanup_enabled(cid),
                "",
            ]
        )
        for event in state.get("events", []):
            if event.get("chat_id") == cid:
                rows.append(
                    [
                        "event",
                        cid,
                        event.get("message_id"),
                        event.get("at"),
                        event.get("actor_id"),
                        event.get("user_id"),
                        event.get("status"),
                        event.get("level"),
                    ]
                )
        for iid, incident in state.get("incidents", {}).items():
            if incident.get("chat_id") != cid:
                continue
            rows.append(
                [
                    "decision",
                    cid,
                    iid,
                    incident.get("decided_at"),
                    incident.get("actor_id"),
                    incident.get("user_id"),
                    incident.get("status"),
                    incident.get("decision"),
                ]
            )
            rows.append(
                [
                    "execution",
                    cid,
                    iid,
                    incident.get("executed_at"),
                    incident.get("actor_id"),
                    incident.get("user_id"),
                    incident.get("status"),
                    json.dumps(
                        {
                            "actor_name": incident.get("actor_name"),
                            "source": "moderator"
                            if incident.get("actor_id")
                            else "system",
                            "category": incident.get("category"),
                            "reason": incident.get("review_reason"),
                            "mode": incident.get("mode_at_decision"),
                            "results": incident.get("results", {}),
                            "timing_ms": incident.get("timing_ms", {}),
                        },
                        ensure_ascii=False,
                    ),
                ]
            )
            for correction in incident.get("corrections", []):
                rows.append(
                    [
                        "correction",
                        cid,
                        iid,
                        correction.get("at"),
                        correction.get("actor_id"),
                        incident.get("user_id"),
                        correction.get("status"),
                        correction.get("decision"),
                    ]
                )
        for key, restriction in state.get("restrictions", {}).items():
            if restriction.get("chat_id") == cid:
                rows.append(
                    [
                        "restriction",
                        cid,
                        key,
                        restriction.get("at"),
                        restriction.get("actor_id"),
                        restriction.get("user_id"),
                        restriction.get("status"),
                        restriction.get("model"),
                    ]
                )
        for key, model in state.get("models", {}).items():
            if model.get("scope") != "exact" or str(cid) in model.get(
                "exact_chats", {}
            ):
                rows.append(
                    [
                        "model",
                        cid,
                        key,
                        model.get("at"),
                        model.get("reported_by"),
                        "",
                        model.get("enabled"),
                        model.get("scope", "shared"),
                    ]
                )
                for change in model.get("history", []):
                    rows.append(
                        [
                            "rule_decision",
                            cid,
                            key,
                            change.get("at"),
                            change.get("by"),
                            "",
                            change.get("action"),
                            model.get("approved_by"),
                        ]
                    )
        for key, entry in state.get("knowledge", {}).get("entries", {}).items():
            if entry.get("chat_id") == cid:
                rows.append(
                    [
                        "knowledge",
                        cid,
                        key,
                        entry.get("at"),
                        entry.get("actor_id"),
                        "",
                        entry.get("level"),
                        json.dumps(entry, ensure_ascii=False),
                    ]
                )
        return rows

    async def callback(self, update, context):
        query = update.callback_query
        uid = query.from_user.id
        active = self.h.get("_ACTIVE_ADMIN_UI", {}).get(uid)
        if active and active != (query.message.chat_id, query.message.message_id):
            await query.answer("هذه الواجهة قديمة؛ استخدم أحدث قائمة.", show_alert=True)
            try:
                await query.edit_message_reply_markup(reply_markup=None)
            except Exception:
                pass
            return
        if query.message.chat_id != uid:
            await query.answer("التقارير في الخاص فقط", show_alert=True)
            return
        central, allowed = await self.scope(context.bot, uid)
        public_allowed = await self.publication_scope(context.bot, uid, central)
        if not public_allowed and not allowed:
            await query.answer("غير مصرح", show_alert=True)
            return
        await query.answer()
        parts = query.data.split(":")
        try:
            await self.control(
                query, context.bot, uid, central, allowed, public_allowed, parts
            )
        except Exception:
            await query.message.reply_text(
                "تعذر إتمام التقرير؛ لم يُعلن نجاح أو إرسال غير مؤكد."
            )

    async def control(self, query, bot, uid, central, allowed, public_allowed, parts):
        action = parts[1]
        if action == "home":
            await self.h["_panel_replace"](
                query, "التقارير والإحصائيات",
                reply_markup=self.home(central, bool(public_allowed), bool(allowed)),
            )
            return
        if action == "groups":
            kind, page = parts[2], max(0, int(parts[3]))
            destinations = public_allowed if kind == "pub" else allowed if kind == "admin" else []
            rows = [
                [
                    (
                        self.h["known_chats"][cid].get("title", str(cid))[:42],
                        f"report:{kind}:{cid}:0",
                    )
                ]
                for cid in destinations[page * 10 : page * 10 + 10]
            ]
            nav = []
            if page:
                nav.append(("◀", f"report:groups:{kind}:{page - 1}"))
            if (page + 1) * 10 < len(destinations):
                nav.append(("▶", f"report:groups:{kind}:{page + 1}"))
            rows.extend(([nav] if nav else []) + [[("رجوع", "report:home")]])
            await self.h["_panel_replace"](
                query, "اختر المجموعة", reply_markup=self.markup(rows)
            )
            return
        if action in ("pub", "admin", "csv", "preview"):
            cid = int(parts[2])
            permitted = public_allowed if action in ("pub", "preview") else allowed
            if cid not in permitted:
                return
            if action == "pub":
                page = max(0, int(parts[3]))
                campaigns = self.campaigns(cid)
                rows = [
                    [(f"الحملة {camp}", f"report:preview:{cid}:{camp}")]
                    for camp in campaigns[page * 10 : page * 10 + 10]
                ]
                if page:
                    rows.append([("◀", f"report:pub:{cid}:{page - 1}")])
                if (page + 1) * 10 < len(campaigns):
                    rows.append([("▶", f"report:pub:{cid}:{page + 1}")])
                rows.append([("رجوع", "report:home")])
                await self.h["_panel_replace"](
                    query, "نتائج النشر والاستطلاعات", reply_markup=self.markup(rows)
                )
                return
            if action in ("admin", "csv"):
                rows = self.administrative(cid)
                if action == "csv":
                    file = io.BytesIO(csv_bytes(rows))
                    file.name = "administrative-report.csv"
                    await bot.send_document(
                        chat_id=uid,
                        document=file,
                        caption="سجل خاص بالمجموعة؛ يمنع نشره للعامة.",
                    )
                    return
                page = max(0, int(parts[3]))
                text = [
                    "تقرير الحماية والإدارة — خاص",
                    f"المجموعة: {self.h['protection'].group_title(cid)}",
                    f"وضع الحماية: {self.h['protection'].mode_label(cid)}",
                ]
                for kind in ("event", "decision", "correction", "restriction", "model"):
                    text.append(
                        f"{self.h['protection'].label(kind)}: {sum(row[0] == kind for row in rows[1:])}"
                    )
                text.extend(
                    " · ".join(
                        (
                            self.h["protection"].label(row[0]),
                            self.h["protection"].actor_name(row[4]),
                            self.h["protection"].label(row[6]),
                        )
                    )
                    for row in rows[1 + page * 10 : 1 + page * 10 + 10]
                )
                controls = [[("CSV UTF-8 — خاص", f"report:csv:{cid}:0")]]
                nav = []
                if page:
                    nav.append(("◀", f"report:admin:{cid}:{page - 1}"))
                if 1 + (page + 1) * 10 < len(rows):
                    nav.append(("▶", f"report:admin:{cid}:{page + 1}"))
                if nav:
                    controls.append(nav)
                controls.append([("السجل والتصحيح ورفع القيود", f"protect:log:{cid}")])
                controls.append([("رجوع", "report:home")])
                await self.h["_panel_replace"](
                    query, "\n".join(text), reply_markup=self.markup(controls)
                )
                return
            lines = self.public_lines(cid, int(parts[3]))
            token = secrets.token_hex(5)
            self.previews = {
                key: value
                for key, value in self.previews.items()
                if value["expires"] > time.monotonic()
            }
            self.previews[uid] = {
                "token": token,
                "lines": lines,
                "expires": time.monotonic() + 600,
                "selected": set(),
                "cid": cid,
            }
            controls = [[("PDF عربي — معاينة خاصة", f"report:pdf:{token}")]]
            controls.append([("نشر النتائج", f"report:targets:{token}:0")])
            controls.append([("رجوع", "report:home")])
            await self.h["_panel_replace"](
                query, "\n".join(lines), reply_markup=self.markup(controls)
            )
            return
        preview = self.previews.get(uid)
        if (
            not preview
            or preview["token"] != parts[2]
            or preview["expires"] <= time.monotonic()
        ):
            return
        if preview["cid"] not in public_allowed:
            return
        if action == "pdf":
            async with self.pdf_lock:
                raw = await asyncio.to_thread(pdf_bytes, preview["lines"])
            file = io.BytesIO(raw)
            file.name = "poll-report.pdf"
            await bot.send_document(
                chat_id=uid, document=file, caption="معاينة تقرير النشر والاستطلاعات"
            )
        elif action in ("targets", "select"):
            page = max(0, int(parts[-1]))
            if action == "select":
                cid = int(parts[3])
                if cid not in public_allowed:
                    return
                selected = preview["selected"]
                selected.symmetric_difference_update({cid})
            rows = [
                [
                    (
                        ("✓ " if cid in preview["selected"] else "")
                        + self.h["known_chats"][cid].get("title", str(cid))[:35],
                        f"report:select:{preview['token']}:{cid}:{page}",
                    )
                ]
                for cid in public_allowed[page * 10 : page * 10 + 10]
            ]
            if page:
                rows.append([("◀", f"report:targets:{preview['token']}:{page - 1}")])
            if (page + 1) * 10 < len(public_allowed):
                rows.append([("▶", f"report:targets:{preview['token']}:{page + 1}")])
            rows.extend(
                [
                    [("نشر الرسالة المنسقة", f"report:send:{preview['token']}:text")],
                    [("نشر PDF", f"report:send:{preview['token']}:pdf")],
                    [("إلغاء", "report:home")],
                ]
            )
            await self.h["_panel_replace"](
                query,
                f"الوجهات المحددة: {len(preview['selected'])}",
                reply_markup=self.markup(rows),
            )
        elif action == "send" and not self.h["_release_locked"]():
            # Consume before first await: concurrent/old buttons cannot republish.
            self.previews.pop(uid, None)
            selected = sorted(preview["selected"] & set(public_allowed))
            if not selected:
                await query.message.reply_text("لم تحدد وجهة؛ لم يُنشر التقرير.")
                return
            raw = None
            if parts[3] == "pdf":
                async with self.pdf_lock:
                    raw = await asyncio.to_thread(pdf_bytes, preview["lines"])
            succeeded = failed = 0
            async with self.send_lock:
                for cid in selected:
                    if (
                        not await self.may_publish_to(bot, uid, cid, central)
                        or self.h["_release_locked"]()
                    ):
                        failed += len(selected) - succeeded - failed
                        break
                    try:
                        if raw is None:
                            await bot.send_message(
                                chat_id=cid, text="\n".join(preview["lines"])
                            )
                        else:
                            file = io.BytesIO(raw)
                            file.name = "poll-report.pdf"
                            await bot.send_document(chat_id=cid, document=file)
                        succeeded += 1
                    except self.h["RetryAfter"] as exc:
                        failed += 1
                        seconds = exc.retry_after
                        seconds = (
                            seconds.total_seconds()
                            if hasattr(seconds, "total_seconds")
                            else float(seconds)
                        )
                        await asyncio.sleep(max(0, seconds))
                    except Exception:
                        failed += 1  # An uncertain send is never retried automatically.
                    await asyncio.sleep(3.1)
            await query.message.reply_text(
                f"نشر مؤكد: {succeeded}؛ فشل أو غير مؤكد: {failed}."
            )
