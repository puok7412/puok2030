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


# Daily private group protection report. Reuses the existing PDF renderer
# dependency and the existing authenticated owner/delegate roles.
from datetime import datetime, timedelta, time as clock_time, timezone
from pathlib import Path

RIYADH = timezone(timedelta(hours=3))
DAILY_DETAIL_LIMIT = 300


def daily_protection_data(protection, day):
    from collections import defaultdict
    start = datetime.combine(day, clock_time.min, RIYADH).timestamp()
    end = start + 86400
    within = lambda stamp: isinstance(stamp, (int, float)) and start <= stamp < end
    state = protection.state() or {}
    events = {e.get("incident_id"): e for e in state.get("events", []) if e.get("incident_id")}
    metrics = ("detected", "notified", "reviewed", "deleted", "paired", "new_restrictions", "pending", "incomplete")
    rows = defaultdict(lambda: dict.fromkeys(metrics, 0))
    staff = defaultdict(int)
    details = []
    restricted_accounts = set()
    deleted_messages = set()
    for iid, item in state.get("incidents", {}).items():
        if not isinstance(item, dict):
            continue
        cid, mid, uid = item.get("chat_id"), item.get("message_id"), item.get("user_id")
        if cid is None or mid is None:
            continue
        event = events.get(iid, {})
        result = item.get("results", {})
        at, decided, executed = item.get("at"), item.get("decided_at"), item.get("executed_at")
        action_at = item.get("confirmed_action_at", {})
        detected = within(at)
        sent_at = item.get("notice_accepted_at")
        # Old records without acceptance time are estimated only from the
        # original event date, explicitly disclosed in the report.
        if not sent_at and "sent" in event.get("notice_attempts", {}).values():
            sent_at = event.get("at")
        notified = within(sent_at)
        reviewed = bool(item.get("actor_id") and item.get("decision") and within(decided))
        deleted = result.get("delete") is True and not item.get("delete_confirmed_absent") and within(action_at.get("delete", executed))
        existing = item.get("existing_restriction") is True or item.get("status") == "deleted_existing_restriction"
        restricted = result.get("restrict") is True and not existing and within(action_at.get("restrict", executed))
        paired = deleted and result.get("restrict") is True
        pending = not item.get("decision") and detected
        incomplete = item.get("decision") == "violation" and (within(decided) or within(executed)) and (
            result.get("delete") is not True or result.get("restrict") is not True
            or item.get("status") in ("action_incomplete", "action_uncertain"))
        if not any((detected, notified, reviewed, deleted, restricted, incomplete)) and not any(within(t) for t in item.get("related_deletion_at", {}).values()):
            continue
        group = rows[cid]
        for key, value in (("detected", detected), ("notified", notified), ("reviewed", reviewed),
                           ("paired", paired), ("pending", pending), ("incomplete", incomplete)):
            group[key] += int(bool(value))
        if deleted and (cid, str(mid)) not in deleted_messages:
            group["deleted"] += 1
            deleted_messages.add((cid, str(mid)))
        for copy_mid, ok in item.get("related_deletions", {}).items():
            ident = (cid, str(copy_mid))
            if ok is True and within(item.get("related_deletion_at", {}).get(str(copy_mid), executed)) and ident not in deleted_messages:
                group["deleted"] += 1
                deleted_messages.add(ident)
        if restricted and uid and (cid, uid) not in restricted_accounts:
            restricted_accounts.add((cid, uid))
            group["new_restrictions"] += 1
        if reviewed:
            actor = item.get("actor_id")
            staff[(cid, actor, item.get("actor_name") or protection.actor_name(actor))] += 1
        sample = protection.incident_sample(item) or {}
        text = sample.get("text") or sample.get("analysis_text") or sample.get("ocr_text") or ""
        # If the actual incident content has been compacted, do not substitute
        # a merely similar model's text as evidence.
        if not item.get("sample") and item.get("sample_ref"):
            ref = state.get("models", {}).get(item["sample_ref"], {})
            if ref.get("source_fingerprint") != item.get("proof"):
                text = ""
        source = item.get("source") or {}
        text = " ".join(str(text).split())
        category_key = item.get("category") or item.get("review_reason") or ""
        categories = {"sexual":"محتوى جنسي","medical":"إعلانات وثائق طبية","financial":"إعلان مالي مشبوه",
                      "unsolicited":"إعلان أو بلاغ","fraud":"اشتباه احتيال"}
        category = next((name for key,name in categories.items() if key in category_key), "مخالفة / بلاغ")
        status = ("حذف وقيد مؤكدان" if paired else "حذف مؤكد" if deleted else
                  "إجراء غير مكتمل" if incomplete else "قرار مشرف" if reviewed else
                  "بانتظار المراجعة" if pending else "تم الرصد")
        details.append({"at": at, "cid": cid, "group": protection.group_title(cid),
                        "message_id": mid, "user_id": uid, "sender": item.get("sender_name") or source.get("sender_name") or "غير متاح",
                        "status": status, "category":category, "actor": item.get("actor_name") or (protection.actor_name(item["actor_id"]) if item.get("actor_id") else "النظام" if item.get("decision") else "لم يراجع"),
                        "notice": "مؤكد" if notified else "غير مؤكد خلال اليوم",
                        "text": text[:320] if text else "النص الأصلي غير متاح في السجل",
                        "truncated": len(text)>320})
    totals = {key: sum(r[key] for r in rows.values()) for key in metrics}
    details.sort(key=lambda r: r["at"] or 0, reverse=True)
    return {"date": day.isoformat(), "totals": totals,
            "groups": [(cid, protection.group_title(cid), counts) for cid, counts in sorted(rows.items(), key=lambda x: str(x[0]))],
            "staff": [(protection.group_title(cid), uid, name, count) for (cid, uid, name), count in sorted(staff.items(), key=lambda x:-x[1])],
            "details": details[:DAILY_DETAIL_LIMIT], "detail_count": len(details)}


def daily_protection_pdf(data):
    """Private, paginated Arabic PDF with local shaping and vector tables."""
    import pymupdf
    doc = pymupdf.open()
    logo = Path(__file__).with_name("nook.jpg")
    date = data["date"]
    esc = lambda value: html.escape(str(value if value is not None else "غير متاح"))
    def rgb(val):
        return tuple(int(val[i:i+2],16)/255 for i in (0,2,4))
    navy, blue, ink = "0B2943", "0B4267", "153047"
    palette = {"light":("EAF4F9","0B4267"),"green":("DDF5E9","096246"),
               "amber":("FFF0D4","81510D"),"red":("FBE7E7","9C2929")}
    logo_xref = 0
    def rect(page, box, fill, line=None):
        page.draw_rect(pymupdf.Rect(*box), color=rgb(line) if line else None, fill=rgb(fill),width=0.6)
    def label(page, box, value, size=11, color=ink, bold=False, align="right"):
        text = esc(value).replace("\n","<br>")
        if bold: text="<b>"+text+"</b>"
        spare,scale=page.insert_htmlbox(pymupdf.Rect(*box),
             f'<div dir="rtl" style="text-align:{align};font-family:sans-serif;font-size:{size}px;color:#{color};line-height:1.3">{text}</div>', scale_low=0.7)
        if spare < 0:
            raise ValueError("daily PDF content overflow")
    def new(title):
        nonlocal logo_xref
        page=doc.new_page(width=595,height=842)
        rect(page,(0,0,595,96),navy)
        if logo.is_file():
            if logo_xref:
                page.insert_image(pymupdf.Rect(27,16,91,80),xref=logo_xref)
            else:
                pix=pymupdf.Pixmap(str(logo))
                while pix.width>260 or pix.height>260: pix.shrink(1)
                logo_xref=page.insert_image(pymupdf.Rect(27,16,91,80),pixmap=pix)
        label(page,(104,19,567,51),"OK | مركز النشر وحماية المجموعات",20,"FFFFFF",True)
        label(page,(104,53,567,83),f"التقرير الأمني اليومي  ·  {date}  ·  توقيت السعودية",12,"C9E5F4")
        label(page,(28,112,567,144),title,18,blue,True)
        page.draw_line(pymupdf.Point(28,806),pymupdf.Point(567,806),color=rgb("C2D5E1"))
        label(page,(28,811,567,835),f"خاص وسري · الإدارة المخولة فقط · صفحة {len(doc)}",10,"597488")
        return page
    m=data["totals"]
    cards=[("رسائل مرصودة",m["detected"],"light"),("أُحيلت بإشعار مؤكد",m["notified"],"light"),
           ("راجعها المشرفون",m["reviewed"],"light"),("رسائل حُذفت فعلاً",m["deleted"],"green"),
           ("حذف وقيد مؤكدان",m["paired"],"green"),("حسابات قُيّدت حديثاً",m["new_restrictions"],"green"),
           ("بانتظار المراجعة",m["pending"],"amber"),("إجراءات غير مكتملة",m["incomplete"],"red")]
    page=new("ملخص الأداء الأمني")
    for i,(name,n,kind) in enumerate(cards):
        x=302 if i%2==0 else 28
        y=155+(i//2)*79
        bg,fg=palette[kind]
        rect(page,(x,y,x+265,y+70),bg,"CEDFE8")
        rect(page,(x+259,y,x+265,y+70),fg)
        label(page,(x+9,y+5,x+250,y+37),str(n),24,fg,True)
        label(page,(x+9,y+39,x+250,y+66),name,13,fg)
    label(page,(28,480,567,530),f"المجموعات التي بها نشاط مسجل: {len(data['groups'])}  ·  الحالات التفصيلية: {data['detail_count']}",13,blue,True)
    lines=("الفترة: يوم كامل من 00:00 إلى 23:59 بتوقيت السعودية. الحذف والقيد من نتائج مؤكدة فقط؛ الحسابات المقيدة سابقاً لا تُحسب كقيود جديدة. "
           "الإحالة تعني قبول إرسال الإشعار من تيليجرام، لا قراءة المشرف له. الأرقام من السجل المتاح، ولا تشمل رسائل لم يستقبلها البوت. توقيت بعض الإشعارات القديمة تقديري من السجل.")
    if data["detail_count"]>DAILY_DETAIL_LIMIT:
        lines+=f" يعرض السجل أحدث {DAILY_DETAIL_LIMIT} حالة، بينما يشمل الملخص جميع الحالات المسجلة."
    label(page,(28,534,567,654),lines,12,"465F72")
    rect(page,(28,675,567,755),"EAF4F9")
    label(page,(40,686,554,743),"للتعامل مع الحالات المعلقة، استخدم زر المراجعات أسفل ملف التقرير المرسل في تيليجرام.",13,blue,True)
    def table(title,headers,widths,body,per_page):
        for offset in range(0,max(1,len(body)),per_page):
            page=new(title)
            if not body:
                label(page,(28,157,567,200),"لا يوجد نشاط مسجل في هذه الفترة.",13)
                continue
            y=155
            for rownum,row in enumerate([headers]+body[offset:offset+per_page]):
                height=42 if rownum==0 else 54
                x=567
                for j,(val,width) in enumerate(zip(row,widths)):
                    left=x-width
                    rect(page,(left,y,x,y+height),blue if rownum==0 else ("EAF4F9" if rownum%2 else "FFFFFF"),"CEDFE8")
                    label(page,(left+4,y+6,x-4,y+height-3),val,11,"FFFFFF" if rownum==0 else ink,rownum==0,"right" if j==0 else "center")
                    x=left
                y+=height
    group_rows=[(name[:70],c["detected"],c["notified"],c["reviewed"],c["deleted"],c["new_restrictions"],c["pending"]) for cid,name,c in data["groups"]]
    table("إحصائيات المجموعات",["المجموعة","رصد","إحالة","مراجعة","حذف","قيد جديد","معلق"],[173,61,61,61,61,61,61],group_rows,10)
    staff_rows=[(name[:70],group[:70],uid,count) for group,uid,name,count in data["staff"]]
    table("أعمال المشرفين",["المشرف","المجموعة","معرف الحساب","عدد القرارات"],[140,195,114,90],staff_rows,10)
    for offset in range(0,len(data["details"]),3):
        page=new("سجل الحالات والمخالفات")
        for i,row in enumerate(data["details"][offset:offset+3]):
            y=155+i*213
            stamp=datetime.fromtimestamp(row["at"],RIYADH).strftime("%d-%m %H:%M") if row["at"] else "غير متاح"
            status=row["status"]
            kind="green" if "مؤكد" in status else "red" if "غير مكتمل" in status else "amber"
            bg,fg=palette[kind]
            rect(page,(28,y,567,y+200),"FFFFFF","CEDFE8")
            rect(page,(28,y,567,y+35),bg)
            label(page,(36,y+6,559,y+32),f"{status} · {stamp} · {row['group'][:65]}",12,fg,True)
            label(page,(36,y+42,559,y+92),f"المرسل: {row['sender'][:70]} · ID: {row['user_id']} · الرسالة: {row['message_id']}\nالمراجع: {row['actor'][:70]} · الإشعار: {row['notice']} · {row['category']}",11)
            label(page,(36,y+94,559,y+194),"السياق: "+row["text"]+(" … (مقتطف)" if row["truncated"] else ""),11)
    doc.set_metadata({"title":f"OK - تقرير الحماية اليومي {date}","author":"OK"})
    raw=doc.tobytes(garbage=4,deflate=True)
    doc.close()
    return raw


class DailyProtectionReports:
    def __init__(self, host, protection):
        self.h, self.protection = host, protection
        self.lock = asyncio.Lock()

    def settings(self):
        cfg = self.h["global_settings"].setdefault("ok_daily_protection_reports", {})
        cfg.setdefault("owner_enabled", True)
        cfg.setdefault("assistants_enabled", True)
        cfg.setdefault("muted", [])
        cfg.setdefault("deliveries", {})
        return cfg

    def install(self, app):
        # Use daily midnight plus a bounded catch-up for a sleeping/free service.
        # First deployment does not unexpectedly mail yesterday's historical logs.
        if not self.h["_release_locked"]():
            self.settings().setdefault("first_day", datetime.now(RIYADH).date().isoformat())
            self.h["save_state"](sync=True)
        jq = app.job_queue
        if not jq.get_jobs_by_name("ok_protection_daily_midnight"):
            jq.run_daily(self.run, time=clock_time(0,0,tzinfo=RIYADH), name="ok_protection_daily_midnight")
        if not jq.get_jobs_by_name("ok_protection_daily_catchup"):
            jq.run_repeating(self.run, interval=120, first=10, name="ok_protection_daily_catchup")

    async def eligible(self, bot, uid):
        if self.h["_is_bot_owner"](uid):
            return True
        grant = self.h["_admin_delegates"]().get(str(uid), {})
        if not isinstance(grant, dict) or grant.get("active") is not True:
            return False
        return bool(await self.h["_is_current_group_admin"](bot, uid)) and self.h["_admin_delegates"]().get(str(uid)) is grant and grant.get("active") is True

    def recipient_enabled(self, uid, cfg):
        return str(uid) not in cfg.get("muted", []) and cfg.get("owner_enabled" if self.h["_is_bot_owner"](uid) else "assistants_enabled", True) is True

    async def run(self, context):
        if self.lock.locked() or self.h["_release_locked"]():
            return
        async with self.lock:
            try:
                await self.deliver(context.bot)
            except Exception as exc:
                self.h["logger"].warning("daily_protection_report_failed type=%s", type(exc).__name__)

    async def deliver(self, bot, now=None):
        now = now or datetime.now(RIYADH)
        day = now.astimezone(RIYADH).date() - timedelta(days=1)
        date = day.isoformat()
        cfg = self.settings()
        if not cfg.get("first_day"):
            cfg["first_day"] = now.astimezone(RIYADH).date().isoformat()
            self.h["save_state"](sync=True)
            return
        if date < cfg["first_day"]:
            return
        owners = {int(uid) for uid in self.h["BOT_OWNER_IDS"]}
        delegates = {int(uid) for uid, grant in self.h["_admin_delegates"]().items()
                     if str(uid).isdigit() and isinstance(grant,dict) and grant.get("active") is True}
        delivery=cfg["deliveries"].setdefault(date,{})
        candidates=[uid for uid in sorted(owners|delegates)
                    if self.recipient_enabled(uid,cfg) and str(uid) not in delivery]
        if not candidates:
            return
        recipients=[uid for uid in candidates if await self.eligible(bot,uid)]
        if not recipients:
            return
        data=daily_protection_data(self.protection,day)
        raw=await asyncio.to_thread(daily_protection_pdf,data)
        for uid in recipients:
            # Verify the active permission again immediately before transmission.
            if self.h["_release_locked"]() or not self.recipient_enabled(uid,cfg) or not await self.eligible(bot,uid):
                continue
            delivery[str(uid)]={"state":"claimed","at":time.time()}
            # Claim durably before send: no duplicate PDF after restart or uncertain API response.
            if not await self.protection.persist(bot):
                delivery.pop(str(uid),None)
                self.h["save_state"](sync=True)
                continue
            if self.h["_release_locked"]() or not self.recipient_enabled(uid,cfg) or not await self.eligible(bot,uid):
                delivery[str(uid)]={"state":"cancelled","at":time.time()}
                self.h["save_state"](sync=True)
                continue
            stream=io.BytesIO(raw)
            stream.name=f"OK_Protection_{date}.pdf"
            rows=[[("📋 المراجعات المعلقة","protect:daily_open")],
                  [("🔕 إيقاف تقاريري اليومية","protect:daily_mute")]]
            try:
                sent=await bot.send_document(chat_id=uid,document=stream,filename=stream.name,
                  caption=f"OK | تقرير الحماية ليوم {date}\nبتوقيت السعودية | خاص بالإدارة",
                  reply_markup=self.protection.markup(rows))
                delivery[str(uid)]={"state":"sent","at":time.time(),"message_id":sent.message_id}
            except Exception as exc:
                # Any uncertain send is never repeated automatically.
                delivery[str(uid)]={"state":"not_confirmed","at":time.time(),"error":type(exc).__name__}
                self.h["logger"].warning("daily_protection_delivery_unconfirmed recipient=%s type=%s",uid,type(exc).__name__)
            for old in sorted(cfg["deliveries"])[:-7]:
                cfg["deliveries"].pop(old,None)
            await self.protection.persist(bot,wait_remote=False)
