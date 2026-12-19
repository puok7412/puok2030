import ast
import html
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock

from group_protection import GroupProtection


class PermissionsTests(unittest.IsolatedAsyncioTestCase):
    async def test_welcome_identity_is_clickable_and_escaped(self):
        tree = ast.parse(Path("main.py").read_text(encoding="utf-8"))
        node = next(item for item in tree.body if isinstance(item, ast.FunctionDef) and item.name == "_display_identity_html")
        namespace = {"html": html, "_owner_display_name": lambda uid: "أبو ثامر الطيب" if uid == 1 else "",
                     "_owner_display_role": lambda uid: "الإدارة العليا" if uid == 1 else "",
                     "_admin_delegates": lambda: {}, "global_settings": {"protection_access": {}}}
        exec(compile(ast.Module(body=[node], type_ignores=[]), "main.py", "exec"), namespace)
        label = namespace["_display_identity_html"](1, "untrusted")
        self.assertIn('href="tg://user?id=1"', label)
        self.assertIn("أبو ثامر الطيب — الإدارة العليا", label)
        self.assertIn("&lt;tag&gt;", namespace["_display_identity_html"](2, "<tag>"))

    async def test_old_main_panel_callback_denied_to_delegate(self):
        tree = ast.parse(Path("main.py").read_text(encoding="utf-8"))
        node = next(item for item in tree.body if isinstance(item, ast.AsyncFunctionDef) and item.name == "handle_control_buttons")
        node.returns = None
        for arg in node.args.args:
            arg.annotation = None
        namespace = {"_is_bot_owner": lambda uid: False, "_ADMIN_DENIED": "denied"}
        exec(compile(ast.Module(body=[node], type_ignores=[]), "main.py", "exec"), namespace)
        query = SimpleNamespace(data="panel:access", from_user=SimpleNamespace(id=3),
                                message=SimpleNamespace(chat_id=3), answer=AsyncMock())
        await namespace["handle_control_buttons"](SimpleNamespace(callback_query=query), SimpleNamespace())
        query.answer.assert_awaited_once_with("denied", show_alert=True)

    async def test_direct_delegate_management_callback_not_authorized(self):
        p = object.__new__(GroupProtection)
        p.h = {"_release_locked": lambda: False, "_is_bot_owner": lambda uid: False}
        p.console = SimpleNamespace(panels=lambda: {}, allowed=AsyncMock(return_value={-1}),
                                    workspace=AsyncMock(), access_page=AsyncMock())
        message = SimpleNamespace(chat_id=3, message_id=4, reply_text=AsyncMock())
        query = SimpleNamespace(data="protect:live:delegates", from_user=SimpleNamespace(id=3), message=message)
        await p._callback_once(SimpleNamespace(callback_query=query), SimpleNamespace(bot=object()))
        p.console.workspace.assert_not_awaited()
        p.console.access_page.assert_not_awaited()
