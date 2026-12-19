from pathlib import Path
import unittest


class RuntimePackageTests(unittest.TestCase):
    def test_docker_copies_all_runtime_modules_and_assets(self):
        required = {"main.py", "group_protection.py", "group_migration.py", "protection_console.py",
                    "protection_records.py", "adaptive_protection.py", "media_analysis.py", "semantic_analysis.py",
                    "poll_options.py", "telegram_state_files.py", "bot_reports.py", "report_process.py",
                    "pdf_guard.py", "r9_update_processor.py", "r9_security_log.py", "nook.jpg", "ok_support.jpg"}
        docker = Path("Dockerfile").read_text(encoding="utf-8")
        allowed = set(Path(".dockerignore").read_text(encoding="utf-8").splitlines())
        copy_line = next(line for line in docker.splitlines() if line.startswith("COPY --chown=bot:bot "))
        for name in required:
            with self.subTest(name=name):
                self.assertTrue(Path(name).is_file())
                self.assertIn("!" + name, allowed)
                self.assertIn(name, copy_line.split())
        self.assertIn("aiohttp", Path("requirements.txt").read_text(encoding="utf-8"))
