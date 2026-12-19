# R9.1 — local work in progress

Baseline: `0be1086d5651531ae3a35c93148b3ca50e60b236`; branch: `R9.1-STABILITY`.

Implemented locally: bounded in-memory permission verification and retry for configured protection groups; per-chat waiting before PTB's execution semaphore; numeric-only owner roles and neutral fallback; warmup response closure; separate historical approvals in batch completion logs; daily buttons use the recipient's current protection eligibility, without requiring access to the main administration panel.

Ten focused offline tests passed, including one using python-telegram-bot 21.6; other tests use mocks and extracted production methods. They do not establish actual Telegram permission changes, Render behavior, or field acceptance. PTB marks `process_update` as `@final`: the current processor override works in the offline test but relies on an unsupported extension point and needs review before release or upgrading PTB.

Outstanding before any release: report selection/preview and date/scope/type filtering; bounded and terminable process isolation for report data and PyMuPDF, independent scheduling and safe recovery of daily reports; button initial response and repeated execution under real PTB; validate callback permissions, historical/individual and all-page approvals and counters; ChatMigrated and preservation of group state; periodic jobs, resource contention and remaining regression checks; complete identity labels; verify startup and dependencies in an isolated production-equivalent environment. Do not infer the cause of a server restart without evidence.

The current manual report loads archive pages and constructs the complete historical projection synchronously on the event loop before rendering. The manual and daily report paths also share an asyncio lock and use threads for PDF creation; cancellation cannot terminate those threads. These remain release blockers.

No final production ZIP has been created; this checkpoint is not ready for deployment. Never test with the production token or groups. Do not use old packages or the prohibited production directory. No GitHub or Render action was taken.
