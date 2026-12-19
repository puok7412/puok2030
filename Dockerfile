FROM python:3.12-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    OMP_THREAD_LIMIT=1 \
    STATE_PATH=/tmp/publisher_state.json \
    TELEGRAM_REMOTE_PERSISTENCE=1 \
    RESTORE_FROM_TG_ON_BOOT=1 \
    ALLOW_EMPTY_STATE_BOOT=0

RUN apt-get update && apt-get install -y --no-install-recommends \
      ffmpeg \
      tesseract-ocr \
      tesseract-ocr-ara \
      tesseract-ocr-eng \
      tzdata \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --create-home bot

WORKDIR /app
COPY requirements.txt ./
RUN python -m pip install --no-cache-dir -r requirements.txt
COPY --chown=bot:bot main.py group_protection.py group_migration.py protection_console.py protection_records.py adaptive_protection.py media_analysis.py semantic_analysis.py poll_options.py telegram_state_files.py bot_reports.py report_process.py pdf_guard.py r9_update_processor.py r9_security_log.py nook.jpg ok_support.jpg ./
RUN tesseract --list-langs | grep -qx ara \
    && tesseract --list-langs | grep -qx eng \
    && ffmpeg -version >/dev/null \
    && ffprobe -version >/dev/null \
    && python -c 'import media_analysis, semantic_analysis; s=media_analysis.runtime_tools_status(); print(s); assert s["ocr_available"] and s["ffmpeg_available"]'

USER bot
EXPOSE 10000
CMD ["sh", "-c", "exec uvicorn main:app --host 0.0.0.0 --port ${PORT:-10000} --workers 1"]
