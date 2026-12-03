"""Manually verify a Telegram bot and discover chat IDs without sending a message."""

import asyncio
import os
import re
from getpass import getpass

from dotenv import load_dotenv

from app.core.config import PROJECT_ROOT, AlertSettings
from app.services.telegram_service import TelegramError, TelegramService


async def discover_chat_ids(token: str) -> int:
    telegram = TelegramService(AlertSettings(bot_token=token))
    try:
        await telegram.call("getMe", {})
        print("Token accepted. Send /start or a new message to the bot if you have not already.")
        updates = await telegram.call("getUpdates", {"timeout": 0, "allowed_updates": ["message"]})
        chat_ids = set()
        for update in updates if isinstance(updates, list) else []:
            message = update.get("message") if isinstance(update, dict) else None
            chat = message.get("chat") if isinstance(message, dict) else None
            chat_id = chat.get("id") if isinstance(chat, dict) else None
            if type(chat_id) is int:
                chat_ids.add(chat_id)
        if not chat_ids:
            print("No chat IDs found. Stop any poller, send /start or a new message, and rerun.")
            return 1
        for chat_id in sorted(chat_ids):
            print(f"TELEGRAM_CHAT_ID={chat_id}")
        return 0
    except TelegramError as error:
        print(f"Telegram setup failed ({error.category}). Check the bot and stop any competing poller or webhook.")
        return 1
    finally:
        await telegram.close()


def main() -> int:
    load_dotenv(PROJECT_ROOT / ".env", override=False, interpolate=False, encoding="utf-8-sig")
    token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip() or getpass("Telegram bot token: ").strip()
    if not re.fullmatch(r"[0-9]{1,20}:[A-Za-z0-9_-]{20,100}", token):
        print("Missing or invalid token format.")
        return 1
    return asyncio.run(discover_chat_ids(token))


if __name__ == "__main__":
    raise SystemExit(main())
