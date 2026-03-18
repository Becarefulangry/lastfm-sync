import logging
import psycopg2
import os
import threading
import requests
import asyncio
from http.server import HTTPServer, BaseHTTPRequestHandler
from datetime import datetime
from telegram import Update
from telegram.ext import Application, CommandHandler, ContextTypes
from dotenv import load_dotenv

# Загружаем переменные
load_dotenv()

# Настройки
TELEGRAM_TOKEN = os.getenv('TELEGRAM_TOKEN')
ALLOWED_USERS = [int(id) for id in os.getenv('ALLOWED_USERS', '').split(',') if id]

# GitHub
GITHUB_TOKEN = os.getenv('GITHUB_TOKEN')
GITHUB_REPO = os.getenv('GITHUB_REPO')  # например "Becarefulangry/lastfm-sync"

# Supabase
SUPABASE_CONFIG = {
    'host': os.getenv('SUPABASE_HOST'),
    'port': os.getenv('SUPABASE_PORT'),
    'database': os.getenv('SUPABASE_DATABASE'),
    'user': os.getenv('SUPABASE_USER'),
    'password': os.getenv('SUPABASE_PASSWORD')
}

# Логирование
logging.basicConfig(
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    level=logging.INFO
)
logger = logging.getLogger(__name__)

# ==================== HTTP-сервер для Render ====================

class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header('Content-type', 'text/plain')
        self.end_headers()
        self.wfile.write(b'Bot is running')

    def log_message(self, format, *args):
        return  # Отключаем логи HTTP-сервера

def run_http_server():
    port = int(os.environ.get('PORT', 8000))
    server = HTTPServer(('0.0.0.0', port), HealthHandler)
    print(f"🌐 HTTP server listening on port {port}")
    server.serve_forever()

# ==================== Декоратор пробуждения ====================

pending_wakeup = set()

def wake_up_decorator(handler):
    """Декоратор для команд, которые будят бота"""
    async def wrapped(update: Update, context: ContextTypes.DEFAULT_TYPE):
        user_id = update.effective_user.id
        
        # Если бот только проснулся — покажем "ждун"
        if user_id not in pending_wakeup:
            pending_wakeup.add(user_id)
            await update.message.reply_text(
                "⏳ Бот просыпается... Подожди пару секунд"
            )
            # Даём время на полное пробуждение
            await asyncio.sleep(2)
            pending_wakeup.remove(user_id)
        
        # Выполняем реальную команду
        return await handler(update, context)
    return wrapped

# ==================== Проверка пользователя ====================

def check_user(user_id):
    """Проверяет, разрешён ли пользователь"""
    if not ALLOWED_USERS:
        return True
    return user_id in ALLOWED_USERS

# ==================== Команды бота ====================

async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Команда /start"""
    user = update.effective_user
    if not check_user(user.id):
        await update.message.reply_text("⛔ У вас нет доступа к этому боту.")
        return

    await update.message.reply_text(
        f"🎵 Привет, {user.first_name}!\n\n"
        f"Я бот для отслеживания твоей музыки с Last.fm.\n\n"
        f"📋 Доступные команды:\n"
        f"/sync - статус синхронизации\n"
        f"/syncnow - запустить синхронизацию вручную\n"
        f"/help - помощь"
    )

async def help_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Команда /help"""
    if not check_user(update.effective_user.id):
        await update.message.reply_text("⛔ Нет доступа")
        return

    await update.message.reply_text(
        "🤖 **Команды бота:**\n\n"
        "/sync - статус синхронизации с Last.fm\n"
        "/syncnow - запустить синхронизацию вручную\n"
        "/start - приветствие\n"
        "/help - это сообщение",
        parse_mode='Markdown'
    )

async def sync_status(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Команда /sync - показывает статус синхронизации"""
    if not check_user(update.effective_user.id):
        await update.message.reply_text("⛔ Нет доступа")
        return

    await update.message.reply_text("🔍 Получаю статус...")

    try:
        conn = psycopg2.connect(**SUPABASE_CONFIG)
        cur = conn.cursor()

        # Последний трек
        cur.execute("""
            SELECT artist, track, play_date 
            FROM public.scrobbles 
            ORDER BY play_date DESC 
            LIMIT 1
        """)
        last = cur.fetchone()

        # Количество за сегодня
        cur.execute("""
            SELECT COUNT(*) 
            FROM public.scrobbles 
            WHERE DATE(play_date) = CURRENT_DATE
        """)
        today_count = cur.fetchone()[0]

        # Количество за вчера
        cur.execute("""
            SELECT COUNT(*) 
            FROM public.scrobbles 
            WHERE DATE(play_date) = CURRENT_DATE - 1
        """)
        yesterday_count = cur.fetchone()[0]

        # Общее количество
        cur.execute("SELECT COUNT(*) FROM public.scrobbles")
        total_count = cur.fetchone()[0]

        cur.close()
        conn.close()

        if last:
            artist, track, play_date = last
            time_str = play_date.strftime('%H:%M, %d.%m.%Y')

            message = (
                f"📊 **Статус синхронизации**\n\n"
                f"🎵 Последний трек:\n"
                f"└ {artist} — {track}\n"
                f"└ {time_str}\n\n"
                f"📦 **Статистика:**\n"
                f"└ За сегодня: {today_count}\n"
                f"└ За вчера: {yesterday_count}\n"
                f"└ Всего: {total_count}\n\n"
                f"⏰ Следующая синхронизация: 3:03 ночи"
            )
        else:
            message = "😴 База данных пока пуста"

        await update.message.reply_text(message, parse_mode='Markdown')

    except Exception as e:
        logger.error(f"Ошибка в /sync: {e}")
        await update.message.reply_text("❌ Ошибка при получении статуса")

async def sync_now(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Команда /syncnow — ручной запуск синхронизации через GitHub Actions"""
    if not check_user(update.effective_user.id):
        await update.message.reply_text("⛔ Нет доступа")
        return

    if not GITHUB_TOKEN or not GITHUB_REPO:
        await update.message.reply_text("❌ GitHub токен не настроен")
        return

    await update.message.reply_text("🔄 Запускаю синхронизацию...")

    url = f"https://api.github.com/repos/{GITHUB_REPO}/actions/workflows/sync.yml/dispatches"
    headers = {
        "Authorization": f"Bearer {GITHUB_TOKEN}",
        "Accept": "application/vnd.github.v3+json"
    }
    data = {
        "ref": "main"
    }

    try:
        response = requests.post(url, json=data, headers=headers)
        if response.status_code == 204:
            await update.message.reply_text("✅ Синхронизация запущена! Через пару минут проверь /sync")
        else:
            await update.message.reply_text(f"❌ Ошибка GitHub: {response.status_code}")
    except Exception as e:
        await update.message.reply_text(f"❌ Ошибка: {e}")

# ==================== Запуск бота ====================

def main():
    """Запуск бота"""
    if not TELEGRAM_TOKEN:
        logger.error("Нет TELEGRAM_TOKEN в .env")
        return

    # Запускаем HTTP-сервер в отдельном потоке
    http_thread = threading.Thread(target=run_http_server, daemon=True)
    http_thread.start()

    # Создаём приложение
    app = Application.builder().token(TELEGRAM_TOKEN).build()

    # Добавляем обработчики команд с декоратором пробуждения
    app.add_handler(CommandHandler("start", wake_up_decorator(start)))
    app.add_handler(CommandHandler("help", wake_up_decorator(help_command)))
    app.add_handler(CommandHandler("sync", wake_up_decorator(sync_status)))
    app.add_handler(CommandHandler("syncnow", wake_up_decorator(sync_now)))

    # Запускаем бота
    logger.info("Бот запущен...")
    app.run_polling()

if __name__ == '__main__':
    main()