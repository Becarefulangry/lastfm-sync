import os
import sys
import requests
import psycopg2
from datetime import datetime, timezone
from dotenv import load_dotenv

load_dotenv(dotenv_path="/Users/artemrostokin/lastfm-sync/.env")

CRONITOR_PING_URL = os.environ.get("CRONITOR_PING_SYNC", "").strip()
MAX_AGE_HOURS = float(os.environ.get("MAX_DATA_AGE_HOURS", "24"))


def ping(status="ok"):
    """Пингует Cronitor. status='ok' или 'fail'."""
    if not CRONITOR_PING_URL:
        print("   (CRONITOR_PING_SYNC не задан — ping пропущен)")
        return
    url = f"{CRONITOR_PING_URL}?state={status}"
    try:
        r = requests.get(url, timeout=10)
        print(f"   Cronitor ping ({status}) → HTTP {r.status_code}")
    except Exception as e:
        print(f"   ⚠️ Cronitor ping failed: {e}")


try:
    conn = psycopg2.connect(
        host=os.environ['SUPABASE_HOST'],
        port=os.environ['SUPABASE_PORT'],
        database=os.environ['SUPABASE_DATABASE'],
        user=os.environ['SUPABASE_USER'],
        password=os.environ['SUPABASE_PASSWORD'],
        sslmode='require', connect_timeout=10,
    )
    cur = conn.cursor()
    cur.execute("SELECT MAX(play_date) FROM public.scrobbles")
    max_pd = cur.fetchone()[0]
    cur.close(); conn.close()
except Exception as e:
    print(f"❌ Ошибка подключения к БД: {e}")
    ping("fail"); sys.exit(1)

if not max_pd:
    print("❌ Нет данных в scrobbles")
    ping("fail"); sys.exit(1)

now_naive = datetime.now(timezone.utc).replace(tzinfo=None)
age_h = (now_naive - max_pd).total_seconds() / 3600
print(f"📅 MAX(play_date): {max_pd}")
print(f"   Возраст: {age_h:.1f}ч (порог {MAX_AGE_HOURS}ч)")

if age_h > MAX_AGE_HOURS:
    print(f"❌ Данные устарели на {age_h:.1f}ч")
    ping("fail")
    sys.exit(1)

print(f"✅ Данные свежие")
ping("ok")
