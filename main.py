# main.py
import os, json, time, asyncio, logging
from typing import Any, Dict, List, Optional, Tuple, Set

import httpx
from dotenv import load_dotenv
from fastapi import FastAPI, Request, HTTPException, Query, BackgroundTasks
from fastapi.responses import PlainTextResponse, JSONResponse

# === Google Sheets ===
import gspread
from google.oauth2.service_account import Credentials

# Thread persistence için
import pickle

# --- LOG ---
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("wa-bot")

# --- ENV ---
load_dotenv()

# WhatsApp / Meta
META_VERIFY_TOKEN = os.getenv("META_VERIFY_TOKEN", "")
META_ACCESS_TOKEN = os.getenv("META_ACCESS_TOKEN", "")
META_PHONE_NUMBER_ID = os.getenv("META_PHONE_NUMBER_ID", "")
META_APP_SECRET = os.getenv("META_APP_SECRET", "")  # App Secret
META_APP_ID = os.getenv("META_APP_ID", "")  # App ID ekledim
META_GRAPH_VERSION = os.getenv("META_GRAPH_VERSION", "v23.0")
GRAPH_URL = f"https://graph.facebook.com/{META_GRAPH_VERSION}/{META_PHONE_NUMBER_ID}/messages"

# OpenAI Assistants
OPENAI_API_KEY = os.getenv("OPENAI_API_KEY", "")
OPENAI_ASSISTANT_ID = os.getenv("OPENAI_ASSISTANT_ID", "")
OPENAI_BASE = os.getenv("OPENAI_BASE", "https://api.openai.com").rstrip("/")

# Google Sheets bloklist ayarları
GSHEETS_SA_JSON = os.getenv("GSHEETS_SA_JSON", "")         # JSON içerik veya dosya yolu
BLOCKLIST_SHEET_ID = os.getenv("BLOCKLIST_SHEET_ID", "")   # Spreadsheet ID
BLOCKLIST_WORKSHEET = os.getenv("BLOCKLIST_WORKSHEET", "") # Tab adı (boşsa ilk sayfa)
BLOCKLIST_COLUMN = os.getenv("BLOCKLIST_COLUMN", "A")      # "A" ya da başlık ("number")
BLOCKLIST_REFRESH_SEC = int(os.getenv("BLOCKLIST_REFRESH_SEC", "300"))  # 5 dakika

# --- App ---
app = FastAPI()

# numara -> OpenAI thread_id (RAM)
THREADS: Dict[str, str] = {}

# blok listesi (normalize)
BLOCKLIST: Set[str] = set()
_BLOCKLIST_LAST_FETCH = 0.0
_LAST_SHEET_HASH = None  # Son içerik hash'i
_gc = None  # gspread client cache


# ---------- Thread Persistence ----------
def save_threads():
    """Thread'leri dosyaya kaydet"""
    try:
        with open('threads.pkl', 'wb') as f:
            pickle.dump(THREADS, f)
        log.info(f"Threads saved: {len(THREADS)} entries")
    except Exception as e:
        log.error(f"Error saving threads: {e}")


def load_threads():
    """Thread'leri dosyadan yükle"""
    global THREADS
    try:
        with open('threads.pkl', 'rb') as f:
            THREADS = pickle.load(f)
        log.info(f"Threads loaded: {len(THREADS)} entries")
    except FileNotFoundError:
        THREADS = {}
        log.info("No threads file found, starting fresh")
    except Exception as e:
        log.error(f"Error loading threads: {e}")
        THREADS = {}


# ---------- Util ----------
def normalize_msisdn(raw: str) -> str:
    # Sadece rakamları al
    cleaned = "".join(ch for ch in str(raw) if ch.isdigit())
    
    # Hiç değiştirme - direkt o şekilde karşılaştır
    return cleaned



def _build_gspread_client():
    global _gc
    if _gc is not None:
        return _gc

    # Service account bilgilerini direkt buraya ekleyin
    service_account_info = {
        "type": "service_account",
        "project_id": "delta-album-467809-c0",
        "private_key_id": "01473b900a671f8e4f646f42a02b67e8f4b06c1c", 
        "private_key": "-----BEGIN PRIVATE KEY-----\nMIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQDC0rALC0Ygzc/7\nH66RvxktxpDKSoStCIrdhvcs2YcYDM/owq9bU7iLJwwVhaXmDO/KWTnULHOk6uar\nArUtFIXRnIOh6+p6YyOLvRSDonFsCY+FRFv2aoh8b8osiywJ8YkZ6Cj9qq7FIMON\n4y5V9DyawEh+uN2nUdbqbk6/HBOrBOyv4GN8KfxPwvvF1OwF2yR04Cz7/ibPKxii\n1o2XHzaHOqJjx5JGHMGe7fS7j5fHYkcoR90/ajDeMr5c/hs70KIFtSa9JO0N2v1f\nLCmAunw2z3j8WJmqcQrPovdl6Kc2EUocmfbeNsE4hhhxOM5l5VyIAJG+vP7I/bsN\nWAojAEcDAgMBAAECggEAIqESe5QQbgpHOqrh+7QNBK7z05E1ThBjpoaz7rvnoGW+\nmu/n/YK/HbTeGAE+gMqx4LTFa6pPD/RU9fawP4gTVTPNzf1CG2j9y3vbZp58LKjy\nYszIz98VzZCNTieat1XAeeNjTduF3zI4sEK+XLbiAtvExwmTFIeefOMIij2yXUZe\nKK95UNM0huv+lFQWLBB77R8aPRZjhc7oVLL9ssfhR+B3k4egsn9AFltYEXjyXVq0\nRhkb0uWF9X5Xj7ziHLNAn2q0tCS0UqJFzzz0L0lbTi4kdO8OMGUTC1U0+BFoqMO+\nHKEcCoDhtGv0+pQAZDxmPpOsWz2umGd3WeEOCJvtyQKBgQDyKhkQ79J0wpbXWFcl\no+QlxGLCSZet3xjgmy5kI7JeU9UChylPkoL5Vx0C60p6t+4IB5votWZ4G6fS+9Z8\n/K4lha9185R5UK9U7gkDZRmvYxdwiwYS1Uo4wuSTnlmqfuUzDUArcuFu3jJkXPMf\nevx4/nhiL6BN8VowZJToXnpT3wKBgQDN9Cw8oaW2fVwxbjOusGe7j5zsMrSEqzBB\n1wRBUm0g/bb9/FNF4qcb6IpILw1+2PlGvFecz231IMULjQJk1Qairg4VMxtPHoih\nFzdV7Da1Up8IOKJ5IbBQxvbGHd9cIdBGyLFPkf2ywWcInBAsC2Uhns6CyNewd4OM\nvUduHsIRXQKBgQCgz1PV62vWHWINnpxAYpUef0sVucj/rSbYADTOSuYnvYO2KgtE\nzAYtjau2RIkw9PMcYfEml090cuj/Mj08wo7iW+Qob5go92t2+psBpiFoVmU6Vxex\nafHfv4wKex0QGzQYsrPqJl+NQAA2pYLNZN5Derh2eyn4mE1L1X8Mz7BsAQKBgDS0\nLnnZl/GKRQR1Qg6LIBCUYMDk/OMSd8fxgSpCMKEHrEN0xc6VgNQYfwKX3+k9FxVt\n7zG2t1nKaAJbtGgfR5Jr3ji4ml1139rxePyo9RsTqJTPAWzkHR2evNnYHSeTk5v5\nkb5eCsEq0vYWEeFjjR68Z/Z59RA4lVZ3vYbFoj4VAoGAW6G/FeYlkofl1mpqQF88\nVeWk1iw/c+AP6JB9f6/3rzpROm/buM4LpB/fCmjFGLHNtmZI0hTUvACCIHHNUX0F\nlGvQOOUcvfoGy6PCA4yrmhOtbvZTo8F73sQRH+FnEx04ns8s2o0wQghvHdp5wab8\n1z4lfjhT3X5yI6erfjY3zYM=\n-----END PRIVATE KEY-----\n",
        "client_email": "sheet-326@delta-album-467809-c0.iam.gserviceaccount.com",
        "client_id": "102879445757265952936",
        "auth_uri": "https://accounts.google.com/o/oauth2/auth",
        "token_uri": "https://oauth2.googleapis.com/token",
        "auth_provider_x509_cert_url": "https://www.googleapis.com/oauth2/v1/certs",
        "client_x509_cert_url": "https://www.googleapis.com/robot/v1/metadata/x509/sheet-326%40delta-album-467809-c0.iam.gserviceaccount.com",
        "universe_domain": "googleapis.com"
    }

    scope = ["https://www.googleapis.com/auth/spreadsheets.readonly"]
    creds = Credentials.from_service_account_info(service_account_info, scopes=scope)
    _gc = gspread.authorize(creds)
    return _gc


def refresh_blocklist(force: bool = False) -> None:
    """Sadece sheet içeriği değişmişse yeniler."""
    global BLOCKLIST, _BLOCKLIST_LAST_FETCH, _LAST_SHEET_HASH
    
    if not BLOCKLIST_SHEET_ID:
        return
        
    try:
        # Önce sheet'in ilk satırını al (hızlı kontrol)
        gc = _build_gspread_client()
        sh = gc.open_by_key(BLOCKLIST_SHEET_ID)
        
        if BLOCKLIST_WORKSHEET:
            ws = sh.worksheet(BLOCKLIST_WORKSHEET)
        else:
            ws = sh.get_worksheet(0)
            
        # İlk 10 satırı al ve hash'le
        quick_check = ws.get('A1:A10')
        current_hash = str(hash(str(quick_check)))
        
        if force or _LAST_SHEET_HASH != current_hash:
            # Değişiklik var, tam listeyi al - direkt burada yap
            try:
                values = ws.get_all_values()
                nums = set()
                
                for r, row in enumerate(values):
                    if 0 < len(row):  # A sütunu var mı
                        raw = row[0]  # A sütunu
                        if raw and raw.strip():
                            n = normalize_msisdn(raw)
                            if n:
                                nums.add(n)
                
                BLOCKLIST = nums
                _LAST_SHEET_HASH = current_hash
                _BLOCKLIST_LAST_FETCH = time.time()
                log.info(f"Blocklist güncellendi: {len(BLOCKLIST)} numara")
                
            except Exception as fetch_error:
                log.error(f"Blocklist fetch hatası: {fetch_error}")
                # Hata durumunda eski listeyi koru
        
    except Exception as e:
        log.error(f"Error refreshing blocklist: {e}")
        # Hata durumunda eski listeyi koru, bot çökmesin


def is_blocked(number: str) -> bool:
    normalized = normalize_msisdn(number)
    is_in_blocklist = normalized in BLOCKLIST
    log.info(f"Checking block: '{number}' -> '{normalized}' -> blocked: {is_in_blocklist}")
    log.info(f"Blocklist: {list(BLOCKLIST)}")
    return is_in_blocklist


def openai_headers() -> Dict[str, str]:
    return {
        "Authorization": f"Bearer {OPENAI_API_KEY}",
        "Content-Type": "application/json",
        "OpenAI-Beta": "assistants=v2",
    }


# ---------- WhatsApp ----------
async def send_whatsapp_text(to_number: str, text: str) -> None:
    if not META_ACCESS_TOKEN or not META_PHONE_NUMBER_ID:
        raise RuntimeError("META_ACCESS_TOKEN veya META_PHONE_NUMBER_ID eksik.")

    payload = {
        "messaging_product": "whatsapp",
        "to": to_number,
        "type": "text",
        "text": {"body": text},
    }
    headers = {
        "Authorization": f"Bearer {META_ACCESS_TOKEN}",
        "Content-Type": "application/json",
    }
    
    # App Secret varsa header'a ekle
    if META_APP_SECRET:
        headers["X-Hub-Signature-256"] = META_APP_SECRET

    async with httpx.AsyncClient(timeout=30) as client:
        r = await client.post(GRAPH_URL, json=payload, headers=headers)
        if r.status_code >= 400:
            log.error(f"WhatsApp send error {r.status_code}: {r.text}")
        r.raise_for_status()


def extract_text_messages(body: Dict[str, Any]) -> List[Dict[str, str]]:
    results: List[Dict[str, str]] = []
    for entry in body.get("entry", []):
        for change in entry.get("changes", []):
            value = change.get("value", {})
            if value.get("messaging_product") != "whatsapp":
                continue
            for msg in value.get("messages", []) or []:
                from_number = msg.get("from")
                mtype = msg.get("type")
                if mtype == "text" and "text" in msg:
                    txt = (msg["text"].get("body") or "").strip()
                    if txt:
                        results.append({"from": from_number, "text": txt})
                elif mtype == "interactive":
                    inter = msg.get("interactive", {}) or {}
                    title = ""
                    if "button_reply" in inter:
                        title = inter["button_reply"].get("title", "")
                    elif "list_reply" in inter:
                        title = inter["list_reply"].get("title", "")
                    title = (title or "").strip()
                    if title:
                        results.append({"from": from_number, "text": title})
                elif mtype in ("image", "audio", "document", "video", "sticker", "location"):
                    results.append({"from": from_number, "text": f"[{mtype} received]"})
    return results


# ---------- OpenAI Assistants ----------
async def call_openai_assistant(user_text: str, thread_id: Optional[str] = None) -> Tuple[str, str]:
    if not OPENAI_API_KEY or not OPENAI_ASSISTANT_ID:
        return ("Asistan yapılandırılmamış. (OPENAI_API_KEY/OPENAI_ASSISTANT_ID eksik)", thread_id or "")

    headers = openai_headers()

    async with httpx.AsyncClient(timeout=60) as client:
        created_now = False
        if not thread_id:
            resp = await client.post(f"{OPENAI_BASE}/v1/threads", headers=headers, json={})
            if resp.status_code >= 400:
                msg = f"Asistan API hatası (threads): {resp.status_code} {resp.text}"
                log.error(msg)
                return (msg, thread_id or "")
            thread_id = resp.json()["id"]
            created_now = True
            log.info(f"Yeni thread oluşturuldu: {thread_id}")

        # Mesajı thread'e ekle
        resp_msg = await client.post(
            f"{OPENAI_BASE}/v1/threads/{thread_id}/messages",
            headers=headers,
            json={"role": "user", "content": user_text},
        )
        if resp_msg.status_code >= 400:
            msg = f"Asistan API hatası (messages): {resp_msg.status_code} {resp_msg.text}"
            log.error(msg)
            return (msg, thread_id)
        
        log.info(f"Mesaj thread'e eklendi: {user_text[:50]}...")

        # Run başlat
        run_resp = await client.post(
            f"{OPENAI_BASE}/v1/threads/{thread_id}/runs",
            headers=headers,
            json={
                "assistant_id": OPENAI_ASSISTANT_ID,
                "max_prompt_tokens": 32000,  # Token limiti ekle
                "max_completion_tokens": 4096,  # Completion token limiti
                "temperature": 0.7  # Daha tutarlı cevaplar için
            },
        )
        if run_resp.status_code >= 400:
            msg = f"Asistan API hatası (runs): {run_resp.status_code} {resp.text}"
            log.error(msg)
            return (msg, thread_id)
        
        run_data = run_resp.json()
        run_id = run_data["id"]
        log.info(f"Run başlatıldı: {run_id}")

        # Run durumunu takip et - daha detaylı logging
        deadline = time.time() + 15  # 15 saniyeye çıkar
        check_count = 0

        while True:
            check_count += 1
            status_resp = await client.get(
                f"{OPENAI_BASE}/v1/threads/{thread_id}/runs/{run_id}", headers=headers
            )
            if status_resp.status_code >= 400:
                msg = f"Asistan API hatası (run status): {status_resp.status_code} {status_resp.text}"
                log.error(msg)
                return (msg, thread_id)
            
            status_data = status_resp.json()
            s = status_data.get("status")
            log.info(f"Run durumu kontrol #{check_count}: {s}")
            
            if s == "completed":
                log.info("Run tamamlandı, mesajları al")
                break
            if s in ("failed", "cancelled", "expired"):
                error_msg = status_data.get("last_error", {}).get("message", "Bilinmeyen hata")
                msg = f"Asistan işlemi başarısız: {s} - {error_msg}"
                log.error(msg)
                return (msg, thread_id)
            if s == "requires_action":
                # Tool calls varsa logla
                required_action = status_data.get("required_action", {})
                log.warning(f"Action gerekli: {required_action}")
                return ("Asistan bir işlem yapmaya çalışıyor ancak bunu tamamlayamadım.", thread_id)
            if time.time() > deadline:
                log.warning(f"Timeout! Run hala {s} durumunda.")
                return ("[Cevap hazırlanıyor, birazdan yanıt alacaksınız.]", thread_id)
            
            await asyncio.sleep(0.8)  # Biraz daha bekle

        # Mesajları al - limit ekle
        msgs_resp = await client.get(
            f"{OPENAI_BASE}/v1/threads/{thread_id}/messages?limit=10&order=desc", 
            headers=headers
        )
        if msgs_resp.status_code >= 400:
            msg = f"Asistan API hatası (get messages): {msgs_resp.status_code} {msgs_resp.text}"
            log.error(msg)
            return (msg, thread_id)
        
        msgs_data = msgs_resp.json()
        data = msgs_data.get("data", [])
        log.info(f"Toplam {len(data)} mesaj alındı")

        # En son assistant mesajını bul
        for i, m in enumerate(data):
            log.info(f"Mesaj {i}: role={m.get('role')}, content_count={len(m.get('content', []))}")
            if m.get("role") == "assistant":
                pieces = []
                content_list = m.get("content") or []
                
                for j, p in enumerate(content_list):
                    content_type = p.get("type")
                    log.info(f"  Content {j}: type={content_type}")
                    
                    if content_type == "text":
                        text_obj = p.get("text", {})
                        text_value = text_obj.get("value", "")
                        if text_value:
                            pieces.append(text_value)
                            log.info(f"    Text bulundu: {text_value[:100]}...")

                if pieces:
                    val = "\n".join(t.strip() for t in pieces if t and t.strip())
                    log.info(f"Birleştirilmiş cevap: {val[:200]}...")
                    
                    if val:
                        # HİÇ FİLTRE YOK - Assistant'ın verdiği her cevabı gönder
                        return (val, thread_id)
                else:
                    log.warning(f"Assistant mesajında text content bulunamadı")

        # Hiç cevap bulunamadı
        fallback = "[Asistan cevap vermedi - lütfen tekrar deneyin]"
        if created_now:
            fallback += " (Yeni sohbet başlatıldı)"
        log.warning("Assistant'tan hiç cevap alınamadı")
        return (fallback, thread_id)


# Geçici çözüm - Chat Completions fallback
async def fallback_chat_completion(user_text: str) -> str:
    """Assistants API çalışmazsa bu kullanılır"""
    headers = {
        "Authorization": f"Bearer {OPENAI_API_KEY}",
        "Content-Type": "application/json",
    }
    
    payload = {
        "model": "gpt-4-turbo",
        "messages": [
            {"role": "system", "content": "Sen yardımcı bir asistansın. Türkçe cevap ver."},
            {"role": "user", "content": user_text}
        ],
        "max_tokens": 1000,
        "temperature": 0.7
    }
    
    try:
        async with httpx.AsyncClient(timeout=30) as client:
            resp = await client.post(f"{OPENAI_BASE}/v1/chat/completions", headers=headers, json=payload)
            if resp.status_code == 200:
                data = resp.json()
                return data["choices"][0]["message"]["content"]
    except Exception as e:
        log.error(f"Fallback chat completion hatası: {e}")
    
    return "Üzgünüm, şu anda yanıt veremiyorum. Lütfen daha sonra tekrar deneyin."


# ---------- Background handler ----------
async def handle_message(user_number: str, user_text: str):
    try:
        # Sadece sheet değişmişse güncelle (maliyeti düşür)
        refresh_blocklist(force=False)

        if is_blocked(user_number):
            log.info(f"Blocked by sheet: {user_number}")
            return

        thread_id = THREADS.get(user_number)
        
        reply, used_thread = await call_openai_assistant(user_text, thread_id=thread_id)
        
        # Eğer assistant cevap veremezse fallback kullan
        if "[Asistan cevap vermedi" in reply:
            log.warning("Assistant başarısız, fallback kullanılıyor")
            reply = await fallback_chat_completion(user_text)
        elif used_thread and used_thread != thread_id:
            THREADS[user_number] = used_thread
            # Thread'leri kaydet
            save_threads()

        try:
            await send_whatsapp_text(user_number, reply[:4000])
            log.info(f"Replied to {user_number}: {reply[:100]}...")
        except Exception as send_error:
            log.error(f"WhatsApp gönderim hatası: {send_error}")
            
    except Exception as e:
        log.error(f"handle_message error: {e}")


# ---------- Routes ----------
@app.get("/webhook", response_class=PlainTextResponse)
async def verify(
    hub_mode: Optional[str] = Query(None, alias="hub.mode"),
    hub_challenge: Optional[str] = Query(None, alias="hub.challenge"),
    hub_verify_token: Optional[str] = Query(None, alias="hub.verify_token"),
):
    expected = META_VERIFY_TOKEN or ""
    if hub_mode == "subscribe" and hub_verify_token == expected and (hub_challenge is not None):
        return hub_challenge
    raise HTTPException(status_code=403, detail="Verification failed")


@app.on_event("startup")
async def on_start():
    # Thread'leri yükle
    load_threads()
    # İlk yüklemede blocklist'i al
    refresh_blocklist(force=True)
    log.info("Bot started. Blocklist and threads loaded.")


@app.on_event("shutdown")
async def on_shutdown():
    # Thread'leri kaydet
    save_threads()
    log.info("Bot shutting down. Threads saved.")


@app.post("/webhook")
async def webhook(request: Request, background_tasks: BackgroundTasks):
    body = await request.json()
    log.info(f"Incoming webhook: {json.dumps(body)[:500]}")

    messages = extract_text_messages(body)
    if not messages:
        log.info("No text messages found, ignoring webhook")
        return {"status": "ignored"}

    log.info(f"Found {len(messages)} text messages to process")
    
    # Her mesaj için arka planda handler çalıştır
    for m in messages:
        user_number = normalize_msisdn(m["from"])
        user_text = m["text"]
        log.info(f"Processing message from {user_number}: '{user_text}'")
        background_tasks.add_task(handle_message, user_number, user_text)

    # Anında 200 OK — Meta beklemesin
    return {"status": "ok"}