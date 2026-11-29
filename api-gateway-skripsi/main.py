import os
import json
import base64
import asyncio
import secrets
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from typing import Optional
from urllib.parse import quote
import sqlite3

from dotenv import load_dotenv
from fastapi import FastAPI, Depends, HTTPException, status, Body
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from fastapi.middleware.cors import CORSMiddleware
import httpx
from pydantic import BaseModel, Field

load_dotenv()

MAGENTO_BASE_URL = os.getenv("MAGENTO_BASE_URL")
MAGENTO_INTEGRATION_TOKEN = os.getenv("MAGENTO_INTEGRATION_TOKEN")
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
KEYCLOAK_USERINFO_URL = "http://localhost:8080/realms/ecommerce-sso/protocol/openid-connect/userinfo"
FRONTEND_BASE_URL = "http://frontend-sso.test/index.html"
DB_NAME = "ecommerce_sso.db"

security = HTTPBearer()


# ==========================================
# 1. INISIALISASI BASIS DATA MIKRO (SQLITE)
# ==========================================
def init_db():
    conn = sqlite3.connect(DB_NAME)
    cursor = conn.cursor()

    # Tabel 1: Preferensi langganan & Chat ID asli per pelanggan
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS telegram_subscribers (
            email TEXT PRIMARY KEY,
            chat_id TEXT,
            is_subscribed BOOLEAN DEFAULT 0
        )
    """)

    # Tabel 2: Riwayat eksekusi broadcast beserta status/alasan gagal
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS broadcast_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp TEXT,
            admin_email TEXT,
            sku TEXT,
            product_name TEXT,
            discount TEXT,
            message TEXT,
            recipient_count INTEGER,
            status_note TEXT
        )
    """)

    # Tabel 3 (BARU): Token tautan sekali pakai (One-Time Pairing Token) dari Bot Telegram
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS telegram_linking_tokens (
            token TEXT PRIMARY KEY,
            chat_id TEXT NOT NULL,
            expires_at TEXT NOT NULL
        )
    """)

    # Auto-migration untuk kompatibilitas tabel lama
    try:
        cursor.execute(
            "ALTER TABLE broadcast_history ADD COLUMN status_note TEXT DEFAULT 'BERHASIL: Terkirim ke pelanggan aktif.'"
        )
    except sqlite3.OperationalError:
        pass

    conn.commit()
    conn.close()


# ==========================================
# 2. BOT TELEGRAM LONG POLLING (BACKGROUND)
# ==========================================
async def send_telegram_html(chat_id: str, html_text: str, reply_markup: Optional[dict] = None):
    """Helper mengirim pesan HTML ke Telegram agar aman dari karakter underscore pada email."""
    if not TELEGRAM_BOT_TOKEN or not chat_id:
        return False
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    payload = {"chat_id": chat_id, "text": html_text, "parse_mode": "HTML"}
    if reply_markup:
        payload["reply_markup"] = reply_markup
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.post(url, json=payload)
            return resp.status_code == 200
    except Exception:
        return False


def create_linking_token(chat_id: str) -> str:
    """Membuat kode tautan acak sekali pakai (berlaku 10 menit) di SQLite."""
    token = f"TG-{secrets.token_hex(3).upper()}"
    expires_at = (datetime.now() + timedelta(minutes=10)).strftime("%Y-%m-%d %H:%M:%S")

    conn = sqlite3.connect(DB_NAME)
    cursor = conn.cursor()
    # Bersihkan token lama milik chat_id yang sama agar tidak menumpuk
    cursor.execute("DELETE FROM telegram_linking_tokens WHERE chat_id = ?", (str(chat_id),))
    cursor.execute(
        "INSERT INTO telegram_linking_tokens (token, chat_id, expires_at) VALUES (?, ?, ?)",
        (token, str(chat_id), expires_at)
    )
    conn.commit()
    conn.close()
    return token


def consume_linking_token(token: str) -> tuple[Optional[str], Optional[str]]:
    """Memvalidasi & menghapus One-Time Pairing Token. Mengembalikan (chat_id, error_msg)."""
    clean_token = token.strip().upper()
    conn = sqlite3.connect(DB_NAME)
    cursor = conn.cursor()
    cursor.execute("SELECT chat_id, expires_at FROM telegram_linking_tokens WHERE token = ?", (clean_token,))
    row = cursor.fetchone()

    if not row:
        conn.close()
        return None, "Kode tautan Telegram tidak ditemukan atau sudah pernah dipakai."

    chat_id, expires_at_str = row
    expires_at = datetime.strptime(expires_at_str, "%Y-%m-%d %H:%M:%S")

    # Hapus token segera (sekali pakai)
    cursor.execute("DELETE FROM telegram_linking_tokens WHERE token = ?", (clean_token,))
    conn.commit()
    conn.close()

    if datetime.now() > expires_at:
        return None, "Kode tautan Telegram sudah kedaluwarsa (lebih dari 10 menit). Silakan tekan /start ulang di bot."

    return str(chat_id), None


async def telegram_polling_loop():
    """Mendengarkan perintah /start & tombol persetujuan di Bot Telegram via Long Polling."""
    if not TELEGRAM_BOT_TOKEN:
        print("[Telegram Bot] TELEGRAM_BOT_TOKEN tidak ditemukan di .env, polling dilewati.")
        return

    base_api = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}"
    offset = 0

    async with httpx.AsyncClient(timeout=35.0) as client:
        # Pastikan tidak ada webhook aktif agar Long Polling berjalan normal
        try:
            await client.get(f"{base_api}/deleteWebhook")
            print("[Telegram Bot] Long Polling aktif dan siap menerima pesan /start...")
        except Exception as e:
            print(f"[Telegram Bot] Gagal reset webhook: {e}")

        while True:
            try:
                resp = await client.get(
                    f"{base_api}/getUpdates",
                    params={"offset": offset, "timeout": 20}
                )
                if resp.status_code != 200:
                    await asyncio.sleep(3)
                    continue

                updates = resp.json().get("result", [])
                for upd in updates:
                    offset = upd["update_id"] + 1

                    # 1. Tangani pesan teks (/start)
                    if "message" in upd:
                        msg = upd["message"]
                        chat_id = str(msg["chat"]["id"])
                        first_name = msg.get("from", {}).get("first_name", "Pelanggan")
                        text = (msg.get("text") or "").strip()

                        if text.startswith("/start"):
                            keyboard = {
                                "inline_keyboard": [
                                    [
                                        {"text": "✅ Ya, Setuju Berlangganan", "callback_data": "agree_subscribe"},
                                        {"text": "❌ Tidak", "callback_data": "decline_subscribe"}
                                    ]
                                ]
                            }
                            welcome_msg = (
                                f"Halo <b>{first_name}</b>! 👋\n\n"
                                f"Chat ID Telegram Anda berhasil terdeteksi secara otomatis:\n"
                                f"🆔 <code>{chat_id}</code>\n\n"
                                f"Apakah Anda bersedia menautkan akun ini dan berlangganan notifikasi promo dari toko kami?"
                            )
                            await send_telegram_html(chat_id, welcome_msg, reply_markup=keyboard)

                    # 2. Tangani klik tombol interaktif (Inline Keyboard)
                    elif "callback_query" in upd:
                        cb = upd["callback_query"]
                        cb_id = cb["id"]
                        cb_data = cb.get("data", "")
                        chat_id = str(cb["message"]["chat"]["id"])

                        # Hentikan indikator loading tombol di aplikasi Telegram
                        await client.post(f"{base_api}/answerCallbackQuery", json={"callback_query_id": cb_id})

                        if cb_data == "agree_subscribe":
                            token = create_linking_token(chat_id)
                            link_url = f"{FRONTEND_BASE_URL}?tg_token={token}"
                            reply_msg = (
                                f"✅ <b>Persetujuan diterima!</b>\n\n"
                                f"Chat ID Anda (<code>{chat_id}</code>) telah disiapkan untuk ditautkan.\n"
                                f"Silakan selesaikan pendaftaran/login SSO melalui tautan berikut (berlaku 10 menit):\n\n"
                                f"🔗 {link_url}\n\n"
                                f"📱 <i>Jika Anda membuka bot ini dari HP dan login di komputer, cukup masukkan kode singkat ini pada Portal Toko:</i>\n"
                                f"🔑 <code>{token}</code>"
                            )
                            await send_telegram_html(chat_id, reply_msg)

                        elif cb_data == "decline_subscribe":
                            await send_telegram_html(
                                chat_id,
                                "Baik, Anda memilih untuk tidak berlangganan saat ini. "
                                "Anda dapat menekan /start kapan saja jika berubah pikiran. 😊"
                            )

            except asyncio.CancelledError:
                print("[Telegram Bot] Long Polling dihentikan dengan bersih.")
                break
            except Exception as e:
                print(f"[Telegram Bot] Gangguan koneksi polling (mencoba lagi dalam 3 detik): {e}")
                await asyncio.sleep(3)


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    polling_task = asyncio.create_task(telegram_polling_loop())
    yield
    polling_task.cancel()
    try:
        await polling_task
    except asyncio.CancelledError:
        pass


app = FastAPI(
    title="API Gateway Skripsi (Revisi RBAC 3 Role & Bot Pairing)",
    description="Middleware Omnichannel Berbasis RBAC (Customer, Marketing, Admin) untuk Magento & Keycloak",
    version="3.0.0",
    lifespan=lifespan
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://frontend-sso.test",
        "http://127.0.0.1:5500",
        "http://localhost:5500",
        "http://localhost",
        "http://127.0.0.1:65364"
    ],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# ==========================================
# 3. FUNGSI KEAMANAN, INTROSPEKSI & RBAC
# ==========================================
def extract_roles_from_jwt(token: str) -> list:
    """Mengekstrak daftar role dari payload JWT Keycloak (realm_access.roles)."""
    try:
        parts = token.split(".")
        if len(parts) < 2:
            return []
        payload_b64 = parts[1]
        padding = "=" * ((4 - len(payload_b64) % 4) % 4)
        decoded_bytes = base64.urlsafe_b64decode(payload_b64 + padding)
        payload_data = json.loads(decoded_bytes.decode("utf-8"))
        return payload_data.get("realm_access", {}).get("roles", [])
    except Exception:
        return []


async def verify_token_with_keycloak(token: str):
    """Memvalidasi keaktifan token secara real-time ke endpoint /userinfo Keycloak."""
    async with httpx.AsyncClient(timeout=10.0) as client:
        headers = {"Authorization": f"Bearer {token}"}
        response = await client.get(KEYCLOAK_USERINFO_URL, headers=headers)
        if response.status_code != 200:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Akses Ditolak! KTP Digital (JWT) tidak valid atau sudah kedaluwarsa di Keycloak."
            )
        return response.json()


async def verify_jwt_and_swap_token(credentials: HTTPAuthorizationCredentials = Depends(security)):
    """Memvalidasi JWT lalu menukarnya dengan Integration Token Magento (Token Swapping)."""
    jwt_keycloak = credentials.credentials
    if not jwt_keycloak:
        raise HTTPException(status_code=401, detail="KTP Digital (JWT) tidak ditemukan!")
    await verify_token_with_keycloak(jwt_keycloak)
    return MAGENTO_INTEGRATION_TOKEN


async def verify_admin_role(credentials: HTTPAuthorizationCredentials = Depends(security)):
    """Dependency RBAC Admin Toko: Hanya role 'admin' untuk CRUD katalog Magento."""
    token_keycloak = credentials.credentials
    user_info = await verify_token_with_keycloak(token_keycloak)
    roles = extract_roles_from_jwt(token_keycloak)

    if "admin" not in roles:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Akses Ditolak (403 Forbidden)! Rute manajemen produk ini hanya untuk Admin Toko (role: admin)."
        )
    return user_info


async def verify_marketing_role(credentials: HTTPAuthorizationCredentials = Depends(security)):
    """Dependency RBAC Tim Marketing: Hanya role 'marketing' untuk Broadcast & Riwayat."""
    token_keycloak = credentials.credentials
    user_info = await verify_token_with_keycloak(token_keycloak)
    roles = extract_roles_from_jwt(token_keycloak)

    if "marketing" not in roles:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Akses Ditolak (403 Forbidden)! Rute broadcast ini hanya untuk Tim Marketing (role: marketing)."
        )
    return user_info


# ==========================================
# 4. ENDPOINT AUTENTIKASI & SINKRONISASI
# ==========================================
class AuthSyncPayload(BaseModel):
    tg_token: Optional[str] = None


@app.post("/api/v1/auth")
async def authenticate_and_sync(
    payload: Optional[AuthSyncPayload] = Body(default=None),
    credentials: HTTPAuthorizationCredentials = Depends(security)
):
    token_keycloak = credentials.credentials
    user_info = await verify_token_with_keycloak(token_keycloak)
    roles = extract_roles_from_jwt(token_keycloak)

    email = user_info.get("email") or user_info.get("preferred_username")
    first_name = user_info.get("given_name", "User")
    last_name = user_info.get("family_name", "Keycloak")

    # 1. Deteksi Role Admin Toko (tidak didaftarkan sebagai pembeli di Magento/SQLite)
    if "admin" in roles:
        return {
            "status": "ADMIN_AUTHENTICATED",
            "role": "admin",
            "email": email,
            "message": "Selamat datang di Dasbor Admin Toko (Manajemen Produk Magento)."
        }

    # 2. Deteksi Role Tim Marketing (tidak didaftarkan sebagai pembeli di Magento/SQLite)
    if "marketing" in roles:
        return {
            "status": "MARKETING_AUTHENTICATED",
            "role": "marketing",
            "email": email,
            "message": "Selamat datang di Dasbor Tim Marketing (Omnichannel Broadcast)."
        }

    # 3. Pelanggan Biasa: wajib memiliki email untuk sinkronisasi Magento & SQLite
    if not email:
        raise HTTPException(status_code=400, detail="Email tidak ditemukan dari Keycloak")

    # Proses penautan Telegram jika login membawa One-Time Pairing Token (?tg_token=...)
    linked_chat_id = None
    telegram_link_note = None
    if payload and payload.tg_token:
        linked_chat_id, link_err = consume_linking_token(payload.tg_token)
        if link_err:
            telegram_link_note = link_err

    conn = sqlite3.connect(DB_NAME)
    cursor = conn.cursor()
    cursor.execute("SELECT chat_id, is_subscribed FROM telegram_subscribers WHERE email = ?", (email,))
    row = cursor.fetchone()

    if row is None:
        if linked_chat_id:
            cursor.execute(
                "INSERT INTO telegram_subscribers (email, chat_id, is_subscribed) VALUES (?, ?, 1)",
                (email, linked_chat_id)
            )
            current_chat_id = linked_chat_id
            is_subscribed = 1
        else:
            # Login langsung tanpa bot -> chat_id kosong, belum subscribe
            cursor.execute(
                "INSERT INTO telegram_subscribers (email, chat_id, is_subscribed) VALUES (?, NULL, 0)",
                (email,)
            )
            current_chat_id = None
            is_subscribed = 0
        conn.commit()
    else:
        current_chat_id, is_subscribed = row[0], row[1]
        if linked_chat_id:
            cursor.execute(
                "UPDATE telegram_subscribers SET chat_id = ?, is_subscribed = 1 WHERE email = ?",
                (linked_chat_id, email)
            )
            conn.commit()
            current_chat_id = linked_chat_id
            is_subscribed = 1
    conn.close()

    # Kirim notifikasi balik ke Telegram jika penautan baru saja berhasil
    if linked_chat_id:
        telegram_link_note = f"Akun Telegram (Chat ID: {linked_chat_id}) berhasil ditautkan & promo aktif!"
        await send_telegram_html(
            linked_chat_id,
            f"🎉 <b>Penautan Berhasil!</b>\n\nAkun <code>{email}</code> kini terhubung dengan Telegram Anda dan aktif menerima promo toko."
        )

    # Seamless Registration ke REST API Magento (Token Swapping)
    headers = {
        "Authorization": f"Bearer {MAGENTO_INTEGRATION_TOKEN}",
        "Content-Type": "application/json"
    }

    async with httpx.AsyncClient(timeout=90.0) as client:
        search_url = (
            f"{MAGENTO_BASE_URL}/customers/search?"
            f"searchCriteria[filter_groups][0][filters][0][field]=email&"
            f"searchCriteria[filter_groups][0][filters][0][value]={quote(email)}&"
            f"searchCriteria[filter_groups][0][filters][0][condition_type]=eq"
        )
        try:
            check_response = await client.get(search_url, headers=headers)
            check_response.raise_for_status()
            search_result = check_response.json()

            if search_result.get("total_count", 0) > 0:
                account_status = "EXISTING_USER"
                msg = "Pelanggan terdaftar di Magento."
            else:
                new_customer_payload = {
                    "customer": {"email": email, "firstname": first_name, "lastname": last_name}
                }
                create_response = await client.post(
                    f"{MAGENTO_BASE_URL}/customers", headers=headers, json=new_customer_payload
                )
                create_response.raise_for_status()
                account_status = "NEW_USER_CREATED"
                msg = "Pelanggan baru otomatis didaftarkan ke Magento."

            return {
                "status": account_status,
                "role": "customer",
                "email": email,
                "message": msg,
                "has_telegram": bool(current_chat_id),
                "chat_id": current_chat_id,
                "is_subscribed": is_subscribed,
                "telegram_link_note": telegram_link_note
            }
        except httpx.HTTPStatusError as e:
            raise HTTPException(status_code=e.response.status_code, detail=f"Error Magento: {e.response.text}")


# ==========================================
# 5. ENDPOINT KATALOG & CRUD PRODUK MAGENTO
# ==========================================
class ProductCreatePayload(BaseModel):
    sku: str = Field(..., min_length=2, description="Kode unik SKU produk")
    name: str = Field(..., min_length=2, description="Nama produk")
    price: float = Field(..., ge=0, description="Harga produk")
    qty: int = Field(default=10, ge=0, description="Jumlah stok awal")


class ProductUpdatePayload(BaseModel):
    name: Optional[str] = Field(default=None, min_length=2)
    price: Optional[float] = Field(default=None, ge=0)
    qty: Optional[int] = Field(default=None, ge=0)


@app.get("/api/v1/products")
async def get_products(magento_token: str = Depends(verify_jwt_and_swap_token)):
    """Menarik daftar katalog produk Magento (BFF Pattern) terurut terbaru."""
    headers = {
        "Authorization": f"Bearer {magento_token}",
        "Content-Type": "application/json"
    }
    query = (
        f"{MAGENTO_BASE_URL}/products?"
        f"searchCriteria[pageSize]=50&"
        f"searchCriteria[sortOrders][0][field]=entity_id&"
        f"searchCriteria[sortOrders][0][direction]=DESC"
    )
    async with httpx.AsyncClient(timeout=60.0) as client:
        try:
            response = await client.get(query, headers=headers)
            response.raise_for_status()
            raw_data = response.json()
            clean_products = []

            MEDIA_BASE_URL = f"{MAGENTO_BASE_URL.replace('/rest/V1', '')}/media/catalog/product"
            STORE_FRONT_URL = MAGENTO_BASE_URL.replace('/rest/V1', '')

            for item in raw_data.get("items", []):
                sku = item.get("sku")
                name = item.get("name")
                price = item.get("price")
                product_status = item.get("status", 1)
                image_path = ""
                url_key = ""

                for attr in item.get("custom_attributes", []):
                    if attr.get("attribute_code") == "image":
                        image_path = attr.get("value")
                    elif attr.get("attribute_code") == "url_key":
                        url_key = attr.get("value")

                full_image_url = f"{MEDIA_BASE_URL}{image_path}" if image_path else None
                full_product_link = f"{STORE_FRONT_URL}/{url_key}.html" if url_key else None

                clean_products.append({
                    "id": item.get("id"),
                    "sku": sku,
                    "name": name,
                    "price": price,
                    "status": product_status,
                    "image_url": full_image_url,
                    "product_link": full_product_link
                })

            return {"status": "SUCCESS", "data": clean_products}
        except httpx.HTTPStatusError as e:
            raise HTTPException(status_code=e.response.status_code, detail="Magento menolak permintaan Gateway.")


@app.post("/api/v1/products", status_code=status.HTTP_201_CREATED)
async def create_product(
    product: ProductCreatePayload,
    admin_info: dict = Depends(verify_admin_role)
):
    """[RBAC: Admin Toko] Menambahkan Simple Product baru langsung ke Magento via Token Swapping."""
    headers = {
        "Authorization": f"Bearer {MAGENTO_INTEGRATION_TOKEN}",
        "Content-Type": "application/json"
    }
    magento_payload = {
        "product": {
            "sku": product.sku.strip(),
            "name": product.name.strip(),
            "attribute_set_id": 4,
            "price": product.price,
            "status": 1,
            "visibility": 4,
            "type_id": "simple",
            "weight": 1,
            "extension_attributes": {
                "website_ids": [1],
                "stock_item": {
                    "qty": product.qty,
                    "is_in_stock": product.qty > 0
                }
            }
        }
    }

    async with httpx.AsyncClient(timeout=60.0) as client:
        try:
            resp = await client.post(f"{MAGENTO_BASE_URL}/products", headers=headers, json=magento_payload)
            resp.raise_for_status()
            created = resp.json()
            return {
                "status": "SUCCESS",
                "message": f"Produk '{created.get('name')}' (SKU: {created.get('sku')}) berhasil ditambahkan ke Magento!",
                "data": {
                    "id": created.get("id"),
                    "sku": created.get("sku"),
                    "name": created.get("name"),
                    "price": created.get("price")
                }
            }
        except httpx.HTTPStatusError as e:
            raise HTTPException(status_code=e.response.status_code, detail=f"Gagal tambah produk di Magento: {e.response.text}")


@app.put("/api/v1/products/{sku}")
async def update_product(
    sku: str,
    product: ProductUpdatePayload,
    admin_info: dict = Depends(verify_admin_role)
):
    """[RBAC: Admin Toko] Mengubah nama, harga, atau stok produk di Magento."""
    update_fields = {}
    if product.name is not None:
        update_fields["name"] = product.name.strip()
    if product.price is not None:
        update_fields["price"] = product.price
    if product.qty is not None:
        update_fields["extension_attributes"] = {
            "stock_item": {
                "qty": product.qty,
                "is_in_stock": product.qty > 0
            }
        }

    if not update_fields:
        raise HTTPException(status_code=400, detail="Minimal satu kolom (name, price, atau qty) harus diisi.")

    headers = {
        "Authorization": f"Bearer {MAGENTO_INTEGRATION_TOKEN}",
        "Content-Type": "application/json"
    }
    encoded_sku = quote(sku.strip(), safe="")

    async with httpx.AsyncClient(timeout=60.0) as client:
        try:
            resp = await client.put(
                f"{MAGENTO_BASE_URL}/products/{encoded_sku}",
                headers=headers,
                json={"product": update_fields}
            )
            resp.raise_for_status()
            updated = resp.json()
            return {
                "status": "SUCCESS",
                "message": f"Produk SKU '{sku}' berhasil diperbarui di Magento!",
                "data": {
                    "id": updated.get("id"),
                    "sku": updated.get("sku"),
                    "name": updated.get("name"),
                    "price": updated.get("price")
                }
            }
        except httpx.HTTPStatusError as e:
            raise HTTPException(status_code=e.response.status_code, detail=f"Gagal memperbarui produk di Magento: {e.response.text}")


@app.delete("/api/v1/products/{sku}")
async def delete_product(
    sku: str,
    admin_info: dict = Depends(verify_admin_role)
):
    """[RBAC: Admin Toko] Menghapus produk secara permanen melalui REST API resmi Magento."""
    headers = {
        "Authorization": f"Bearer {MAGENTO_INTEGRATION_TOKEN}",
        "Content-Type": "application/json"
    }
    encoded_sku = quote(sku.strip(), safe="")

    async with httpx.AsyncClient(timeout=60.0) as client:
        try:
            resp = await client.delete(f"{MAGENTO_BASE_URL}/products/{encoded_sku}", headers=headers)
            resp.raise_for_status()
            return {
                "status": "SUCCESS",
                "message": f"Produk dengan SKU '{sku}' berhasil dihapus dari basis data Magento."
            }
        except httpx.HTTPStatusError as e:
            raise HTTPException(status_code=e.response.status_code, detail=f"Gagal menghapus produk di Magento: {e.response.text}")


# ==========================================
# 6. ENDPOINT PENAUTAN & LANGGANAN PELANGGAN
# ==========================================
class LinkTelegramPayload(BaseModel):
    tg_token: str = Field(..., min_length=4, description="Kode tautan singkat dari Bot Telegram (contoh: TG-8F3A9C)")


@app.post("/api/v1/marketing/link-telegram")
async def link_telegram_account(
    payload: LinkTelegramPayload,
    credentials: HTTPAuthorizationCredentials = Depends(security)
):
    """Menautkan Chat ID Telegram ke akun pelanggan yang sedang login menggunakan One-Time Token."""
    token_keycloak = credentials.credentials
    user_info = await verify_token_with_keycloak(token_keycloak)
    email = user_info.get("email")
    if not email:
        raise HTTPException(status_code=400, detail="Email pelanggan tidak ditemukan.")

    chat_id, err_msg = consume_linking_token(payload.tg_token)
    if err_msg:
        raise HTTPException(status_code=400, detail=err_msg)

    conn = sqlite3.connect(DB_NAME)
    cursor = conn.cursor()
    cursor.execute("SELECT email FROM telegram_subscribers WHERE email = ?", (email,))
    if cursor.fetchone() is None:
        cursor.execute(
            "INSERT INTO telegram_subscribers (email, chat_id, is_subscribed) VALUES (?, ?, 1)",
            (email, chat_id)
        )
    else:
        cursor.execute(
            "UPDATE telegram_subscribers SET chat_id = ?, is_subscribed = 1 WHERE email = ?",
            (chat_id, email)
        )
    conn.commit()
    conn.close()

    await send_telegram_html(
        chat_id,
        f"🎉 <b>Penautan Berhasil!</b>\n\nAkun <code>{email}</code> kini terhubung dengan Telegram Anda (Chat ID: <code>{chat_id}</code>) dan aktif berlangganan promo."
    )

    return {
        "status": "SUCCESS",
        "message": f"Telegram (Chat ID: {chat_id}) berhasil ditautkan dan langganan promo aktif!",
        "chat_id": chat_id,
        "is_subscribed": 1
    }


@app.post("/api/v1/marketing/subscribe")
async def subscribe_promo(credentials: HTTPAuthorizationCredentials = Depends(security)):
    token_keycloak = credentials.credentials
    user_info = await verify_token_with_keycloak(token_keycloak)
    email = user_info.get("email")

    conn = sqlite3.connect(DB_NAME)
    cursor = conn.cursor()
    cursor.execute("SELECT chat_id FROM telegram_subscribers WHERE email = ?", (email,))
    row = cursor.fetchone()

    if row is None:
        conn.close()
        raise HTTPException(status_code=404, detail="Data pelanggan tidak ditemukan.")
    if not row[0]:
        conn.close()
        raise HTTPException(
            status_code=400,
            detail="Akun Telegram belum ditautkan! Silakan tekan /start di Bot Telegram terlebih dahulu."
        )

    cursor.execute("UPDATE telegram_subscribers SET is_subscribed = 1 WHERE email = ?", (email,))
    conn.commit()
    conn.close()

    return {"status": "SUCCESS", "message": "Anda telah mengaktifkan kembali promo Telegram!"}


@app.delete("/api/v1/marketing/subscribe")
async def unsubscribe_promo(credentials: HTTPAuthorizationCredentials = Depends(security)):
    token_keycloak = credentials.credentials
    user_info = await verify_token_with_keycloak(token_keycloak)
    email = user_info.get("email")

    conn = sqlite3.connect(DB_NAME)
    cursor = conn.cursor()
    cursor.execute("UPDATE telegram_subscribers SET is_subscribed = 0 WHERE email = ?", (email,))
    conn.commit()
    row_count = cursor.rowcount
    conn.close()

    if row_count == 0:
        raise HTTPException(status_code=404, detail="Data pelanggan tidak ditemukan.")

    return {"status": "SUCCESS", "message": "Anda telah sukses berhenti berlangganan promo Telegram."}


# ==========================================
# 7. ENDPOINT BROADCAST & RIWAYAT (RBAC MARKETING)
# ==========================================
class PromoMessage(BaseModel):
    sku: str
    discount: str
    message: str


@app.post("/api/v1/marketing/broadcast")
async def broadcast_promo(
    promo: PromoMessage,
    marketing_info: dict = Depends(verify_marketing_role)
):
    """[RBAC: Tim Marketing] Mengirim promo ke seluruh pelanggan aktif dengan Chat ID unik masing-masing."""
    sender_email = marketing_info.get("email") or marketing_info.get("preferred_username", "marketing")
    headers = {"Authorization": f"Bearer {MAGENTO_INTEGRATION_TOKEN}", "Content-Type": "application/json"}
    encoded_sku = quote(promo.sku.strip(), safe="")
    product_api_url = f"{MAGENTO_BASE_URL}/products/{encoded_sku}"

    async with httpx.AsyncClient(timeout=30.0) as client:
        try:
            magento_resp = await client.get(product_api_url, headers=headers)
            magento_resp.raise_for_status()
            product_data = magento_resp.json()
            product_name = product_data.get("name", promo.sku)
            product_link = f"{FRONTEND_BASE_URL}?sku={encoded_sku}"
        except httpx.HTTPStatusError:
            raise HTTPException(status_code=404, detail=f"Produk dengan SKU {promo.sku} tidak ditemukan.")

    text_message = (
        f"🎉 *PROMO SPESIAL UNTUKMU!* 🎉\n\n"
        f"🛍️ *Produk:* [{product_name}]({product_link})\n"
        f"💸 *Diskon:* {promo.discount}\n\n"
        f"💬 {promo.message}\n\n"
        f"Yuk, klik nama produk di atas untuk belanja!"
    )

    conn = sqlite3.connect(DB_NAME)
    cursor = conn.cursor()
    cursor.execute("""
        SELECT DISTINCT chat_id
        FROM telegram_subscribers
        WHERE is_subscribed = 1 AND chat_id IS NOT NULL AND TRIM(chat_id) != ''
    """)
    subscribers = cursor.fetchall()
    timestamp_now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    # Kondisi 1: Gagal karena 0 penerima aktif yang tertaut Telegram
    if not subscribers:
        status_note = "GAGAL: Tidak ada pelanggan berlangganan aktif yang menautkan Telegram (0 subscriber)."
        cursor.execute("""
            INSERT INTO broadcast_history (timestamp, admin_email, sku, product_name, discount, message, recipient_count, status_note)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """, (timestamp_now, sender_email, promo.sku, product_name, promo.discount, promo.message, 0, status_note))
        conn.commit()
        conn.close()
        return {
            "status": "FAILED",
            "message": f"Broadcast dibatalkan: {status_note}"
        }

    # Kondisi 2 & 3: Kirim ke masing-masing Chat ID pelanggan aktif
    telegram_api_url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    success_count = 0
    fail_count = 0
    error_reasons = []

    async with httpx.AsyncClient(timeout=10.0) as tg_client:
        for sub in subscribers:
            payload = {"chat_id": sub[0], "text": text_message, "parse_mode": "Markdown"}
            try:
                resp = await tg_client.post(telegram_api_url, json=payload)
                if resp.status_code == 200:
                    success_count += 1
                else:
                    fail_count += 1
                    try:
                        err_desc = resp.json().get("description", f"HTTP {resp.status_code}")
                    except Exception:
                        err_desc = f"Telegram Error HTTP {resp.status_code}"
                    if err_desc not in error_reasons:
                        error_reasons.append(err_desc)
            except Exception:
                fail_count += 1
                net_err = "Koneksi ke server Telegram terputus (Timeout)"
                if net_err not in error_reasons:
                    error_reasons.append(net_err)

    if success_count > 0 and fail_count == 0:
        overall_status = "SUCCESS"
        status_note = "BERHASIL: Terkirim ke seluruh pelanggan aktif."
        resp_msg = f"Promo produk '{product_name}' berhasil dikirim ke {success_count} pelanggan aktif dan dicatat ke riwayat!"
    elif success_count > 0 and fail_count > 0:
        overall_status = "PARTIAL"
        reason_str = "; ".join(error_reasons)
        status_note = f"PARSIAL ({fail_count} gagal): {reason_str}"
        resp_msg = f"Promo terkirim sebagian ({success_count} sukses, {fail_count} gagal: {reason_str})."
    else:
        overall_status = "FAILED"
        reason_str = "; ".join(error_reasons) if error_reasons else "Gagal menghubungi API Telegram"
        status_note = f"GAGAL: {reason_str}"
        resp_msg = f"Broadcast gagal dikirim ({reason_str}). Alasan kegagalan telah dicatat ke riwayat."

    cursor.execute("""
        INSERT INTO broadcast_history (timestamp, admin_email, sku, product_name, discount, message, recipient_count, status_note)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
    """, (timestamp_now, sender_email, promo.sku, product_name, promo.discount, promo.message, success_count, status_note))
    conn.commit()
    conn.close()

    return {
        "status": overall_status,
        "message": resp_msg,
        "status_note": status_note
    }


@app.get("/api/v1/marketing/broadcast")
async def get_broadcast_history(marketing_info: dict = Depends(verify_marketing_role)):
    """[RBAC: Tim Marketing] Mengambil riwayat eksekusi broadcast terbaru."""
    conn = sqlite3.connect(DB_NAME)
    cursor = conn.cursor()
    cursor.execute("""
        SELECT id, timestamp, admin_email, sku, product_name, discount, message, recipient_count, status_note
        FROM broadcast_history
        ORDER BY id DESC
    """)
    rows = cursor.fetchall()
    conn.close()

    history_list = []
    for r in rows:
        history_list.append({
            "id": r[0],
            "timestamp": r[1],
            "sender_email": r[2],
            "admin_email": r[2],
            "sku": r[3],
            "product_name": r[4],
            "discount": r[5],
            "message": r[6],
            "recipient_count": r[7],
            "status_note": r[8] or "BERHASIL: Terkirim ke pelanggan aktif."
        })

    return {"status": "SUCCESS", "data": history_list}