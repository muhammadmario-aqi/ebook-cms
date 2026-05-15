#!/usr/bin/env python3
"""
Race Condition Tester — Book Borrow Endpoint
=============================================
Mengirim N request concurrent ke endpoint borrow,
lalu menganalisis apakah ada race condition:
  1. Apakah 1 book_item dipinjam lebih dari 1 user?
  2. Apakah jumlah sukses melebihi stok tersedia?
  3. Apakah Cache::lock benar-benar mencegah double borrow?

Usage:
    pip install aiohttp
    python race_condition_tester.py
"""

import asyncio
import aiohttp
import json
import time
from collections import Counter, defaultdict
from datetime import datetime

# ══════════════════════════════════════════════
#  ✏️  KONFIGURASI — EDIT SESUAI PROJECT KAMU
# ══════════════════════════════════════════════

BASE_URL = "http://localhost:8000"

# Endpoint borrow
BORROW_URL = f"{BASE_URL}/api/loans/borrow"

# Endpoint untuk cek hasil (opsional, bisa dikosongkan "")
CHECK_LOANS_URL = f"{BASE_URL}/api/loans"

# book_id yang mau dites — pilih buku dengan stok terbatas (misal 1-3 copy)
BOOK_ID = 1

# Jumlah concurrent request per skenario
CONCURRENT_USERS = 10

# loan_days
LOAN_DAYS = 7

# Akun-akun test (harus sudah terdaftar di DB)
# Format: [{"email": ..., "password": ..., "access_token": None}]
# Token akan diisi otomatis saat login
TEST_ACCOUNTS = [
    {"email": f"admin{i}@example.com", "password": "password", "access_token": None}
    for i in range(1, CONCURRENT_USERS + 1)
]

# Endpoint login
LOGIN_URL = f"{BASE_URL}/api/login"

# ══════════════════════════════════════════════
#  LOGIN — Ambil token semua akun test
# ══════════════════════════════════════════════

async def login_user(session: aiohttp.ClientSession, account: dict) -> bool:
    try:
        async with session.post(
            LOGIN_URL,
            json={"email": account["email"], "password": account["password"]},
            headers={"Accept": "application/json"},
        ) as resp:
            data = await resp.json()
            # Sesuaikan key token dengan response login Laravel kamu
            token = data.get("access_token") or data.get("data", {}).get("access_token") or data.get("access_token")
            if token:
                account["access_token"] = token
                return True
            else:
                print(f"  ⚠️  Login gagal untuk {account['email']}: {data}")
                return False
    except Exception as e:
        print(f"  ❌ Error login {account['email']}: {e}")
        return False


async def login_all(accounts: list) -> list:
    print(f"\n{'='*55}")
    print("🔐 LOGIN — Mengambil token semua akun test...")
    print(f"{'='*55}")

    async with aiohttp.ClientSession() as session:
        tasks = [login_user(session, acc) for acc in accounts]
        results = await asyncio.gather(*tasks)

    success = [acc for acc, ok in zip(accounts, results) if ok]
    print(f"  ✅ Berhasil login: {len(success)}/{len(accounts)} akun")
    return success


# ══════════════════════════════════════════════
#  BORROW — Kirim request concurrent
# ══════════════════════════════════════════════

async def send_borrow(
    session: aiohttp.ClientSession,
    account: dict,
    book_id: int,
    loan_days: int,
    idx: int,
) -> dict:
    start = time.monotonic()
    result = {
        "user_idx": idx,
        "email": account["email"],
        "status_code": None,
        "success": False,
        "message": None,
        "book_item_id": None,
        "loan_id": None,
        "elapsed": None,
        "error": None,
    }

    try:
        async with session.post(
            BORROW_URL,
            json={"book_id": book_id, "loan_days": loan_days},
            headers={
                "Accept": "application/json",
                "Content-Type": "application/json",
                "Authorization": f"Bearer {account['access_token']}",
            },
            timeout=aiohttp.ClientTimeout(total=30),
        ) as resp:
            result["status_code"] = resp.status
            data = await resp.json()

            # Sesuaikan parsing response dengan struktur LoanResource kamu
            result["success"] = data.get("success", False) or resp.status in [200, 201]
            result["message"] = data.get("message", "")

            # Ambil book_item_id dan loan_id dari response
            loan_data = data.get("data", data)
            result["book_item_id"] = (
                loan_data.get("book_item_id")
                or loan_data.get("data", {}).get("book_item_id")
            )
            result["loan_id"] = (
                loan_data.get("id")
                or loan_data.get("data", {}).get("id")
            )

    except asyncio.TimeoutError:
        result["error"] = "TIMEOUT"
    except Exception as e:
        result["error"] = str(e)

    result["elapsed"] = round(time.monotonic() - start, 3)
    return result


async def run_concurrent_borrow(accounts: list, book_id: int, loan_days: int) -> list:
    print(f"\n{'='*55}")
    print(f"🚀 CONCURRENT BORROW — {len(accounts)} request sekaligus")
    print(f"   book_id={book_id}, loan_days={loan_days}")
    print(f"{'='*55}")

    async with aiohttp.ClientSession() as session:
        tasks = [
            send_borrow(session, acc, book_id, loan_days, i + 1)
            for i, acc in enumerate(accounts)
        ]
        # gather semua task BERSAMAAN — ini yang trigger race condition
        results = await asyncio.gather(*tasks)

    return results


# ══════════════════════════════════════════════
#  ANALISIS HASIL
# ══════════════════════════════════════════════

def analyze_results(results: list, label: str = ""):
    print(f"\n{'='*55}")
    print(f"📊 ANALISIS HASIL {label}")
    print(f"{'='*55}")

    total       = len(results)
    successes   = [r for r in results if r["success"]]
    failures    = [r for r in results if not r["success"]]
    errors      = [r for r in results if r["error"]]

    print(f"\n📈 Ringkasan:")
    print(f"   Total request  : {total}")
    print(f"   ✅ Sukses       : {len(successes)}")
    print(f"   ❌ Gagal        : {len(failures)}")
    print(f"   💥 Error        : {len(errors)}")

    # Status code distribution
    status_counts = Counter(r["status_code"] for r in results)
    print(f"\n📋 Status Code:")
    for code, count in sorted(status_counts.items()):
        print(f"   HTTP {code}: {count}x")

    # Pesan error/gagal
    msg_counts = Counter(r["message"] for r in failures if r["message"])
    if msg_counts:
        print(f"\n💬 Pesan Kegagalan:")
        for msg, count in msg_counts.most_common():
            print(f"   [{count}x] {msg}")

    # ── DETEKSI RACE CONDITION ──
    print(f"\n{'─'*55}")
    print(f"🔍 DETEKSI RACE CONDITION")
    print(f"{'─'*55}")

    race_detected = False

    # 1. Cek apakah 1 book_item dipinjam lebih dari sekali
    book_item_ids = [r["book_item_id"] for r in successes if r["book_item_id"]]
    if book_item_ids:
        item_counter = Counter(book_item_ids)
        duplicates = {k: v for k, v in item_counter.items() if v > 1}

        if duplicates:
            race_detected = True
            print(f"\n  🚨 RACE CONDITION TERDETEKSI!")
            print(f"     BookItem yang dipinjam lebih dari sekali:")
            for item_id, count in duplicates.items():
                borrowers = [r["email"] for r in successes if r["book_item_id"] == item_id]
                print(f"     - book_item_id={item_id} dipinjam {count}x oleh: {borrowers}")
        else:
            print(f"\n  ✅ Tidak ada book_item yang dipinjam lebih dari sekali")

    # 2. Cek loan_id duplikat
    loan_ids = [r["loan_id"] for r in successes if r["loan_id"]]
    if loan_ids:
        loan_counter = Counter(loan_ids)
        dup_loans = {k: v for k, v in loan_counter.items() if v > 1}
        if dup_loans:
            race_detected = True
            print(f"\n  🚨 Loan ID duplikat ditemukan: {dup_loans}")
        else:
            print(f"  ✅ Tidak ada loan_id duplikat")

    # 3. Kesimpulan
    print(f"\n{'─'*55}")
    if race_detected:
        print(f"  ⚠️  KESIMPULAN: Race condition TERJADI!")
        print(f"     Cache::lock TIDAK efektif mencegah double borrow.")
    elif len(successes) == 0:
        print(f"  ℹ️  KESIMPULAN: Semua request ditolak (mungkin stok habis atau lock bekerja)")
    elif len(successes) == 1:
        print(f"  ✅ KESIMPULAN: Hanya 1 request sukses — lock bekerja dengan baik!")
    else:
        print(f"  ✅ KESIMPULAN: {len(successes)} request sukses — pastikan sesuai jumlah stok buku.")
    print(f"{'─'*55}")

    # Detail per request
    print(f"\n📝 Detail Per Request:")
    print(f"  {'#':<4} {'Email':<30} {'Status':<8} {'Sukses':<8} {'BookItemID':<12} {'Waktu':<8} {'Pesan'}")
    print(f"  {'-'*90}")
    for r in results:
        sukses = "✅" if r["success"] else "❌"
        item   = str(r["book_item_id"]) if r["book_item_id"] else "-"
        pesan  = r["error"] or r["message"] or "-"
        print(
            f"  {r['user_idx']:<4} {r['email']:<30} "
            f"{str(r['status_code']):<8} {sukses:<8} {item:<12} "
            f"{str(r['elapsed'])+'s':<8} {pesan[:40]}"
        )

    return race_detected


# ══════════════════════════════════════════════
#  SKENARIO TEST
# ══════════════════════════════════════════════

async def scenario_same_book_many_users(accounts: list):
    """
    Skenario 1: Banyak user meminjam buku yang SAMA secara bersamaan.
    Jika stok = 1, hanya 1 yang boleh sukses.
    """
    print(f"\n{'#'*55}")
    print(f"# SKENARIO 1: {len(accounts)} user meminjam book_id={BOOK_ID} bersamaan")
    print(f"{'#'*55}")
    results = await run_concurrent_borrow(accounts, BOOK_ID, LOAN_DAYS)
    return analyze_results(results, label="SKENARIO 1")


async def scenario_same_user_double_borrow(account: dict):
    """
    Skenario 2: 1 user mengirim borrow request SAMA berkali-kali bersamaan.
    Tidak boleh ada duplikat loan untuk buku yang sama.
    """
    print(f"\n{'#'*55}")
    print(f"# SKENARIO 2: 1 user meminjam book_id={BOOK_ID} sebanyak {CONCURRENT_USERS}x bersamaan")
    print(f"{'#'*55}")
    accounts_dup = [account] * CONCURRENT_USERS
    results = await run_concurrent_borrow(accounts_dup, BOOK_ID, LOAN_DAYS)
    return analyze_results(results, label="SKENARIO 2")


# ══════════════════════════════════════════════
#  MAIN
# ══════════════════════════════════════════════

async def main():
    print("=" * 55)
    print("  🔬 RACE CONDITION TESTER — Book Borrow Endpoint")
    print(f"  {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("=" * 55)

    # 1. Login semua akun
    logged_in = await login_all(TEST_ACCOUNTS)

    if not logged_in:
        print("\n❌ Tidak ada akun yang berhasil login. Pastikan:")
        print("   - Server Laravel berjalan di", BASE_URL)
        print("   - Akun test sudah dibuat di DB")
        print("   - LOGIN_URL sudah benar")
        return

    # 2. Jalankan skenario
    race1 = await scenario_same_book_many_users(logged_in)

    print("\n⏳ Jeda 3 detik sebelum skenario berikutnya...\n")
    await asyncio.sleep(3)

    race2 = await scenario_same_user_double_borrow(logged_in[0])

    # 3. Ringkasan akhir
    print(f"\n{'='*55}")
    print("🏁 RINGKASAN AKHIR")
    print(f"{'='*55}")
    print(f"  Skenario 1 (banyak user, 1 buku) : {'🚨 RACE CONDITION' if race1 else '✅ AMAN'}")
    print(f"  Skenario 2 (1 user, double send)  : {'🚨 RACE CONDITION' if race2 else '✅ AMAN'}")
    print(f"{'='*55}\n")


if __name__ == "__main__":
    asyncio.run(main())
