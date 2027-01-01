#!/usr/bin/env python3
# loadtest.py — تست بار پیشرفته async با شیب افزایش، چند مسیر، آمار کامل
# نصب: pip install aiohttp
import asyncio, aiohttp, time, statistics, json, os, sys

# ================= تنظیمات (متغیر محیطی override میکند) =================
TARGET    = os.getenv("TARGET",    "https://ashartazeroday.com")
PATHS     = json.loads(os.getenv("PATHS", '["/", "/api/v1/users/search?q=test"]'))
RAMP_START = int(os.getenv("RAMP_START",  "100000"))    # RPS شروع
RAMP_END   = int(os.getenv("RAMP_END",    "5000000000000"))   # RPS نهایی
RAMP_STEP  = int(os.getenv("RAMP_STEP",   "50000"))    # پلهٔ افزایش
STEP_TIME  = int(os.getenv("STEP_TIME",   "1"))    # ثانیه در هر پله
TIMEOUT    = int(os.getenv("TIMEOUT",     "10000"))
MAX_OPEN   = int(os.getenv("MAX_OPEN",    "10000000000000000000"))  # سقف اتصال همزمان
METHOD    = os.getenv("METHOD", "GET")
BODY      = json.loads(os.getenv("BODY", "null"))    # برای POST
HEADERS   = json.loads(os.getenv("HEADERS", '{"User-Agent":"loadtest"}'))
STOP_ON_FAIL = os.getenv("STOP_ON_FAIL", "1") == "1"  # توقف بعد از نقطهٔ شکست
# =========================================================

latencies, codes = [], {}
errors = 0
lock = asyncio.Lock()

async def worker(session, sem, path, stop_at):
    global errors
    while time.time() < stop_at:
        async with sem:
            if time.time() >= stop_at: break
            t0 = time.perf_counter()
            try:
                async with session.request(METHOD, TARGET + path, json=BODY) as r:
                    await r.read()
                    dt = (time.perf_counter() - t0) * 1000
                    async with lock:
                        latencies.append(dt)
                        codes[r.status] = codes.get(r.status, 0) + 1
            except Exception:
                async with lock:
                    errors += 1

async def run_step(rps, path):
    global latencies, codes, errors
    sem = asyncio.Semaphore(MAX_OPEN)
    stop_at = time.time() + STEP_TIME
    interval = 1.0 / rps
    timeout = aiohttp.ClientTimeout(total=TIMEOUT)
    async with aiohttp.ClientSession(timeout=timeout, headers=HEADERS) as s:
        tasks = []
        next_t = time.time()
        while time.time() < stop_at:
            tasks.append(asyncio.create_task(worker(s, sem, path, stop_at)))
            next_t += interval
            await asyncio.sleep(max(0, next_t - time.time()))
        await asyncio.gather(*tasks)

def percentile(sorted_list, p):
    return sorted_list[min(int(len(sorted_list) * p), len(sorted_list) - 1)]

def run_path(path):
    print(f"\n{'='*60}\n  مسیر: {path}\n{'='*60}")
    print(f"{'هدف RPS':>10} | {'واقعی':>8} | {'avg':>8} {'p50':>8} {'p95':>8} {'p99':>8} | خطا | کدها")
    for rps in range(RAMP_START, RAMP_END + 1, RAMP_STEP):
        latencies.clear(); codes.clear()
        t0 = time.time()
        asyncio.run(run_step(rps, path))
        dur = max(time.time() - t0, 0.001)
        actual = len(latencies) / dur
        if latencies:
            lat = sorted(latencies)
            avg = statistics.mean(lat)
            print(f"{rps:>10} | {actual:>8.1f} | {avg:>7.0f} {percentile(lat,.5):>7.0f} "
                  f"{percentile(lat,.95):>7.0f} {percentile(lat,.99):>7.0f} | {errors:>4} | {codes}")
            # شرایط نقطهٔ شکست: خطا بالا یا بیش از ۳۰٪ پاسخ 5xx
            err_rate = errors / max(errors + len(latencies), 1)
            server_err = sum(v for k, v in codes.items() if k >= 500)
            if STOP_ON_FAIL and (err_rate > 0.3 or server_err > len(latencies) * 0.3):
                print(f"[!] نقطهٔ شکست در {rps} RPS — توقف این مسیر")
                break
        else:
            print(f"{rps:>10} | {'بدون پاسخ':>8} | خطا={errors} | {codes}")
            if STOP_ON_FAIL:
                print("[!] سرویس از پاسخ افتاد — توقف")
                break

if __name__ == "__main__":
    print(f"هدف: {TARGET}")
    print(f"شیب: {RAMP_START} → {RAMP_END} RPS، پلهٔ {RAMP_STEP}، {STEP_TIME}s در هر پله")
    print(f"سقف اتصال: {MAX_OPEN} | متد: {METHOD}")
    for p in PATHS:
        run_path(p)
    print("\nپایان تست.")
