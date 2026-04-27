# smart_ig_dashboard.py
import asyncio
import aiofiles
import json
import time
import random
import logging
import uvicorn
import numpy as np
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from datetime import datetime, timedelta
from pydantic import BaseModel, field_validator
from playwright.async_api import async_playwright, BrowserContext, Page, Response
from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from fastapi.middleware.cors import CORSMiddleware
import queue
import threading

# =========================================================
# 📦 CONFIGURATION
# =========================================================
CONFIG = {
    "max_posts_per_keyword": 100,
    "rotate_after_posts": 70,
    "health_threshold": 40,
    "cooldown_minutes": 30,
    "base_delay": 5.0,
    "max_delay": 15.0,
    "six_months_ago": int((datetime.now() - timedelta(days=180)).timestamp()),
    "data_dir": "ig_local_data",
    "session_dir": "ig_sessions",
    "headless": True,
    "user_agents": [
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36",
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/127.0.0.0 Safari/537.36"
    ]
}

# रियल-टाइम लॉग क्यू
log_queue = queue.Queue()
class WebSocketLogHandler(logging.Handler):
    def emit(self, record):
        log_queue.put(self.format(record))

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)-7s | %(message)s")
logger = logging.getLogger("IGDashboard")
ws_handler = WebSocketLogHandler()
ws_handler.setFormatter(logging.Formatter("%(asctime)s | %(levelname)-7s | %(message)s"))
logger.addHandler(ws_handler)

# =========================================================
# 🧠 ACCOUNT & SCRAPER LOGIC (FIXED)
# =========================================================
class AccountState:
    def __init__(self, username: str, password: str):
        self.username = username
        self.password = password
        self.health = 100.0
        self.used_count = 0
        self.fail_count = 0
        self.last_used = 0.0
        self.cooldown_until = 0.0

class AccountManager:
    def __init__(self, accounts: List[Dict[str, str]]):
        self.accounts = [AccountState(a["username"], a["password"]) for a in accounts]
        self.history: List[str] = []

    def get_next(self) -> Optional[AccountState]:
        now = time.time()
        last = self.history[-1] if self.history else None
        available = [a for a in self.accounts if a.cooldown_until <= now and a.used_count < CONFIG["rotate_after_posts"] and a.health > CONFIG["health_threshold"] and a.username != last]
        if not available: return None
        best = min(available, key=lambda a: (a.health, a.last_used))
        self.history.append(best.username)
        return best

    def record(self, acc: AccountState, success: bool):
        acc.last_used = time.time()
        if success: acc.used_count += 1; acc.health = min(100.0, acc.health + 3)
        else: acc.fail_count += 1; acc.health = max(0.0, acc.health - 12)
        if acc.health < CONFIG["health_threshold"]:
            acc.cooldown_until = time.time() + (CONFIG["cooldown_minutes"] * 60)
            logger.warning(f"🧊 {acc.username} cooled down for {CONFIG['cooldown_minutes']}m")

class PostModel(BaseModel):
    post_id: str; shortcode: str; caption: str = ""; username: str = ""
    taken_at: int; like_count: int = 0; comment_count: int = 0; media_type: str = "image"
    @field_validator("caption", mode="before")
    @classmethod
    def clean_cap(cls, v): return str(v or "").strip().replace("\n", " ")[:300]

class DataValidator:
    def __init__(self): self.seen = set()
    def validate(self, raw_list: List[Dict]) -> List[PostModel]:
        clean = []
        for r in raw_list:
            try:
                sc = r.get("shortcode")
                if not sc or sc in self.seen: continue
                p = PostModel(post_id=r.get("id",""), shortcode=sc, caption=r.get("edge_media_to_caption",{}).get("edges",[{}])[0].get("node",{}).get("text",""), username=r.get("owner",{}).get("username",""), taken_at=r.get("taken_at_timestamp", r.get("taken_at",0)), like_count=r.get("edge_liked_by",{}).get("count",0), comment_count=r.get("edge_media_to_comment",{}).get("count",0), media_type="video" if r.get("is_video") else ("carousel" if r.get("__typename")=="GraphSidecar" else "image"))
                if p.taken_at >= CONFIG["six_months_ago"]: clean.append(p); self.seen.add(sc)
            except: pass
        return clean

# =========================================================
# 🕷️ SCRAPER ENGINE
# =========================================================
class SmartIGScraper:
    def __init__(self, accounts: List[Dict[str, str]]):
        self.acc_mgr = AccountManager(accounts)
        self.validator = DataValidator()
        Path(CONFIG["data_dir"]).mkdir(exist_ok=True)
        Path(CONFIG["session_dir"]).mkdir(exist_ok=True)
        self.running = False

    async def _setup_context(self, acc: AccountState) -> Tuple[BrowserContext, Page]:
        pw = await async_playwright().start()
        ctx = await pw.chromium.launch_persistent_context(
            user_data_dir=str(Path(CONFIG["session_dir"]) / f"browser_{acc.username}"),
            headless=CONFIG["headless"],
            user_agent=random.choice(CONFIG["user_agents"]),
            viewport={"width": random.choice([1280,1366,1440]), "height": random.choice([720,800,900])},
            bypass_csp=True, ignore_default_args=["--enable-automation"],
            args=["--disable-blink-features=AutomationControlled"]
        )
        page = ctx.pages[0] if ctx.pages else await ctx.new_page()
        await page.add_init_script("""(() => { Object.defineProperty(navigator, 'webdriver', { get: () => undefined }); const o=HTMLCanvasElement.prototype.toDataURL; HTMLCanvasElement.prototype.toDataURL=function(t){const c=this.getContext('2d'); if(c){c.fillStyle=`rgba(${Math.random()*255|0},0,0,0.05)`; c.fillRect(0,0,2,2);} return o.call(this,t); }; })();""")
        await page.route("**/*.{png,jpg,jpeg,webp,svg,woff,woff2,ttf,css,map}", lambda r: r.abort())
        await page.route("**/tracking/**", lambda r: r.abort())
        await page.route("**/ads/**", lambda r: r.abort())
        return ctx, page

    async def _ensure_login(self, page: Page, acc: AccountState) -> bool:
        try:
            await page.goto("https://www.instagram.com/", wait_until="domcontentloaded", timeout=12000)
            if "login" not in page.url.lower(): return True
        except: pass
        logger.info(f"🔑 Logging in as {acc.username}...")
        await page.goto("https://www.instagram.com/accounts/login/")
        await page.wait_for_selector('input[name="username"]', timeout=10000)
        await page.fill('input[name="username"]', acc.username)
        await page.fill('input[name="password"]', acc.password)
        await page.click('button[type="submit"]')
        await asyncio.sleep(random.uniform(4, 8))
        try: await page.wait_for_url("**instagram.com/**", timeout=15000)
        except Exception as e: logger.error(f"🚫 Login/Challenge failed: {e}"); return False
        await page.context.storage_state(path=str(Path(CONFIG["session_dir"]) / f"session_{acc.username}.json"))
        return True

    async def run_keywords(self, keywords: List[str], max_posts: int = 100):
        self.running = True
        CONFIG["max_posts_per_keyword"] = max_posts
        for kw in keywords:
            if not self.running: break
            logger.info(f"🔍 Scraping: '{kw}'")
            collected = 0
            raw_buffer = []
            while collected < CONFIG["max_posts_per_keyword"] and self.running:
                acc = self.acc_mgr.get_next()
                if not acc:
                    logger.info("⏳ All accounts limited. Waiting...")
                    await asyncio.sleep(20); continue
                ctx, page = await self._setup_context(acc)
                try:
                    if not await self._ensure_login(page, acc):
                        self.acc_mgr.record(acc, False); continue
                    tag = kw.replace(" ", "")
                    await page.goto(f"https://www.instagram.com/explore/tags/{tag}/", wait_until="domcontentloaded", timeout=15000)
                    await asyncio.sleep(random.uniform(2,4))
                    
                    async def on_resp(res: Response):
                        if "/graphql" in res.url and res.status == 200:
                            try:
                                body = await res.json()
                                for p in ["data.hashtag.edge_hashtag_to_media.edges", "data.xdt_api__v1__feed__hashtag__media__connection.items"]:
                                    node = body
                                    for k in p.split("."): node = (node or {}).get(k)
                                    if isinstance(node, list):
                                        raw_buffer.extend([e.get("node", e) for e in node if isinstance(e, dict)])
                            except: pass
                    page.on("response", on_resp)
                    
                    while collected < CONFIG["max_posts_per_keyword"] and self.running:
                        await page.evaluate(f"window.scrollBy(0, {random.uniform(200,400)})")
                        await asyncio.sleep(random.uniform(3,6))
                        clean = self.validator.validate(raw_buffer)
                        if clean:
                            for p in clean:
                                fp = Path(CONFIG["data_dir"]) / f"{kw.replace(' ','_')}.jsonl"
                                async with aiofiles.open(fp, "a", encoding="utf-8") as f: await f.write(json.dumps(p.model_dump(), ensure_ascii=False)+"\n")
                                collected += 1
                            raw_buffer.clear()
                        self.acc_mgr.record(acc, True)
                    page.remove_listener("response", on_resp)
                except Exception as e: self.acc_mgr.record(acc, False); logger.error(f"❌ Error: {e}")
                finally:
                    try: await ctx.close()
                    except: pass
            logger.info(f"✅ '{kw}' finished. Posts: {collected}")
        self.running = False
        logger.info("🏁 All tasks completed.")

# =========================================================
# 🌐 FASTAPI + UI DASHBOARD
# =========================================================
app = FastAPI(title="InstaScraper SaaS Dashboard")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

scraper_task = None
scraper_instance = None
accounts_db = []
status = {"running": False, "posts": 0, "errors": 0, "active_accounts": 0}

@app.get("/", response_class=HTMLResponse)
async def dashboard():
    return """
<!DOCTYPE html>
<html lang="hi">
<head><meta charset="UTF-8"><title>InstaScraper SaaS Dashboard</title>
<script src="https://cdn.tailwindcss.com"></script>
<style>body{background:#0f172a;color:#e2e8f0;font-family:system-ui}.log-box{height:300px;overflow-y:auto;background:#1e293b;padding:10px;border-radius:8px;font-family:monospace;font-size:13px}.card{background:#1e293b;padding:15px;border-radius:10px;box-shadow:0 4px 6px rgba(0,0,0,0.3)}</style>
</head>
<body class="p-6">
  <div class="max-w-5xl mx-auto">
    <h1 class="text-2xl font-bold mb-6 text-blue-400">🚀 Instagram Keyword Scraper | SaaS Dashboard</h1>
    <div class="grid grid-cols-1 md:grid-cols-3 gap-4 mb-6">
      <div class="card"><h3 class="text-gray-400">Status</h3><p id="status" class="text-xl font-bold text-yellow-400">Idle</p></div>
      <div class="card"><h3 class="text-gray-400">Posts Scraped</h3><p id="posts" class="text-xl font-bold">0</p></div>
      <div class="card"><h3 class="text-gray-400">Active Accounts</h3><p id="accounts" class="text-xl font-bold">0</p></div>
    </div>
    <div class="grid grid-cols-1 md:grid-cols-2 gap-4 mb-6">
      <div class="card">
        <h3 class="mb-2 font-semibold">⚙️ Configuration</h3>
        <input id="accountsInput" class="w-full p-2 mb-2 bg-slate-800 border border-slate-700 rounded" placeholder='[{"username":"u1","password":"p1"}, {"username":"u2","password":"p2"}]' type="text">
        <input id="keywordsInput" class="w-full p-2 mb-2 bg-slate-800 border border-slate-700 rounded" placeholder="python, datascience, automation" type="text">
        <input id="maxPosts" class="w-full p-2 mb-4 bg-slate-800 border border-slate-700 rounded" placeholder="Max Posts per Keyword (100)" type="number" value="100">
        <div class="flex gap-2">
          <button id="startBtn" onclick="startScrape()" class="bg-blue-600 hover:bg-blue-700 text-white px-4 py-2 rounded w-full">▶ Start</button>
          <button id="stopBtn" onclick="stopScrape()" class="bg-red-600 hover:bg-red-700 text-white px-4 py-2 rounded w-full" disabled>⏹ Stop</button>
        </div>
      </div>
      <div class="card">
        <h3 class="mb-2 font-semibold">📊 Real-time Logs</h3>
        <div id="logs" class="log-box"></div>
      </div>
    </div>
  </div>
<script>
  let ws = new WebSocket("ws://"+location.host+"/ws/logs");
  ws.onmessage = e => { const d=document.getElementById("logs"); d.innerHTML += e.data + "<br>"; d.scrollTop = d.scrollHeight; };
  async function startScrape(){
    const acc = document.getElementById("accountsInput").value;
    const kw = document.getElementById("keywordsInput").value;
    const mp = document.getElementById("maxPosts").value;
    if(!acc||!kw) return alert("Please fill accounts & keywords");
    try{ await fetch("/api/start", {method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify({accounts:JSON.parse(acc), keywords:kw.split(","), max_posts:parseInt(mp)})}); }
    catch(e){ alert("Error: "+e); }
    document.getElementById("startBtn").disabled=true; document.getElementById("stopBtn").disabled=false; document.getElementById("status").innerText="Running"; document.getElementById("status").className="text-xl font-bold text-green-400";
  }
  async function stopScrape(){ await fetch("/api/stop", {method:"POST"}); document.getElementById("startBtn").disabled=false; document.getElementById("stopBtn").disabled=true; document.getElementById("status").innerText="Stopped"; document.getElementById("status").className="text-xl font-bold text-red-400"; }
  setInterval(async()=>{ try{ const r=await fetch("/api/status").then(r=>r.json()); document.getElementById("posts").innerText=r.posts; document.getElementById("accounts").innerText=r.active; }catch{} }, 2000);
</script>
</body></html>
"""

@app.websocket("/ws/logs")
async def ws_logs(websocket: WebSocket):
    await websocket.accept()
    try:
        while True:
            if not log_queue.empty():
                await websocket.send_text(log_queue.get())
            else: await asyncio.sleep(0.5)
    except WebSocketDisconnect: pass

@app.post("/api/start")
async def start_task(req: Request):
    global scraper_task, scraper_instance, status, accounts_db
    data = await req.json()
    accounts_db = data["accounts"]
    keywords = data["keywords"]
    max_posts = data["max_posts"]
    if scraper_task and not scraper_task.done(): return {"status": "already_running"}
    scraper_instance = SmartIGScraper(accounts_db)
    status = {"running": True, "posts": 0, "errors": 0, "active": len(accounts_db)}
    scraper_task = asyncio.create_task(scraper_instance.run_keywords(keywords, max_posts))
    return {"status": "started"}

@app.post("/api/stop")
async def stop_task():
    global scraper_instance
    if scraper_instance: scraper_instance.running = False
    return {"status": "stopping"}

@app.get("/api/status")
async def get_status():
    return status

if __name__ == "__main__":
    Path("ig_local_data").mkdir(exist_ok=True)
    Path("ig_sessions").mkdir(exist_ok=True)
    uvicorn.run(app, host="0.0.0.0", port=8000, log_level="info")