import asyncio
import aiofiles
import aiohttp
import json
import re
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

# =========================================================
# 📦 CONFIGURATION
# =========================================================
CONFIG = {
    "max_posts_per_keyword": 80,
    "rotate_after_posts": 60,
    "health_threshold": 40,
    "cooldown_minutes": 30,
    "base_delay": 4.0,
    "max_delay": 12.0,
    "six_months_ago": int((datetime.now() - timedelta(days=180)).timestamp()),
    "data_dir": "ig_local_data",
    "media_dir": "ig_local_data/media",
    "session_dir": "ig_sessions",
    "headless": True,
    "download_media": True,
    "max_concurrent_downloads": 3,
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
logger = logging.getLogger("IGDashboardV2")
ws_handler = WebSocketLogHandler()
ws_handler.setFormatter(logging.Formatter("%(asctime)s | %(levelname)-7s | %(message)s"))
logger.addHandler(ws_handler)

# =========================================================
# 🧠 ACCOUNT & DATA MODELS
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
    post_id: str
    shortcode: str
    caption: str = ""
    username: str = ""
    taken_at: int
    like_count: int = 0
    comment_count: int = 0
    media_type: str = "image"
    media_urls: List[str] = []
    hashtags: List[str] = []
    location: str = ""

    @field_validator("caption", mode="before")
    @classmethod
    def clean_cap(cls, v): return str(v or "").strip().replace("\n", " ")[:400]
    @field_validator("hashtags", mode="before")
    @classmethod
    def extract_tags(cls, v): return [t.lower() for t in (v or []) if len(t) > 1]

# =========================================================
# 🕷️ SMART SCRAPER ENGINE
# =========================================================
class SmartIGScraper:
    def __init__(self, accounts: List[Dict[str, str]]):
        self.acc_mgr = AccountManager(accounts)
        Path(CONFIG["data_dir"]).mkdir(exist_ok=True)
        Path(CONFIG["media_dir"]).mkdir(exist_ok=True)
        Path(CONFIG["session_dir"]).mkdir(exist_ok=True)
        self.running = False
        self.downloads_semaphore = asyncio.Semaphore(CONFIG["max_concurrent_downloads"])

    async def _download_file(self, url: str, save_path: Path):
        if not CONFIG["download_media"] or not url: return
        async with self.downloads_semaphore:
            async with aiohttp.ClientSession() as session:
                try:
                    async with session.get(url, headers={"User-Agent": random.choice(CONFIG["user_agents"])}) as resp:
                        if resp.status == 200:
                            async with aiofiles.open(save_path, "wb") as f:
                                while chunk := await resp.content.read(8192):
                                    await f.write(chunk)
                            logger.info(f"📥 Downloaded: {save_path.name}")
                except Exception as e:
                    logger.debug(f"⚠️ Download failed {url}: {e}")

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

    def _parse_graphql(self, body: Dict) -> List[PostModel]:
        posts = []
        paths = [
            "data.hashtag.edge_hashtag_to_media.edges",
            "data.xdt_api__v1__feed__hashtag__media__connection.items"
        ]
        nodes = []
        for p in paths:
            n = body
            for k in p.split("."): n = (n or {}).get(k)
            if isinstance(n, list): nodes.extend(n)
        
        seen = set()
        for raw in nodes:
            node = raw.get("node", raw)
            sc = node.get("shortcode")
            if not sc or sc in seen: continue
            seen.add(sc)
            
            taken = node.get("taken_at_timestamp", node.get("taken_at", 0))
            if taken < CONFIG["six_months_ago"]: continue

            caption = node.get("edge_media_to_caption", {}).get("edges", [{}])[0].get("node", {}).get("text", "")
            hashtags = re.findall(r'#([a-zA-Z0-9_]+)', caption) if caption else []
            location = (node.get("location") or {}).get("name", "")
            
            # Media URLs
            media_urls = []
            is_video = node.get("is_video", False)
            mtype = "video" if is_video else "image"
            if node.get("edge_sidecar_to_children"):
                mtype = "carousel"
                for edge in node["edge_sidecar_to_children"]["edges"]:
                    cnode = edge["node"]
                    media_urls.append(cnode.get("video_url") or cnode.get("display_url"))
            else:
                media_urls.append(node.get("video_url") or node.get("display_url"))

            posts.append(PostModel(
                post_id=node.get("id", ""),
                shortcode=sc,
                caption=caption,
                username=(node.get("owner") or {}).get("username", ""),
                taken_at=taken,
                like_count=(node.get("edge_liked_by") or {}).get("count", node.get("like_count", 0)),
                comment_count=(node.get("edge_media_to_comment") or {}).get("count", node.get("comment_count", 0)),
                media_type=mtype,
                media_urls=[u for u in media_urls if u],
                hashtags=hashtags,
                location=location
            ))
        return posts

    async def run_keywords(self, keywords: List[str], max_posts: int = 80, download: bool = True):
        self.running = True
        CONFIG["max_posts_per_keyword"] = max_posts
        CONFIG["download_media"] = download
        total_scraped = 0
        
        for kw in keywords:
            if not self.running: break
            logger.info(f"🔍 Scraping: '{kw}'")
            collected = 0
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
                                posts = self._parse_graphql(body)
                                for p in posts:
                                    if collected >= CONFIG["max_posts_per_keyword"]: break
                                    fp = Path(CONFIG["data_dir"]) / f"{kw.replace(' ','_')}.jsonl"
                                    async with aiofiles.open(fp, "a", encoding="utf-8") as f:
                                        await f.write(json.dumps(p.model_dump(), ensure_ascii=False)+"\n")
                                    
                                    # Download media
                                    if CONFIG["download_media"]:
                                        for url in p.media_urls:
                                            ext = "mp4" if "video" in p.media_type else "jpg"
                                            save_p = Path(CONFIG["media_dir"]) / f"{p.shortcode}_{p.post_id[-8:]}.{ext}"
                                            asyncio.create_task(self._download_file(url, save_p))
                                    collected += 1
                                    total_scraped += 1
                            except: pass
                    page.on("response", on_resp)
                    
                    while collected < CONFIG["max_posts_per_keyword"] and self.running:
                        await page.evaluate(f"window.scrollBy(0, {random.uniform(200,400)})")
                        await asyncio.sleep(random.uniform(3,6))
                        if collected >= CONFIG["max_posts_per_keyword"]: break
                    page.remove_listener("response", on_resp)
                except Exception as e: self.acc_mgr.record(acc, False); logger.error(f"❌ Error: {e}")
                finally:
                    try: await ctx.close()
                    except: pass
            logger.info(f"✅ '{kw}' finished. Posts: {collected}")
        self.running = False
        logger.info(f"🏁 Completed. Total scraped: {total_scraped}")

# =========================================================
# 🌐 FASTAPI + MODERN UI DASHBOARD
# =========================================================
app = FastAPI(title="InstaScraper Pro Dashboard")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

scraper_task = None
scraper_instance = None
status = {"running": False, "total_posts": 0, "active_accounts": 0, "current_kw": "Idle"}

@app.get("/", response_class=HTMLResponse)
async def dashboard():
    return """
<!DOCTYPE html>
<html lang="hi">
<head><meta charset="UTF-8"><title>InstaScraper Pro | SaaS Dashboard</title>
<script src="https://cdn.tailwindcss.com"></script>
<style>body{background:#0f172a;color:#e2e8f0;font-family:system-ui}
.card{background:#1e293b;padding:16px;border-radius:12px;box-shadow:0 4px 12px rgba(0,0,0,0.4)}
.input{background:#0f172a;border:1px solid #334155;color:#e2e8f0;padding:10px;border-radius:8px;width:100%}
.btn{padding:10px 16px;border-radius:8px;font-weight:600;cursor:pointer;transition:0.2s}
.log-box{height:320px;overflow-y:auto;background:#020617;padding:10px;border-radius:8px;font-family:monospace;font-size:13px;line-height:1.4}
</style>
</head>
<body class="p-6">
  <div class="max-w-6xl mx-auto">
    <div class="flex justify-between items-center mb-6">
      <h1 class="text-2xl font-bold text-blue-400">🚀 InstaScraper Pro Dashboard</h1>
      <span id="status-badge" class="px-3 py-1 rounded-full text-sm bg-gray-700 text-gray-300">Idle</span>
    </div>
    <div class="grid grid-cols-1 md:grid-cols-4 gap-4 mb-6">
      <div class="card"><h3 class="text-gray-400 text-sm">Status</h3><p id="status" class="text-xl font-bold text-yellow-400">Idle</p></div>
      <div class="card"><h3 class="text-gray-400 text-sm">Total Posts</h3><p id="posts" class="text-xl font-bold">0</p></div>
      <div class="card"><h3 class="text-gray-400 text-sm">Active Accounts</h3><p id="accounts" class="text-xl font-bold">0</p></div>
      <div class="card"><h3 class="text-gray-400 text-sm">Current Keyword</h3><p id="kw" class="text-xl font-bold">-</p></div>
    </div>
    <div class="grid grid-cols-1 lg:grid-cols-3 gap-4">
      <div class="card col-span-1">
        <h3 class="text-lg font-semibold mb-4">⚙️ Configuration</h3>
        <div id="accounts-form" class="space-y-3 mb-4">
          <div class="flex gap-2"><input class="input acc-user" placeholder="Username 1"><input class="input acc-pass" placeholder="Password 1"></div>
        </div>
        <button onclick="addAccountField()" class="btn bg-gray-700 hover:bg-gray-600 text-sm mb-4">+ Add Account</button>
        <input id="keywordsInput" class="input mb-3" placeholder="Keywords (comma separated): python, datascience, organicfood">
        <div class="flex items-center gap-2 mb-3">
          <input type="number" id="maxPosts" class="input w-24 text-center" value="80" min="10" max="500">
          <span class="text-sm text-gray-400">Max Posts/Keyword</span>
        </div>
        <div class="flex items-center gap-2 mb-4">
          <input type="checkbox" id="downloadMedia" checked class="w-5 h-5 accent-blue-500">
          <label for="downloadMedia" class="text-sm">Download Images/Videos automatically</label>
        </div>
        <div class="flex gap-2">
          <button id="startBtn" onclick="startScrape()" class="btn bg-blue-600 hover:bg-blue-700 w-full">▶ Start</button>
          <button id="stopBtn" onclick="stopScrape()" class="btn bg-red-600 hover:bg-red-700 w-full" disabled>⏹ Stop</button>
        </div>
      </div>
      <div class="card col-span-1 lg:col-span-2">
        <div class="flex justify-between items-center mb-3">
          <h3 class="text-lg font-semibold">📊 Real-time Logs & Status</h3>
          <button onclick="clearLogs()" class="text-xs text-gray-400 hover:text-white">Clear</button>
        </div>
        <div id="logs" class="log-box"></div>
      </div>
    </div>
  </div>
<script>
  let ws = new WebSocket("ws://"+location.host+"/ws/logs");
  ws.onmessage = e => { const d=document.getElementById("logs"); d.innerHTML += e.data + "<br>"; d.scrollTop = d.scrollHeight; };
  function addAccountField(){
    const n = document.querySelectorAll('.acc-user').length + 1;
    document.getElementById('accounts-form').insertAdjacentHTML('beforeend', `<div class="flex gap-2"><input class="input acc-user" placeholder="Username ${n}"><input class="input acc-pass" placeholder="Password ${n}"></div>`);
  }
  function getAccounts(){
    const users = document.querySelectorAll('.acc-user'), passes = document.querySelectorAll('.acc-pass');
    const accs = [];
    for(let i=0; i<users.length; i++) if(users[i].value && passes[i].value) accs.push({username:users[i].value, password:passes[i].value});
    return accs;
  }
  async function startScrape(){
    const acc = getAccounts(), kw = document.getElementById("keywordsInput").value, mp = document.getElementById("maxPosts").value, dl = document.getElementById("downloadMedia").checked;
    if(!acc.length || !kw) return alert("Please add at least 1 account and 1 keyword.");
    try{ await fetch("/api/start", {method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify({accounts:acc, keywords:kw.split(",").map(k=>k.trim()), max_posts:parseInt(mp), download:dl})}); }
    catch(e){ alert("Error: "+e); }
    document.getElementById("startBtn").disabled=true; document.getElementById("stopBtn").disabled=false; 
    document.getElementById("status").innerText="Running"; document.getElementById("status").className="text-xl font-bold text-green-400";
    document.getElementById("status-badge").innerText="Running"; document.getElementById("status-badge").className="px-3 py-1 rounded-full text-sm bg-green-600 text-white";
  }
  async function stopScrape(){ await fetch("/api/stop", {method:"POST"}); document.getElementById("startBtn").disabled=false; document.getElementById("stopBtn").disabled=true; document.getElementById("status").innerText="Stopped"; document.getElementById("status").className="text-xl font-bold text-red-400"; document.getElementById("status-badge").innerText="Stopped"; document.getElementById("status-badge").className="px-3 py-1 rounded-full text-sm bg-red-600 text-white"; }
  function clearLogs(){ document.getElementById("logs").innerHTML=""; }
  setInterval(async()=>{ try{ const r=await fetch("/api/status").then(r=>r.json()); document.getElementById("posts").innerText=r.total_posts; document.getElementById("accounts").innerText=r.active_accounts; document.getElementById("kw").innerText=r.current_kw; }catch{} }, 2000);
</script>
</body></html>
"""

@app.websocket("/ws/logs")
async def ws_logs(websocket: WebSocket):
    await websocket.accept()
    try:
        while True:
            if not log_queue.empty(): await websocket.send_text(log_queue.get())
            else: await asyncio.sleep(0.5)
    except WebSocketDisconnect: pass

@app.post("/api/start")
async def start_task(req: Request):
    global scraper_task, scraper_instance, status
    data = await req.json()
    accounts, keywords, mp, dl = data["accounts"], data["keywords"], data["max_posts"], data.get("download", True)
    if scraper_task and not scraper_task.done(): return {"status": "already_running"}
    scraper_instance = SmartIGScraper(accounts)
    status = {"running": True, "total_posts": 0, "active_accounts": len(accounts), "current_kw": keywords[0]}
    scraper_task = asyncio.create_task(scraper_instance.run_keywords(keywords, mp, dl))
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
    Path("ig_local_data/media").mkdir(exist_ok=True)
    Path("ig_sessions").mkdir(exist_ok=True)
    uvicorn.run(app, host="0.0.0.0", port=8000, log_level="info")