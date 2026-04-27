import asyncio
import aiofiles
import aiohttp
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
    "max_posts_per_keyword": 120,
    "rotate_after_posts": 70,
    "health_threshold": 35,
    "cooldown_minutes": 45,
    "base_delay": 4.0,
    "max_delay": 14.0,
    "six_months_ago": int((datetime.now() - timedelta(days=180)).timestamp()),
    "data_dir": "ig_pro_data",
    "media_dir": "ig_pro_data/media",
    "session_dir": "ig_sessions",
    "headless": True,
    "min_likes": 500,
    "min_comments": 20,
    "max_downloads_per_run": 8,
    "caption_keywords": [],  # e.g. ["recipe", "organic", "vegan"]
    "health_history_limit": 40,
    "user_agents": [
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36",
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/127.0.0.0 Safari/537.36"
    ]
}

log_queue = queue.Queue()
class WebSocketLogHandler(logging.Handler):
    def emit(self, record): log_queue.put(self.format(record))

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)-7s | %(message)s")
logger = logging.getLogger("IGProV3")
ws_handler = WebSocketLogHandler()
ws_handler.setFormatter(logging.Formatter("%(asctime)s | %(levelname)-7s | %(message)s"))
logger.addHandler(ws_handler)

# =========================================================
# 🧠 ACCOUNT & MODELS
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
        self.health_history = []  # [{"t": ts, "h": score}]

    def record_health(self):
        now = time.time()
        self.health_history.append({"t": int(now), "h": round(self.health, 1)})
        if len(self.health_history) > CONFIG["health_history_limit"]:
            self.health_history = self.health_history[-CONFIG["health_history_limit"]:]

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
        acc.record_health()

class PostModel(BaseModel):
    post_id: str; shortcode: str; caption: str = ""; username: str = ""
    taken_at: int; like_count: int = 0; comment_count: int = 0
    media_type: str = "image"; media_urls: List[str] = []
    hashtags: List[str] = []; location: str = ""; quality_score: float = 0.0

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
        self.downloaded_count = 0
        self.stats = {"total_posts": 0, "filtered_posts": 0, "downloaded": 0}

    async def _download_file(self, url: str, save_path: Path):
        if not url or self.downloaded_count >= CONFIG["max_downloads_per_run"]: return
        async with aiohttp.ClientSession() as session:
            try:
                async with session.get(url, timeout=aiohttp.ClientTimeout(total=15)) as resp:
                    if resp.status == 200:
                        async with aiofiles.open(save_path, "wb") as f:
                            while chunk := await resp.content.read(8192): await f.write(chunk)
                        self.downloaded_count += 1
                        self.stats["downloaded"] += 1
                        logger.info(f"📥 Downloaded: {save_path.name} ({self.downloaded_count}/{CONFIG['max_downloads_per_run']})")
            except Exception as e: logger.debug(f"⚠️ DL fail {url}: {e}")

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
        paths = ["data.hashtag.edge_hashtag_to_media.edges", "data.xdt_api__v1__feed__hashtag__media__connection.items"]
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
            media_urls = []
            mtype = "video" if node.get("is_video", False) else "image"
            if node.get("edge_sidecar_to_children"):
                mtype = "carousel"
                for edge in node["edge_sidecar_to_children"]["edges"]:
                    cnode = edge["node"]
                    media_urls.append(cnode.get("video_url") or cnode.get("display_url"))
            else: media_urls.append(node.get("video_url") or node.get("display_url"))

            like_c = (node.get("edge_liked_by") or {}).get("count", node.get("like_count", 0))
            comment_c = (node.get("edge_media_to_comment") or {}).get("count", node.get("comment_count", 0))
            # Smart Quality Score (0-100)
            score = min(100, (like_c * 0.6) + (comment_c * 3.5) + (len(caption) * 0.05))

            posts.append(PostModel(
                post_id=node.get("id",""), shortcode=sc, caption=caption,
                username=(node.get("owner") or {}).get("username",""), taken_at=taken,
                like_count=like_c, comment_count=comment_c, media_type=mtype,
                media_urls=[u for u in media_urls if u], hashtags=hashtags, location=location,
                quality_score=round(score, 1)
            ))
        return posts

    async def run_keywords(self, keywords: List[str], max_posts: int = 120, min_likes: int = 500, min_comments: int = 20, keywords_filter: List[str] = []):
        self.running = True
        CONFIG.update({"max_posts_per_keyword": max_posts, "min_likes": min_likes, "min_comments": min_comments, "caption_keywords": keywords_filter})
        self.stats = {"total_posts": 0, "filtered_posts": 0, "downloaded": 0}
        self.downloaded_count = 0
        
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
                    await page.goto(f"https://www.instagram.com/mexplore/tags/{tag}/", wait_until="domcontentloaded", timeout=15000)
                    await asyncio.sleep(random.uniform(2,4))
                    
                    async def on_resp(res: Response):
                        if "/graphql" in res.url and res.status == 200:
                            try:
                                body = await res.json()
                                posts = self._parse_graphql(body)
                                for p in posts:
                                    if collected >= CONFIG["max_posts_per_keyword"]: break
                                    
                                    # Smart Filters
                                    kw_match = any(k.lower() in p.caption.lower() for k in CONFIG["caption_keywords"]) if CONFIG["caption_keywords"] else True
                                    engagement_ok = p.like_count >= CONFIG["min_likes"] and p.comment_count >= CONFIG["min_comments"]
                                    
                                    if kw_match:
                                        self.stats["filtered_posts"] += 1
                                        fp = Path(CONFIG["data_dir"]) / f"{kw.replace(' ','_')}.jsonl"
                                        async with aiofiles.open(fp, "a", encoding="utf-8") as f:
                                            await f.write(json.dumps(p.model_dump(), ensure_ascii=False)+"\n")
                                        collected += 1
                                        self.stats["total_posts"] += 1
                                        
                                        # Conditional Download
                                        if engagement_ok and self.downloaded_count < CONFIG["max_downloads_per_run"]:
                                            for url in p.media_urls:
                                                ext = "mp4" if p.media_type=="video" else "jpg"
                                                asyncio.create_task(self._download_file(url, Path(CONFIG["media_dir"]) / f"{p.shortcode}_{p.post_id[-8:]}.{ext}"))
                            except: pass
                    page.on("response", on_resp)
                    
                    while collected < CONFIG["max_posts_per_keyword"] and self.running:
                        await page.evaluate(f"window.scrollBy(0, {random.uniform(150,350)})")
                        await asyncio.sleep(random.uniform(3,7))
                        if collected >= CONFIG["max_posts_per_keyword"]: break
                    page.remove_listener("response", on_resp)
                except Exception as e: self.acc_mgr.record(acc, False); logger.error(f"❌ Error: {e}")
                finally:
                    try: await ctx.close()
                    except: pass
            logger.info(f"✅ '{kw}' finished. Posts: {collected}")
        self.running = False
        logger.info(f"🏁 Completed. Total: {self.stats['total_posts']} | Filtered: {self.stats['filtered_posts']} | Downloaded: {self.stats['downloaded']}")

# =========================================================
# 🌐 FASTAPI + PRO UI DASHBOARD
# =========================================================
app = FastAPI(title="InstaScraper Pro V3")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

scraper_task = None
scraper_instance = None
status = {"running": False, "total_posts": 0, "filtered": 0, "downloaded": 0, "current_kw": "Idle"}

@app.get("/", response_class=HTMLResponse)
async def dashboard():
    return """
<!DOCTYPE html><html lang="hi"><head><meta charset="UTF-8"><title>InstaScraper Pro V3</title>
<script src="https://cdn.tailwindcss.com"></script><script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
<style>body{background:#0f172a;color:#e2e8f0;font-family:system-ui}.card{background:#1e293b;padding:16px;border-radius:12px;box-shadow:0 4px 12px rgba(0,0,0,0.4)}
.input{background:#020617;border:1px solid #334155;color:#e2e8f0;padding:9px;border-radius:8px;width:100%}
.btn{padding:10px 16px;border-radius:8px;font-weight:600;cursor:pointer;transition:0.2s}
.log-box{height:280px;overflow-y:auto;background:#020617;padding:10px;border-radius:8px;font-family:monospace;font-size:12px;line-height:1.4}
</style></head><body class="p-4 md:p-6">
  <div class="max-w-7xl mx-auto">
    <div class="flex justify-between items-center mb-5"><h1 class="text-xl md:text-2xl font-bold text-blue-400">🚀 InstaScraper Pro V3</h1><span id="badge" class="px-3 py-1 rounded-full text-xs bg-gray-700">Idle</span></div>
    <div class="grid grid-cols-2 md:grid-cols-4 gap-3 mb-5">
      <div class="card"><h3 class="text-gray-400 text-xs">Status</h3><p id="status" class="text-lg font-bold text-yellow-400">Idle</p></div>
      <div class="card"><h3 class="text-gray-400 text-xs">Total Posts</h3><p id="posts" class="text-lg font-bold">0</p></div>
      <div class="card"><h3 class="text-gray-400 text-xs">High-Engage</h3><p id="filtered" class="text-lg font-bold text-purple-400">0</p></div>
      <div class="card"><h3 class="text-gray-400 text-xs">Downloaded</h3><p id="dl" class="text-lg font-bold text-green-400">0</p></div>
    </div>
    <div class="grid grid-cols-1 lg:grid-cols-3 gap-4">
      <div class="card col-span-1">
        <h3 class="font-semibold mb-3">⚙️ Config</h3>
        <div id="acc-form" class="space-y-2 mb-3"><div class="flex gap-2"><input class="input au" placeholder="Username 1"><input class="input ap" placeholder="Password 1"></div></div>
        <button onclick="addAcc()" class="btn bg-gray-700 hover:bg-gray-600 text-xs mb-3 w-full">+ Add Account</button>
        <input id="kw" class="input mb-2" placeholder="Keywords: python, organicfood, fitness">
        <div class="grid grid-cols-2 gap-2 mb-2"><input id="ml" class="input" type="number" value="500" placeholder="Min Likes"><input id="mc" class="input" type="number" value="20" placeholder="Min Comments"></div>
        <input id="maxp" class="input mb-2" type="number" value="120" placeholder="Max Posts/Keyword">
        <input id="kfilter" class="input mb-3" placeholder="Caption Keywords (optional): recipe, vegan, healthy">
        <div class="flex gap-2"><button id="start" onclick="run()" class="btn bg-blue-600 hover:bg-blue-700 flex-1">▶ Start</button><button id="stop" onclick="halt()" class="btn bg-red-600 hover:bg-red-700 flex-1" disabled>⏹ Stop</button></div>
      </div>
      <div class="card col-span-1 lg:col-span-2">
        <div class="flex justify-between items-center mb-2"><h3 class="font-semibold">📊 Real-time & Account Health</h3><button onclick="document.getElementById('logs').innerHTML=''" class="text-xs text-gray-500 hover:text-white">Clear</button></div>
        <canvas id="healthChart" class="w-full h-40 mb-3"></canvas>
        <div id="logs" class="log-box"></div>
      </div>
    </div>
  </div>
<script>
let ws = new WebSocket("ws://"+location.host+"/ws/logs");
ws.onmessage = e => { const d=document.getElementById("logs"); d.innerHTML += e.data + "<br>"; d.scrollTop = d.scrollHeight; };
let ctx = document.getElementById('healthChart').getContext('2d');
let healthChart = new Chart(ctx, {type: 'line', data: {labels: [], datasets: [{label:'Avg Health', data:[], borderColor:'#60a5fa', tension:0.4, fill:false}]}, options:{responsive:true, maintainAspectRatio:false, scales:{y:{min:0, max:100}}}});
function addAcc(){ const n=document.querySelectorAll('.au').length+1; document.getElementById('acc-form').insertAdjacentHTML('beforeend',`<div class="flex gap-2"><input class="input au" placeholder="Username ${n}"><input class="input ap" placeholder="Password ${n}"></div>`);}
function getAccs(){ return [...document.querySelectorAll('.au')].map((u,i)=>({username:u.value,password:document.querySelectorAll('.ap')[i].value})).filter(a=>a.username&&a.password);}
async function run(){
  const a=getAccs(), k=document.getElementById("kw").value, ml=+document.getElementById("ml").value, mc=+document.getElementById("mc").value, mp=+document.getElementById("maxp").value, kf=document.getElementById("kfilter").value.split(",").map(s=>s.trim()).filter(Boolean);
  if(!a.length||!k) return alert("Add account & keyword");
  try{ await fetch("/api/start",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({accounts:a,keywords:k.split(",").map(x=>x.trim()),max_posts:mp,min_likes:ml,min_comments:mc,keywords_filter:kf})}); }
  catch(e){ alert(e); }
  document.getElementById("start").disabled=true; document.getElementById("stop").disabled=false;
  document.getElementById("status").innerText="Running"; document.getElementById("status").className="text-lg font-bold text-green-400";
  document.getElementById("badge").innerText="Running"; document.getElementById("badge").className="px-3 py-1 rounded-full text-xs bg-green-600 text-white";
}
async function halt(){ await fetch("/api/stop",{method:"POST"}); document.getElementById("start").disabled=false; document.getElementById("stop").disabled=true; document.getElementById("status").innerText="Stopped"; document.getElementById("status").className="text-lg font-bold text-red-400"; document.getElementById("badge").innerText="Stopped"; document.getElementById("badge").className="px-3 py-1 rounded-full text-xs bg-red-600 text-white";}
setInterval(async()=>{
  try{
    const s=await fetch("/api/status").then(r=>r.json());
    document.getElementById("posts").innerText=s.total_posts; document.getElementById("filtered").innerText=s.filtered; document.getElementById("dl").innerText=s.downloaded;
    const h=await fetch("/api/health").then(r=>r.json());
    if(h.length){ healthChart.data.labels=h.map(x=>new Date(x.t*1000).toLocaleTimeString()); healthChart.data.datasets[0].data=h.map(x=>x.h); healthChart.update(); }
  }catch{}
}, 2500);
</script></body></html>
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
    if scraper_task and not scraper_task.done(): return {"status": "running"}
    scraper_instance = SmartIGScraper(data["accounts"])
    status = {"running": True, "total_posts": 0, "filtered": 0, "downloaded": 0, "current_kw": data["keywords"][0]}
    scraper_task = asyncio.create_task(scraper_instance.run_keywords(data["keywords"], data["max_posts"], data["min_likes"], data["min_comments"], data.get("keywords_filter",[])))
    return {"status": "started"}

@app.post("/api/stop")
async def stop_task():
    global scraper_instance
    if scraper_instance: scraper_instance.running = False
    return {"status": "stopping"}

@app.get("/api/status")
async def get_status(): return status

@app.get("/api/health")
async def get_health():
    global scraper_instance
    if not scraper_instance: return []
    # Merge all accounts' latest health points for avg
    merged = {}
    for acc in scraper_instance.acc_mgr.accounts:
        for pt in acc.health_history:
            merged.setdefault(pt["t"], []).append(pt["h"])
    return [{"t": t, "h": sum(hs)/len(hs)} for t, hs in sorted(merged.items())]

if __name__ == "__main__":
    Path("ig_pro_data").mkdir(exist_ok=True)
    Path("ig_pro_data/media").mkdir(exist_ok=True)
    Path("ig_sessions").mkdir(exist_ok=True)
    uvicorn.run(app, host="0.0.0.0", port=8000, log_level="info")