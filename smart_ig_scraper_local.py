import asyncio
import aiofiles
import json
import time
import random
import logging
import numpy as np
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from datetime import datetime, timedelta
from pydantic import BaseModel, field_validator
from playwright.async_api import async_playwright, BrowserContext, Page, Response

# =========================================================
# 📦 CONFIGURATION
# =========================================================
CONFIG = {
    "max_posts_per_keyword": 100,          # टेस्टिंग के लिए कम, प्रोडक्शन में 500+ करें
    "rotate_after_posts": 70,              # हर अकाउंट के लिए पोस्ट लिमिट
    "health_threshold": 40,                # अकाउंट कूलडाउन थ्रेसहोल्ड
    "cooldown_minutes": 30,                # ब्लॉक/लो-हेल्थ पर कूलडाउन
    "base_delay": 5.0,
    "max_delay": 15.0,
    "six_months_ago": int((datetime.now() - timedelta(days=180)).timestamp()),
    "data_dir": "ig_local_data",
    "session_dir": "ig_sessions",
    "headless": False,                     # False रखें ताकि ब्राउज़र दिखे (टेस्टिंग के लिए)
    "user_agents": [
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36",
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/127.0.0.0 Safari/537.36"
    ]
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    handlers=[logging.StreamHandler(), logging.FileHandler("scraper.log", encoding="utf-8")]
)
logger = logging.getLogger("LocalIG")

# =========================================================
# 🧠 1. ACCOUNT HEALTH & ROTATION (FIXED)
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
        last_used = self.history[-1] if self.history else None
        available = [
            a for a in self.accounts
            if a.cooldown_until <= now
            and a.used_count < CONFIG["rotate_after_posts"]
            and a.health > CONFIG["health_threshold"]
            and a.username != last_used
        ]
        if not available:
            return None
        # हेल्थ सबसे ज्यादा + लेस्ट यूज़्ड
        best = min(available, key=lambda a: (a.health, a.last_used))
        self.history.append(best.username)
        return best

    def record(self, acc: AccountState, success: bool):
        acc.last_used = time.time()
        if success:
            acc.used_count += 1
            acc.health = min(100.0, acc.health + 3)
        else:
            acc.fail_count += 1
            acc.health = max(0.0, acc.health - 12)
            if acc.health < CONFIG["health_threshold"]:
                acc.cooldown_until = time.time() + (CONFIG["cooldown_minutes"] * 60)
                logger.warning(f"🧊 {acc.username} cooled down for {CONFIG['cooldown_minutes']}m")

# =========================================================
# 🚶 2. BEHAVIOR ENGINE
# =========================================================
class BehaviorEngine:
    @staticmethod
    async def human_delay(base: float = CONFIG["base_delay"]) -> None:
        delay = float(np.random.lognormal(mean=np.log(base), sigma=0.45))
        delay = np.clip(delay, 2.0, CONFIG["max_delay"])
        await asyncio.sleep(delay)

    @staticmethod
    async def scroll_like_human(page: Page) -> None:
        steps = random.randint(2, 5)
        for _ in range(steps):
            offset = random.uniform(0.15, 0.40) * (await page.evaluate("window.innerHeight"))
            await page.evaluate(f"window.scrollBy(0, {offset})")
            await BehaviorEngine.human_delay(0.8)
        
        if random.random() > 0.7:
            x, y = random.randint(300, 700), random.randint(300, 500)
            await page.mouse.move(x, y, steps=random.randint(6, 10))
            await asyncio.sleep(random.uniform(1.0, 2.5))

# =========================================================
# 🛡️ 3. STEALTH INJECTOR
# =========================================================
STEALTH_JS = """
(() => {
  Object.defineProperty(navigator, 'webdriver', { get: () => undefined });
  const origToDataURL = HTMLCanvasElement.prototype.toDataURL;
  HTMLCanvasElement.prototype.toDataURL = function(type) {
    const ctx = this.getContext('2d');
    if (ctx) { ctx.fillStyle = `rgba(${Math.random()*255|0},0,0,0.05)`; ctx.fillRect(0,0,2,2); }
    return origToDataURL.call(this, type);
  };
})();
"""

class StealthInjector:
    @staticmethod
    async def apply(page: Page) -> None:
        await page.add_init_script(STEALTH_JS)
        await page.route("**/*.{png,jpg,jpeg,webp,svg,woff,woff2,ttf,css,map}", lambda r: r.abort())
        await page.route("**/tracking/**", lambda r: r.abort())
        await page.route("**/ads/**", lambda r: r.abort())

# =========================================================
# 📊 4. DATA VALIDATION & DEDUP (Pydantic V2 Compatible)
# =========================================================
class PostModel(BaseModel):
    post_id: str
    shortcode: str
    caption: str = ""
    username: str = ""
    taken_at: int
    like_count: int = 0
    comment_count: int = 0
    media_type: str = "image"
    
    @field_validator("caption", mode="before")
    @classmethod
    def clean_cap(cls, v):
        return str(v or "").strip().replace("\n", " ")[:300]

class DataValidator:
    def __init__(self):
        self.seen = set()
        
    def validate(self, raw_list: List[Dict]) -> List[PostModel]:
        clean = []
        for r in raw_list:
            try:
                sc = r.get("shortcode")
                if not sc or sc in self.seen: 
                    continue
                p = PostModel(
                    post_id=r.get("id", ""),
                    shortcode=sc,
                    caption=r.get("edge_media_to_caption", {}).get("edges", [{}])[0].get("node", {}).get("text", ""),
                    username=r.get("owner", {}).get("username", ""),
                    taken_at=r.get("taken_at_timestamp", r.get("taken_at", 0)),
                    like_count=r.get("edge_liked_by", {}).get("count", 0),
                    comment_count=r.get("edge_media_to_comment", {}).get("count", 0),
                    media_type="video" if r.get("is_video") else ("carousel" if r.get("__typename") == "GraphSidecar" else "image")
                )
                if p.taken_at >= CONFIG["six_months_ago"]:
                    clean.append(p)
                    self.seen.add(sc)
            except Exception:
                pass
        return clean

# =========================================================
# 🕷️ 5. MAIN SMART SCRAPER
# =========================================================
class SmartIGScraper:
    def __init__(self, accounts: List[Dict[str, str]]):
        self.acc_mgr = AccountManager(accounts)
        self.validator = DataValidator()
        Path(CONFIG["data_dir"]).mkdir(exist_ok=True)
        Path(CONFIG["session_dir"]).mkdir(exist_ok=True)

    async def _setup_context(self, acc: AccountState) -> Tuple[BrowserContext, Page]:
        pw = await async_playwright().start()
        session_file = Path(CONFIG["session_dir"]) / f"session_{acc.username}.json"
        
        ctx = await pw.chromium.launch_persistent_context(
            user_data_dir=str(Path(CONFIG["session_dir"]) / f"browser_{acc.username}"),
            headless=CONFIG["headless"],
            user_agent=random.choice(CONFIG["user_agents"]),
            viewport={"width": random.choice([1280, 1366, 1440]), "height": random.choice([720, 800, 900])},
            storage_state=str(session_file) if session_file.exists() else None,
            bypass_csp=True,
            ignore_default_args=["--enable-automation"],
            args=["--disable-blink-features=AutomationControlled"]
        )
        page = ctx.pages[0] if ctx.pages else await ctx.new_page()
        await StealthInjector.apply(page)
        return ctx, page

    async def _ensure_login(self, page: Page, acc: AccountState) -> bool:
        try:
            await page.goto("https://www.instagram.com/", wait_until="domcontentloaded", timeout=12000)
            if "login" not in page.url.lower(): 
                return True
        except Exception:
            pass

        logger.info(f"🔑 Logging in as {acc.username}...")
        await page.goto("https://www.instagram.com/accounts/login/")
        await page.wait_for_selector('input[name="username"]', timeout=10000)
        await page.fill('input[name="username"]', acc.username)
        await page.fill('input[name="password"]', acc.password)
        await page.click('button[type="submit"]')
        await asyncio.sleep(random.uniform(4, 8))

        try:
            await page.wait_for_url("**instagram.com/**", timeout=15000)
        except Exception as e:
            logger.error(f"🚫 Login/Challenge failed: {e}. Manual solve needed.")
            return False

        await page.context.storage_state(path=str(Path(CONFIG["session_dir"]) / f"session_{acc.username}.json"))
        return True

    async def _scrape_keyword(self, keyword: str) -> int:
        collected = 0
        raw_buffer = []
        error_rate = 0.0

        while collected < CONFIG["max_posts_per_keyword"]:
            acc = self.acc_mgr.get_next()
            if not acc:
                logger.info("⏳ All accounts limited/cooled. Waiting 20s...")
                await asyncio.sleep(20)
                continue

            ctx, page = await self._setup_context(acc)
            try:
                if not await self._ensure_login(page, acc):
                    self.acc_mgr.record(acc, False)
                    continue

                tag = keyword.replace(" ", "")
                await page.goto(f"https://www.instagram.com/explore/tags/{tag}/", wait_until="domcontentloaded", timeout=15000)
                await BehaviorEngine.human_delay(3)

                async def on_resp(res: Response):
                    if "/graphql" in res.url and res.status == 200:
                        try:
                            body = await res.json()
                            paths = [
                                "data.hashtag.edge_hashtag_to_media.edges", 
                                "data.xdt_api__v1__feed__hashtag__media__connection.items"
                            ]
                            for p in paths:
                                node = body
                                for k in p.split("."): 
                                    node = (node or {}).get(k)
                                if isinstance(node, list):
                                    raw_buffer.extend([e.get("node", e) for e in node if isinstance(e, dict)])
                        except Exception:
                            pass

                page.on("response", on_resp)

                while collected < CONFIG["max_posts_per_keyword"]:
                    await BehaviorEngine.scroll_like_human(page)
                    await asyncio.sleep(random.uniform(2.5, 5.0))

                    clean = self.validator.validate(raw_buffer)
                    if clean:
                        for p in clean:
                            await self._save_post(p, keyword)
                            collected += 1
                        raw_buffer.clear()

                    self.acc_mgr.record(acc, True)
                    error_rate = acc.fail_count / max(1, acc.used_count + acc.fail_count)
                    sleep = CONFIG["base_delay"] * (1 + min(error_rate, 2.5)) + random.uniform(1, 3)
                    await asyncio.sleep(sleep)

                page.remove_listener("response", on_resp)
                break
            except Exception as e:
                self.acc_mgr.record(acc, False)
                logger.error(f"❌ Error {acc.username}: {e}")
            finally:
                try: 
                    await ctx.close()
                except Exception:
                    pass

        return collected

    async def _save_post(self, post: PostModel, keyword: str):
        fp = Path(CONFIG["data_dir"]) / f"{keyword.replace(' ', '_')}.jsonl"
        async with aiofiles.open(fp, "a", encoding="utf-8") as f:
            await f.write(json.dumps(post.model_dump(), ensure_ascii=False) + "\n")

    async def run(self, keywords: List[str]):
        logger.info("🚀 Smart IG Scraper (Local Mode) Started")
        for kw in keywords:
            logger.info(f"🔍 Scraping: '{kw}'")
            count = await self._scrape_keyword(kw)
            logger.info(f"✅ '{kw}' finished. Posts: {count}")
            await BehaviorEngine.human_delay(8)
        logger.info("🏁 All keywords completed.")

# =========================================================
# 🏃 USAGE & EXECUTION
# =========================================================
async def main():
    # ⚠️ यहाँ अपने असली अकाउंट्स डालें
    accounts = [
        {"username": "your_ig_user1", "password": "your_pass1"},
        {"username": "your_ig_user2", "password": "your_pass2"}
    ]
    keywords = ["pythonprogramming", "datascience", "webdevelopment"]

    scraper = SmartIGScraper(accounts)
    await scraper.run(keywords)

if __name__ == "__main__":
    asyncio.run(main())