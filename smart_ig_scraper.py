import asyncio
import aiofiles
import json
import time
import random
import logging
import numpy as np
from pathlib import Path
from typing import Dict, List, Optional, Any, Tuple
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pydantic import BaseModel, Field, validator
from playwright.async_api import async_playwright, BrowserContext, Page, Response

# =========================================================
# 1. CONFIGURATION & LOGGING
# =========================================================
CONFIG = {
    "max_posts_per_keyword": 500,
    "rotate_after_posts": 120,
    "health_threshold": 50,
    "cooldown_minutes": 45,
    "base_delay": 5.0,
    "max_delay": 18.0,
    "six_months_ago": int((datetime.now() - timedelta(days=180)).timestamp()),
    "data_dir": "ig_data",
    "session_dir": "ig_sessions",
    "user_agents": [
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36",
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/127.0.0.0 Safari/537.36"
    ]
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    handlers=[logging.StreamHandler(), logging.FileHandler("scraper.log", encoding="utf-8")]
)
logger = logging.getLogger("SmartIG")

# =========================================================
# 2. ACCOUNT HEALTH & ROTATION MANAGER
# =========================================================
@dataclass
class AccountState:
    username: str
    password: str
    health: float = 100.0
    used_count: int = 0
    fail_count: int = 0
    last_used: float = 0.0
    cooldown_until: float = 0.0
    context: Optional[BrowserContext] = None

class AccountManager:
    def __init__(self, accounts: List[Dict[str, str]]):
        self.accounts = [AccountState(**a) for a in accounts]
        
    def get_next(self) -> Optional[AccountState]:
        now = time.time()
        available = [
            a for a in self.accounts 
            if a.cooldown_until <= now and a.used_count < CONFIG["rotate_after_posts"] and a.health > CONFIG["health_threshold"]
        ]
        if not available:
            return None
        # Highest health + least recently used
        return min(available, key=lambda a: (a.health, a.last_used))

    def record(self, acc: AccountState, success: bool):
        acc.last_used = time.time()
        if success:
            acc.used_count += 1
            acc.health = min(100.0, acc.health + 2)
        else:
            acc.fail_count += 1
            acc.health = max(0.0, acc.health - 15)
            if acc.health < CONFIG["health_threshold"]:
                acc.cooldown_until = time.time() + (CONFIG["cooldown_minutes"] * 60)
                logger.warning(f"🚫 {acc.username} cooled down until {datetime.fromtimestamp(acc.cooldown_until).strftime('%H:%M')}")

# =========================================================
# 3. BEHAVIOR ENGINE (Human-like Patterns)
# =========================================================
class BehaviorEngine:
    @staticmethod
    async def human_delay(base: float = CONFIG["base_delay"]) -> None:
        # Log-normal distribution mimics human reaction times
        delay = float(np.random.lognormal(mean=np.log(base), sigma=0.4))
        delay = np.clip(delay, 2.0, CONFIG["max_delay"])
        await asyncio.sleep(delay)

    @staticmethod
    async def scroll_like_human(page: Page) -> None:
        steps = random.randint(3, 7)
        for _ in range(steps):
            offset = random.uniform(0.15, 0.45) * (await page.evaluate("window.innerHeight"))
            await page.evaluate(f"window.scrollBy(0, {offset})")
            await BehaviorEngine.human_delay(1.2)
        
        # Occasional mouse drift
        if random.random() > 0.6:
            x, y = random.randint(300, 800), random.randint(300, 600)
            await page.mouse.move(x, y, steps=random.randint(5, 12))
            await asyncio.sleep(random.uniform(0.8, 2.5))

# =========================================================
# 4. STEALTH INJECTOR (Fingerprint Spoofing)
# =========================================================
STEALTH_SCRIPT = """
(() => {
  // Hide webdriver
  Object.defineProperty(navigator, 'webdriver', { get: () => undefined });
  
  // Canvas noise
  const origToDataURL = HTMLCanvasElement.prototype.toDataURL;
  HTMLCanvasElement.prototype.toDataURL = function(type) {
    if (!this.getContext) return origToDataURL.call(this, type);
    const ctx = this.getContext('2d');
    if (ctx) {
      ctx.fillStyle = `rgba(${Math.random()*255|0},${Math.random()*255|0},${Math.random()*255|0},0.1)`;
      ctx.fillRect(0,0,1,1);
    }
    return origToDataURL.call(this, type);
  };

  // WebGL noise
  const getParameter = WebGLRenderingContext.prototype.getParameter;
  WebGLRenderingContext.prototype.getParameter = function(p) {
    if (p === 37445) return 'Google Inc. (NVIDIA)';
    if (p === 37446) return 'ANGLE (NVIDIA, NVIDIA GeForce RTX 3060 Direct3D11 vs_5_0 ps_5_0)';
    return getParameter.call(this, p);
  };
})();
"""

class StealthInjector:
    @staticmethod
    async def apply(page: Page) -> None:
        await page.add_init_script(STEALTH_SCRIPT)
        await page.route("**/*.{png,jpg,jpeg,webp,gif,svg,woff,woff2,ttf,css,map}", lambda r: r.abort())
        await page.route("**/tracking/**", lambda r: r.abort())
        await page.route("**/ads/**", lambda r: r.abort())

# =========================================================
# 5. DATA VALIDATION & DEDUP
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
    hashtags: List[str] = []
    
    @validator("caption", pre=True)
    def clean(cls, v):
        return (v or "").strip().replace("\n", " ")[:400]
        
    @validator("hashtag", each_item=True, pre=True)
    def clean_tags(cls, v):
        return (v or "").lower().strip()

class DataValidator:
    def __init__(self):
        self.seen = set()
        
    def validate_and_dedup(self, raw_list: List[Dict]) -> List[PostModel]:
        clean = []
        for r in raw_list:
            try:
                if r.get("shortcode") in self.seen:
                    continue
                p = PostModel(**r)
                if p.taken_at >= CONFIG["six_months_ago"]:
                    clean.append(p)
                    self.seen.add(p.shortcode)
            except Exception as e:
                logger.debug(f"📉 Validation skip: {e}")
        return clean

# =========================================================
# 6. MAIN SMART SCRAPER
# =========================================================
class SmartIGScraper:
    def __init__(self, accounts: List[Dict[str, str]]):
        self.acc_mgr = AccountManager(accounts)
        self.validator = DataValidator()
        self.metrics = {"total": 0, "errors": 0, "rotations": 0}
        Path(CONFIG["data_dir"]).mkdir(exist_ok=True)
        Path(CONFIG["session_dir"]).mkdir(exist_ok=True)
        self.checkpoint = Path(CONFIG["data_dir"]) / "resume.json"

    async def _setup_context(self, acc: AccountState) -> BrowserContext:
        pw = await async_playwright().start()
        ua = random.choice(CONFIG["user_agents"])
        session_path = Path(CONFIG["session_dir"]) / f"session_{acc.username}.json"
        
        ctx = await pw.chromium.launch_persistent_context(
            user_data_dir=str(Path(CONFIG["session_dir"]) / f"browser_{acc.username}"),
            headless=True,
            user_agent=ua,
            viewport={"width": random.choice([1280, 1366, 1440]), "height": random.choice([720, 800, 900])},
            storage_state=str(session_path) if session_path.exists() else None,
            bypass_csp=True,
            ignore_default_args=["--enable-automation"],
        )
        
        page = await ctx.new_page()
        await StealthInjector.apply(page)
        acc.context = ctx
        return page

    async def _restore_or_login(self, page: Page, acc: AccountState) -> bool:
        await page.goto("https://www.instagram.com/", wait_until="domcontentloaded", timeout=10000)
        if "login" not in page.url.lower():
            return True
            
        await page.goto("https://www.instagram.com/accounts/login/")
        await page.fill('input[name="username"]', acc.username)
        await page.fill('input[name="password"]', acc.password)
        await page.click('button[type="submit"]')
        await page.wait_for_url("**instagram.com/**", timeout=20000)
        await acc.context.storage_state(path=str(Path(CONFIG["session_dir"]) / f"session_{acc.username}.json"))
        return True

    async def _adaptive_sleep(self, error_rate: float) -> None:
        sleep = CONFIG["base_delay"] * (1 + min(error_rate, 3.0)) + random.uniform(1, 4)
        logger.info(f"⏳ Adaptive backoff: {sleep:.1f}s (err_rate: {error_rate:.2f})")
        await asyncio.sleep(sleep)

    async def _scrape_keyword(self, keyword: str) -> List[PostModel]:
        posts_collected = []
        error_rate = 0.0
        attempts = 0
        after_cursor = None
        
        while len(posts_collected) < CONFIG["max_posts_per_keyword"]:
            acc = self.acc_mgr.get_next()
            if not acc:
                logger.warning("⏳ All accounts cooled/limited. Waiting 30s...")
                await asyncio.sleep(30)
                attempts += 1
                if attempts > 5: break
                continue

            page = await self._setup_context(acc)
            try:
                if not await self._restore_or_login(page, acc):
                    self.acc_mgr.record(acc, False)
                    await acc.context.close()
                    continue

                tag = keyword.replace(" ", "")
                url = f"https://www.instagram.com/explore/tags/{tag}/"
                await page.goto(url, wait_until="domcontentloaded", timeout=15000)
                await BehaviorEngine.human_delay(3)

                raw_buffer = []
                async def on_response(res: Response):
                    if "/graphql" in res.url or "/api/graphql" in res.url:
                        try:
                            body = await res.json()
                            # Flexible extraction
                            for path in ["data.hashtag.edge_hashtag_to_media", "data.xdt_api__v1__feed__hashtag__media__connection.items", "data.shortcode_media"]:
                                container = body
                                for k in path.split("."): container = container.get(k) or container
                                if isinstance(container, dict) and "edges" in container:
                                    raw_buffer.extend([e.get("node", e) for e in container["edges"]])
                                elif isinstance(container, list):
                                    raw_buffer.extend(container)
                        except: pass

                page.on("response", on_response)

                while len(posts_collected) < CONFIG["max_posts_per_keyword"]:
                    await BehaviorEngine.scroll_like_human(page)
                    await asyncio.sleep(random.uniform(2, 5))
                    
                    # Validate & dedup
                    clean = self.validator.validate_and_dedup(raw_buffer)
                    posts_collected.extend(clean)
                    raw_buffer.clear()
                    
                    self.acc_mgr.record(acc, True)
                    error_rate = acc.fail_count / max(1, acc.used_count + acc.fail_count)
                    await self._adaptive_sleep(error_rate)
                    
                    # Checkpoint save
                    if len(posts_collected) % 50 == 0:
                        await self._save_checkpoint(keyword, posts_collected)
                        
                page.remove_listener("response", on_response)
                break
            except Exception as e:
                self.acc_mgr.record(acc, False)
                self.metrics["errors"] += 1
                logger.error(f"❌ Context error {acc.username}: {e}")
                await acc.context.close()
                await asyncio.sleep(10)
            finally:
                try: await acc.context.close()
                except: pass

        self.metrics["total"] += len(posts_collected)
        await self._save_jsonl(keyword, [p.model_dump() for p in posts_collected])
        return posts_collected

    async def _save_checkpoint(self, keyword: str, posts: List[PostModel]):
        cp = {"keyword": keyword, "count": len(posts), "ts": time.time()}
        async with aiofiles.open(self.checkpoint, "w") as f:
            await f.write(json.dumps(cp))
            
    async def _save_jsonl(self, keyword: str, data: List[Dict]):
        fp = Path(CONFIG["data_dir"]) / f"{keyword.replace(' ', '_')}.jsonl"
        async with aiofiles.open(fp, "a", encoding="utf-8") as f:
            for item in data:
                await f.write(json.dumps(item, ensure_ascii=False) + "\n")
        logger.info(f"💾 Saved {len(data)} posts to {fp.name}")

    async def run(self, keywords: List[str]):
        logger.info("🚀 Smart Instagram Scraper Started (2026 Architecture)")
        for kw in keywords:
            logger.info(f"🔍 Keyword: {kw}")
            await self._scrape_keyword(kw)
            await BehaviorEngine.human_delay(10)
        logger.info(f"✅ Done. Total: {self.metrics['total']} | Errors: {self.metrics['errors']}")

# =========================================================
# USAGE
# =========================================================
async def main():
    accounts = [
        {"username": "user1_ig", "password": "pass1"},
        {"username": "user2_ig", "password": "pass2"},
        {"username": "user3_ig", "password": "pass3"}
    ]
    keywords = ["pythonprogramming", "webdevelopment2026", "machinelearningtips"]
    
    scraper = SmartIGScraper(accounts)
    await scraper.run(keywords)

if __name__ == "__main__":
    asyncio.run(main())