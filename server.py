import sys
# Force real-time line-by-line log flushing on Linux/GitHub Actions
sys.stdout.reconfigure(line_buffering=True)
sys.stderr.reconfigure(line_buffering=True)

from fastapi import FastAPI, HTTPException, BackgroundTasks
from patchright.async_api import async_playwright
import asyncio
import re
import time
import random
import uvicorn
import os
from urllib.parse import urljoin
from bs4 import BeautifulSoup
from supabase import create_client, Client
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

app = FastAPI()

# Initialize Supabase
SUPABASE_URL = os.environ.get("SUPABASE_URL")
SUPABASE_KEY = os.environ.get("SUPABASE_KEY")
if not SUPABASE_URL or not SUPABASE_KEY:
    raise ValueError("SUPABASE_URL and SUPABASE_KEY must be set in .env")
supabase: Client = create_client(SUPABASE_URL, SUPABASE_KEY)

EXPIRY_LIMIT = 18000
FRESH_THRESHOLD = 9000  # 2.5 hours (ensures 4-hour cron refreshes all 6-hour links)

M3U8_RE = re.compile(r'https?://[^\s"\'<>\\]+\.m3u8[^\s"\'<>\\]*', re.I)

# Known ad/tracker hosts that slow down Chrome under xvfb without helping extraction
BLOCKED_AD_DOMAINS = (
    "doubleclick.net", "googlesyndication.com", "google-analytics.com",
    "googletagmanager.com", "agl002.online", "popads.net", "popcash.net",
    "exoclick.com", "adsterra.com", "profitablegate", "highperformanceformat",
    "onclickalgo", "monetag", "acscdn.com", "tsyndicate.com",
)

# Global variables for dynamic config
TARGET_DOMAIN = ""
TARGET_URLS = []
MASTER_DATA = {
    "status": "idle",
    "total_movies": 0,
    "categories": [],
    "movies": []
}


def extract_poster_url(img):
    """Return the first real HTTP(S) image URL, ignoring base64 placeholders."""
    if not img:
        return None
    for attr in ("data-lazy-src", "data-src", "data-original", "data-srcset", "srcset", "src"):
        raw = img.get(attr)
        if not raw:
            continue
        candidate = raw.strip().split(",")[0].strip().split(" ")[0].strip()
        if candidate.startswith("//"):
            candidate = f"https:{candidate}"
        if candidate.startswith(("http://", "https://")):
            return candidate
    return None


def find_m3u8_in_text(text: str):
    if not text:
        return None
    cleaned = text.replace("\\/", "/")
    match = M3U8_RE.search(cleaned)
    return match.group(0) if match else None


def is_portable_stream_url(url: str) -> bool:
    """Return True if the stream URL is not locked to a crawler runner IP (i=0.0 or no i= param)."""
    if not url:
        return False
    m = re.search(r'[?&]i=([^&]+)', url)
    return not m or m.group(1) == "0.0"


@app.on_event("startup")
async def startup_event():
    """Fetch the domain from Supabase on startup."""
    print("🔄 Fetching target domain from Supabase...", flush=True)
    try:
        response = supabase.table("config").select("value").eq("key", "target_domain").execute()
        if response.data:
            global TARGET_DOMAIN, TARGET_URLS
            TARGET_DOMAIN = response.data[0]["value"].rstrip("/")
            TARGET_URLS = [
                f"{TARGET_DOMAIN}/genre/top-rated/",
                f"{TARGET_DOMAIN}/genre/tv-shows/",
                f"{TARGET_DOMAIN}/release-year/2026/",
                f"{TARGET_DOMAIN}/genre/web-series/",
                f"{TARGET_DOMAIN}/genre/dual-audio/",
            ]
            MASTER_DATA["categories"] = [
                {"title": "Trending movies", "url": TARGET_URLS[0]},
                {"title": "TV Shows", "url": TARGET_URLS[1]},
                {"title": "2026 release", "url": TARGET_URLS[2]},
                {"title": "webseries", "url": TARGET_URLS[3]},
                {"title": "dual audio", "url": TARGET_URLS[4]},
            ]
            print(f"✅ Domain loaded: {TARGET_DOMAIN}", flush=True)
        else:
            print("⚠️ No domain found in config table.", flush=True)
    except Exception as e:
        print(f"❌ Failed to load domain from Supabase: {e}", flush=True)


async def configure_ad_and_popup_guards(context):
    """Close ad popups automatically and abort heavy third-party ad requests."""
    def on_popup(popup):
        if len(context.pages) > 1:
            asyncio.create_task(popup.close())

    context.on("page", on_popup)

    async def route_handler(route):
        url_low = route.request.url.lower()
        if any(bad in url_low for bad in BLOCKED_AD_DOMAINS):
            await route.abort()
            return
        await route.continue_()

    await context.route("**/*", route_handler)


async def extract_m3u8_from_iframes(context, page, movie_url: str, html: str):
    """Check loaded frames and fetch player iframe URLs directly for embedded .m3u8."""
    for frame in page.frames:
        frame_url = frame.url or ""
        if not frame_url.startswith("http") or "youtube.com" in frame_url or "youtu.be" in frame_url:
            continue
        try:
            frame_html = await frame.content()
            found = find_m3u8_in_text(frame_html)
            if found:
                referer = f"{frame_url.split('/')[0]}//{frame_url.split('/')[2]}/"
                return found, referer
        except Exception:
            pass

    soup = BeautifulSoup(html, "html.parser")
    iframe_urls = []
    for iframe in soup.find_all("iframe"):
        src = (iframe.get("src") or iframe.get("data-src") or "").strip()
        if not src:
            continue
        if src.startswith("//"):
            src = f"https:{src}"
        elif src.startswith("/"):
            src = urljoin(movie_url, src)
        low = src.lower()
        if not low.startswith(("http://", "https://")) or "youtube" in low or "trailer" in (iframe.get("id") or "").lower():
            continue
        if src not in iframe_urls:
            iframe_urls.append(src)

    for embed_url in iframe_urls:
        try:
            resp = await context.request.get(
                embed_url,
                headers={"Referer": movie_url},
                timeout=15000,
            )
            if resp.ok:
                embed_html = await resp.text()
                found = find_m3u8_in_text(embed_html)
                if found:
                    referer = f"{embed_url.split('/')[0]}//{embed_url.split('/')[2]}/"
                    return found, referer
        except Exception:
            pass

    return None, None


async def extract_stream_link(context, movie_url: str):
    """Extracts the stream URL (and og:image poster fallback) using a fresh tab per movie."""
    poster_fallback = None
    for attempt in range(2):
        page = await context.new_page()
        captured_url = None
        captured_referer = ""

        def handle_request(request):
            nonlocal captured_url, captured_referer
            if ".m3u8" in request.url.lower() and not captured_url:
                captured_url = request.url
                captured_referer = request.headers.get("referer", "")

        page.on("request", handle_request)

        try:
            print(f"  Navigating to {movie_url} (attempt {attempt + 1})", flush=True)
            await page.goto(movie_url, wait_until="domcontentloaded", timeout=45000)

            try:
                og_img = await page.locator('meta[property="og:image"]').get_attribute("content")
                if og_img:
                    og_img = og_img.strip()
                    if og_img.startswith("//"):
                        og_img = f"https:{og_img}"
                    if og_img.startswith(("http://", "https://")):
                        poster_fallback = og_img
            except Exception:
                pass

            # Wait briefly for page DOM/iframes, then check embeds directly (prefers portable i=0.0 URLs)
            await page.wait_for_timeout(2000)
            page_html = await page.content()
            found_url, found_ref = await extract_m3u8_from_iframes(context, page, movie_url, page_html)
            if found_url and is_portable_stream_url(found_url):
                return {
                    "stream_url": found_url,
                    "referer": found_ref or "https://speedostream1.com/",
                    "extracted_at": int(time.time()),
                    "poster": poster_fallback,
                }

            for _ in range(10):
                if captured_url and is_portable_stream_url(captured_url):
                    break
                await page.wait_for_timeout(1000)

            best_url = None
            best_ref = None
            if captured_url and is_portable_stream_url(captured_url):
                best_url, best_ref = captured_url, captured_referer
            elif found_url:
                best_url, best_ref = found_url, found_ref
            elif captured_url:
                best_url, best_ref = captured_url, captured_referer

            if best_url:
                return {
                    "stream_url": best_url,
                    "referer": best_ref or "https://speedostream1.com/",
                    "extracted_at": int(time.time()),
                    "poster": poster_fallback,
                }
        except Exception as e:
            print(f"  ❌ Stream extraction error (attempt {attempt + 1}): {e}", flush=True)
        finally:
            try:
                page.remove_listener("request", handle_request)
            except Exception:
                pass
            await page.close()

        await asyncio.sleep(1.5)

    return {
        "stream_url": None,
        "referer": None,
        "extracted_at": None,
        "poster": poster_fallback,
    }


def parse_movie_cards(html_content: str):
    """Extract unique movie cards cleanly from YoMovies grid items."""
    soup = BeautifulSoup(html_content, "html.parser")
    cards = soup.select(".ml-item a, article a") or soup.find_all("a")
    movies = []
    seen = set()
    for a in cards:
        href = (a.get("href") or "").strip()
        if not href or "category" in href or "page/" in href or "/genre/" in href or href.startswith("#"):
            continue
        img = a.find("img")
        if not img:
            continue
        title = (a.get("title") or img.get("alt") or a.get_text(" ", strip=True) or "").strip()
        poster = extract_poster_url(img)
        if title and len(title) > 2 and href not in seen:
            seen.add(href)
            movies.append({"title": title, "url": href, "poster": poster})
    return movies


async def crawl_specific_pages():
    global MASTER_DATA
    MASTER_DATA["status"] = "crawling"
    MASTER_DATA["movies"] = []

    print("🚀 STARTING CRAWL WITH PATCHRIGHT...", flush=True)

    # Load ALL existing rows so we never overwrite a working link with NULL on transient failure
    existing_rows = {}
    existing_fresh = {}
    try:
        res = supabase.table("movies").select("url, title, poster, stream_url, referer, extracted_at").execute()
        now = int(time.time())
        for row in (res.data or []):
            existing_rows[row["url"]] = row
            if (
                row.get("stream_url")
                and is_portable_stream_url(row["stream_url"])
                and row.get("extracted_at")
                and (now - row["extracted_at"] < FRESH_THRESHOLD)
            ):
                existing_fresh[row["url"]] = row
    except Exception as e:
        print(f"⚠️ Could not preload existing movies: {e}", flush=True)

    async with async_playwright() as p:
        browser = await p.chromium.launch(
            headless=False,
            channel="chrome"
        )
        context = await browser.new_context(no_viewport=True)
        await configure_ad_and_popup_guards(context)

        try:
            seen_movies = set()

            for target_url in TARGET_URLS:
                print(f"\n📂 Crawling Target: {target_url}", flush=True)
                movies = []
                for nav_attempt in range(3):
                    list_page = await context.new_page()
                    html_content = ""
                    page_title = ""
                    try:
                        await list_page.goto(target_url, wait_until="domcontentloaded", timeout=60000)
                        print("  ⏳ Waiting for movie grid...", flush=True)
                        try:
                            await list_page.wait_for_selector(
                                "article, .ml-item, a[href*='Watch-online']",
                                state="attached",
                                timeout=30000,
                            )
                            print("  ✅ Movie grid loaded successfully!", flush=True)
                        except Exception:
                            print("  ⚠️ Movie grid took too long to load. Checking HTML...", flush=True)

                        await list_page.wait_for_timeout(1500)
                        html_content = await list_page.content()
                        page_title = await list_page.title()
                    except Exception as e:
                        print(f"  ⚠️ Page load error on attempt {nav_attempt + 1}: {e}", flush=True)
                    finally:
                        await list_page.close()

                    movies = parse_movie_cards(html_content)
                    if not movies:
                        try:
                            resp = await context.request.get(target_url, timeout=20000)
                            if resp.ok:
                                movies = parse_movie_cards(await resp.text())
                        except Exception:
                            pass

                    if movies:
                        break
                    print(f"  ⚠️ Attempt {nav_attempt + 1} found 0 items (title='{page_title}'). Retrying...", flush=True)
                    await asyncio.sleep(3)

                print(f"     ✅ Found {len(movies)} movies on this page.", flush=True)

                for idx, m in enumerate(movies, 1):
                    if m["url"] in seen_movies:
                        continue
                    seen_movies.add(m["url"])

                    # Skip stream extraction if link is less than 2.5 hours old
                    if m["url"] in existing_fresh:
                        cached = existing_fresh[m["url"]]
                        m["stream_url"] = cached["stream_url"]
                        m["referer"] = cached["referer"]
                        m["extracted_at"] = cached["extracted_at"]
                        if m.get("poster") and m["poster"] != cached.get("poster"):
                            try:
                                supabase.table("movies").update({"poster": m["poster"]}).eq("url", m["url"]).execute()
                            except Exception as e:
                                print(f"  ⚠️ Failed to refresh poster for {m['title']}: {e}", flush=True)
                        MASTER_DATA["movies"].append(m)
                        print(f"     [{idx}/{len(movies)}] ⏭️ Skipping (fresh): {m['title']}", flush=True)
                        continue

                    print(f"     [{idx}/{len(movies)}] 🎯 Extracting Stream for: {m['title']}", flush=True)
                    stream_data = await extract_stream_link(context, m["url"])

                    if stream_data["stream_url"]:
                        m["stream_url"] = stream_data["stream_url"]
                        m["referer"] = stream_data["referer"]
                        m["extracted_at"] = stream_data["extracted_at"]
                        if not m.get("poster") and stream_data.get("poster"):
                            m["poster"] = stream_data["poster"]

                        MASTER_DATA["movies"].append(m)
                        try:
                            supabase.table("movies").upsert(m).execute()
                            print(f"     ✅ Saved: {m['title']}", flush=True)
                        except Exception as e:
                            print(f"  ⚠️ Failed to save {m['title']} to Supabase: {e}", flush=True)
                    else:
                        prev = existing_rows.get(m["url"])
                        if prev and prev.get("stream_url"):
                            m["stream_url"] = prev["stream_url"]
                            m["referer"] = prev.get("referer")
                            m["extracted_at"] = prev.get("extracted_at")
                            if m.get("poster") and m["poster"] != prev.get("poster"):
                                try:
                                    supabase.table("movies").update({"poster": m["poster"]}).eq("url", m["url"]).execute()
                                except Exception:
                                    pass
                            print(f"     ⚠️ Extraction missed, kept previous stream in DB: {m['title']}", flush=True)
                        else:
                            m["stream_url"] = None
                            m["referer"] = None
                            m["extracted_at"] = None
                            if not m.get("poster") and stream_data.get("poster"):
                                m["poster"] = stream_data["poster"]
                            try:
                                supabase.table("movies").upsert(m).execute()
                            except Exception:
                                pass
                            print(f"     ⚠️ (No stream) Saved metadata only: {m['title']}", flush=True)
                        MASTER_DATA["movies"].append(m)

                    await asyncio.sleep(random.uniform(0.5, 1.2))

        except Exception as e:
            print(f"❌ Critical Crawler Error: {e}", flush=True)
        finally:
            await browser.close()
            MASTER_DATA["total_movies"] = len(MASTER_DATA["movies"])
            MASTER_DATA["status"] = "completed"
            print(f"\n🏁 CRAWL COMPLETED! Processed {len(MASTER_DATA['movies'])} movies.", flush=True)


@app.get("/start_crawl")
async def start_crawl(background_tasks: BackgroundTasks):
    if MASTER_DATA["status"] == "crawling":
        return {"message": "Crawler is already running!"}
    background_tasks.add_task(crawl_specific_pages)
    return {"status": "started", "message": "Crawl started. Check terminal."}


@app.get("/data")
def get_data():
    try:
        response = supabase.table("movies").select("*").execute()
        db_movies = response.data

        current_time = int(time.time())
        for movie in db_movies:
            if movie.get("stream_url") and movie.get("extracted_at"):
                if current_time - movie["extracted_at"] > EXPIRY_LIMIT:
                    movie["stream_url"] = None
                    movie["referer"] = None
                    movie["extracted_at"] = None

        MASTER_DATA["movies"] = db_movies
        MASTER_DATA["total_movies"] = len(db_movies)
        return MASTER_DATA
    except Exception as e:
        print(f"❌ Failed to fetch data from Supabase: {e}", flush=True)
        raise HTTPException(status_code=500, detail="Database error")


@app.get("/stream")
async def get_stream(movie_url: str):
    print(f"🔍 Extracting fresh stream for: {movie_url}", flush=True)

    async with async_playwright() as p:
        browser = await p.chromium.launch(headless=False, channel="chrome")
        context = await browser.new_context(no_viewport=True)
        await configure_ad_and_popup_guards(context)

        stream_data = await extract_stream_link(context, movie_url)
        await browser.close()

        if stream_data["stream_url"]:
            update_payload = {
                "stream_url": stream_data["stream_url"],
                "referer": stream_data["referer"],
                "extracted_at": stream_data["extracted_at"]
            }
            if stream_data.get("poster"):
                update_payload["poster"] = stream_data["poster"]

            try:
                supabase.table("movies").update(update_payload).eq("url", movie_url).execute()
                print("💾 Updated fresh stream in Supabase.", flush=True)
            except Exception as e:
                print(f"⚠️ Failed to update fresh stream in DB: {e}", flush=True)

            return {
                "status": "success",
                "stream_url": stream_data["stream_url"],
                "referer": stream_data["referer"],
                "extracted_at": stream_data["extracted_at"]
            }
        else:
            raise HTTPException(status_code=404, detail="Stream not found")


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000)
