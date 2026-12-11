import sys
# Force real-time line-by-line log flushing on Linux/GitHub Actions
sys.stdout.reconfigure(line_buffering=True)
sys.stderr.reconfigure(line_buffering=True)

from fastapi import FastAPI, HTTPException, BackgroundTasks
from patchright.async_api import async_playwright
import asyncio
import time
import random
import uvicorn
import os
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

# Global variables for dynamic config
TARGET_URLS = []
MASTER_DATA = {
    "status": "idle",
    "total_movies": 0,
    "categories": [],
    "movies": []
}


def extract_poster_url(img):
    """Return the first real HTTP(S) image URL, ignoring base64 placeholders."""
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


@app.on_event("startup")
async def startup_event():
    """Fetch the domain from Supabase on startup."""
    print("🔄 Fetching target domain from Supabase...", flush=True)
    try:
        response = supabase.table("config").select("value").eq("key", "target_domain").execute()
        if response.data:
            domain = response.data[0]["value"]
            global TARGET_URLS
            TARGET_URLS = [
                f"{domain}/genre/top-rated/",
                f"{domain}/genre/tv-shows/"
            ]
            MASTER_DATA["categories"] = [
                {"title": "2026 Releases", "url": TARGET_URLS[0]},
                {"title": "TV Shows", "url": TARGET_URLS[1]}
            ]
            print(f"✅ Domain loaded: {domain}", flush=True)
        else:
            print("⚠️ No domain found in config table.", flush=True)
    except Exception as e:
        print(f"❌ Failed to load domain from Supabase: {e}", flush=True)


async def extract_stream_link(page, movie_url):
    """Extracts the stream URL (and og:image poster fallback) from a movie page."""
    captured_url = None
    captured_referer = ""
    poster_fallback = None

    def handle_request(request):
        nonlocal captured_url, captured_referer
        if ".m3u8" in request.url and not captured_url:
            captured_url = request.url
            captured_referer = request.headers.get("referer", "")

    page.on("request", handle_request)

    try:
        print(f"  Navigating to {movie_url}", flush=True)
        await page.goto(movie_url, wait_until="domcontentloaded", timeout=60000)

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

        # Wait for the video player to fire the .m3u8 request
        for _ in range(15):
            if captured_url:
                break
            await page.wait_for_timeout(1000)
    except Exception as e:
        print(f"  ❌ Stream extraction failed: {e}", flush=True)
    finally:
        page.remove_listener("request", handle_request)

    return {
        "stream_url": captured_url,
        "referer": captured_referer or "https://speedostream1.com/",
        "extracted_at": int(time.time()) if captured_url else None,
        "poster": poster_fallback,
    }


async def crawl_specific_pages():
    global MASTER_DATA
    MASTER_DATA["status"] = "crawling"
    MASTER_DATA["movies"] = []

    print("🚀 STARTING CRAWL WITH PATCHRIGHT...", flush=True)

    # Fetch existing fresh movies from Supabase (under 2.5 hours old)
    existing_fresh = {}
    try:
        res = supabase.table("movies").select("url, stream_url, referer, extracted_at").execute()
        now = int(time.time())
        for row in (res.data or []):
            if row.get("stream_url") and row.get("extracted_at") and (now - row["extracted_at"] < FRESH_THRESHOLD):
                existing_fresh[row["url"]] = row
    except Exception as e:
        print(f"⚠️ Could not preload existing movies: {e}", flush=True)

    async with async_playwright() as p:
        browser = await p.chromium.launch(
            headless=False,
            channel="chrome"
        )
        context = await browser.new_context(no_viewport=True)
        page = await context.new_page()

        try:
            seen_movies = set()

            for target_url in TARGET_URLS:
                print(f"\n📂 Crawling Target: {target_url}", flush=True)

                await page.goto(target_url, wait_until="domcontentloaded", timeout=60000)
                await page.wait_for_timeout(2000)

                print("  ⏳ Waiting for movie grid...", flush=True)
                try:
                    await page.wait_for_selector("article, .ml-item, a[href*='Watch-online']", timeout=20000)
                    print("  ✅ Movie grid loaded successfully!", flush=True)
                except Exception:
                    print("  ⚠️ Movie grid took too long to load. Proceeding anyway...", flush=True)

                await page.wait_for_timeout(2000)
                html_content = await page.content()

                soup = BeautifulSoup(html_content, "html.parser")

                movies = []
                for a in soup.find_all("a"):
                    img = a.find("img")
                    if img and a.get("href") and "category" not in a["href"] and "page/" not in a["href"]:
                        title = a.get("title") or img.get("alt") or a.text.strip()
                        poster = extract_poster_url(img)
                        if title and len(title) > 2:
                            movies.append({
                                "title": title.strip(),
                                "url": a["href"],
                                "poster": poster
                            })

                print(f"     ✅ Found {len(movies)} movies on this page.", flush=True)

                for idx, m in enumerate(movies, 1):
                    if m["url"] not in seen_movies:
                        seen_movies.add(m["url"])

                        # Skip stream extraction if link is less than 2.5 hours old
                        if m["url"] in existing_fresh:
                            cached = existing_fresh[m["url"]]
                            m["stream_url"] = cached["stream_url"]
                            m["referer"] = cached["referer"]
                            m["extracted_at"] = cached["extracted_at"]
                            if m.get("poster"):
                                try:
                                    supabase.table("movies").update({"poster": m["poster"]}).eq("url", m["url"]).execute()
                                except Exception as e:
                                    print(f"  ⚠️ Failed to refresh poster for {m['title']}: {e}", flush=True)
                            MASTER_DATA["movies"].append(m)
                            print(f"     [{idx}/{len(movies)}] ⏭️ Skipping (fresh): {m['title']}", flush=True)
                            continue

                        print(f"     [{idx}/{len(movies)}] 🎯 Extracting Stream for: {m['title']}", flush=True)
                        stream_data = await extract_stream_link(page, m["url"])
                        m["stream_url"] = stream_data["stream_url"]
                        m["referer"] = stream_data["referer"]
                        m["extracted_at"] = stream_data["extracted_at"]
                        if not m.get("poster") and stream_data.get("poster"):
                            m["poster"] = stream_data["poster"]

                        MASTER_DATA["movies"].append(m)

                        try:
                            supabase.table("movies").upsert(m).execute()
                            status_icon = "✅" if m["stream_url"] else "⚠️ (No stream)"
                            print(f"     {status_icon} Saved: {m['title']}", flush=True)
                        except Exception as e:
                            print(f"  ⚠️ Failed to save {m['title']} to Supabase: {e}", flush=True)

                        await asyncio.sleep(random.uniform(1.0, 2.5))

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
        page = await context.new_page()

        stream_data = await extract_stream_link(page, movie_url)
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
