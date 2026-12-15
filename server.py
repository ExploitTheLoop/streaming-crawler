import sys

# Force real-time line-by-line log flushing on Linux/GitHub Actions.
try:
    sys.stdout.reconfigure(line_buffering=True)
    sys.stderr.reconfigure(line_buffering=True)
except (AttributeError, OSError):
    pass

import asyncio
import os
import random
import re
import time
from urllib.parse import urljoin, urlsplit

import uvicorn
from bs4 import BeautifulSoup
from dotenv import load_dotenv
from fastapi import BackgroundTasks, FastAPI, HTTPException
from patchright.async_api import async_playwright
from supabase import Client, create_client


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

load_dotenv()

SUPABASE_URL = os.environ.get("SUPABASE_URL")
SUPABASE_KEY = os.environ.get("SUPABASE_KEY")

if not SUPABASE_URL or not SUPABASE_KEY:
    raise ValueError("SUPABASE_URL and SUPABASE_KEY must be set in .env")

supabase: Client = create_client(SUPABASE_URL, SUPABASE_KEY)

app = FastAPI(title="Media Catalog API")

EXPIRY_LIMIT = 18000
FRESH_THRESHOLD = 9000  # Re-extract stream links older than 2.5 hours.

M3U8_RE = re.compile(
    r"""https?://[^\s"'<>\\]+\.m3u8[^\s"'<>\\]*""",
    re.IGNORECASE,
)

BLOCKED_AD_DOMAINS = (
    "doubleclick.net",
    "googlesyndication.com",
    "google-analytics.com",
    "googletagmanager.com",
    "agl002.online",
    "popads.net",
    "popcash.net",
    "exoclick.com",
    "adsterra.com",
    "profitablegate",
    "highperformanceformat",
    "onclickalgo",
    "monetag",
    "acscdn.com",
    "tsyndicate.com",
)

TARGET_DOMAIN = ""
TARGET_URLS = []

MASTER_DATA = {
    "status": "idle",
    "total_movies": 0,
    "categories": [],
    "movies": [],
}


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def extract_poster_url(img):
    """Return the first real HTTP(S) image URL, ignoring base64 placeholders."""
    if not img:
        return None

    for attr in (
        "data-lazy-src",
        "data-src",
        "data-original",
        "data-srcset",
        "srcset",
        "src",
    ):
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
    """Reject stream URLs explicitly tied to a runner IP (i != 0.0)."""
    if not url:
        return False

    match = re.search(r"[?&]i=([^&]+)", url)
    return not match or match.group(1) == "0.0"


def merge_categories(old_category, new_category):
    """
    Merge comma-separated category names without duplicates.

    The Supabase `category` column is expected to be TEXT/VARCHAR.
    """
    categories = []

    if isinstance(old_category, str) and old_category.strip():
        categories.extend(
            item.strip()
            for item in old_category.split(",")
            if item.strip()
        )
    elif isinstance(old_category, list):
        categories.extend(
            str(item).strip()
            for item in old_category
            if str(item).strip()
        )

    if isinstance(new_category, str) and new_category.strip():
        for item in new_category.split(","):
            item = item.strip()
            if item and item not in categories:
                categories.append(item)

    # Preserve order while removing any duplicates already in old_category.
    return ", ".join(dict.fromkeys(categories))


def get_origin(url: str) -> str:
    """Return scheme + host, suitable as a fallback Referer."""
    parts = urlsplit(url)
    if not parts.scheme or not parts.netloc:
        return ""
    return f"{parts.scheme}://{parts.netloc}/"


def safe_timestamp(value):
    try:
        return int(value) if value is not None else None
    except (TypeError, ValueError):
        return None


# ---------------------------------------------------------------------------
# Startup configuration
# ---------------------------------------------------------------------------

@app.on_event("startup")
async def startup_event():
    """Fetch the target domain from Supabase on startup."""
    global TARGET_DOMAIN, TARGET_URLS

    print("🔄 Fetching target domain from Supabase...", flush=True)

    try:
        response = (
            supabase.table("config")
            .select("value")
            .eq("key", "target_domain")
            .execute()
        )

        if not response.data:
            print("⚠️ No domain found in config table.", flush=True)
            return

        TARGET_DOMAIN = response.data[0]["value"].rstrip("/")

        TARGET_URLS = [
            f"{TARGET_DOMAIN}/genre/top-rated/",
            f"{TARGET_DOMAIN}/genre/tv-shows/",
            f"{TARGET_DOMAIN}/release-year/2026/",
            f"{TARGET_DOMAIN}/genre/web-series/",
            f"{TARGET_DOMAIN}/genre/dual-audio/",
            f"{TARGET_DOMAIN}/genre/erotic-movies/",
            f"{TARGET_DOMAIN}/series/",
        ]

        MASTER_DATA["categories"] = [
            {"title": "Trending movies", "url": TARGET_URLS[0]},
            {"title": "Hot Series", "url": TARGET_URLS[1]},
            {"title": "2026 release", "url": TARGET_URLS[2]},
            {"title": "webseries", "url": TARGET_URLS[3]},
            {"title": "Dual Audio Movies", "url": TARGET_URLS[4]},
            {"title": "Erotic Movies", "url": TARGET_URLS[5]},
            {"title": "English Series", "url": TARGET_URLS[6]},
        ]

        print(f"✅ Domain loaded: {TARGET_DOMAIN}", flush=True)

    except Exception as exc:
        print(f"❌ Failed to load domain from Supabase: {exc}", flush=True)


# ---------------------------------------------------------------------------
# Browser guards and stream extraction
# ---------------------------------------------------------------------------

async def configure_ad_and_popup_guards(context):
    """Close ad popups and abort known third-party ad/tracker requests."""

    def on_popup(popup):
        if len(context.pages) > 1:
            asyncio.create_task(popup.close())

    context.on("page", on_popup)

    async def route_handler(route):
        request_url = route.request.url.lower()

        if any(domain in request_url for domain in BLOCKED_AD_DOMAINS):
            await route.abort()
            return

        await route.continue_()

    await context.route("**/*", route_handler)


async def extract_m3u8_from_iframes(context, page, movie_url: str, html: str):
    """Inspect loaded frames and fetch iframe HTML for embedded M3U8 URLs."""

    for frame in page.frames:
        frame_url = frame.url or ""

        if (
            not frame_url.startswith(("http://", "https://"))
            or "youtube.com" in frame_url
            or "youtu.be" in frame_url
        ):
            continue

        try:
            frame_html = await frame.content()
            found = find_m3u8_in_text(frame_html)

            if found:
                return found, get_origin(frame_url)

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

        if (
            not low.startswith(("http://", "https://"))
            or "youtube" in low
            or "trailer" in (iframe.get("id") or "").lower()
        ):
            continue

        if src not in iframe_urls:
            iframe_urls.append(src)

    for embed_url in iframe_urls:
        try:
            response = await context.request.get(
                embed_url,
                headers={"Referer": movie_url},
                timeout=15000,
            )

            if response.ok:
                embed_html = await response.text()
                found = find_m3u8_in_text(embed_html)

                if found:
                    return found, get_origin(embed_url)

        except Exception:
            pass

    return None, None


async def extract_stream_link(context, movie_url: str):
    """Extract a stream URL and poster fallback using a fresh tab per movie."""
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
            print(
                f"  Navigating to {movie_url} (attempt {attempt + 1})",
                flush=True,
            )

            await page.goto(
                movie_url,
                wait_until="domcontentloaded",
                timeout=45000,
            )

            try:
                og_img = await page.locator(
                    'meta[property="og:image"]'
                ).get_attribute("content")

                if og_img:
                    og_img = og_img.strip()

                    if og_img.startswith("//"):
                        og_img = f"https:{og_img}"

                    if og_img.startswith(("http://", "https://")):
                        poster_fallback = og_img

            except Exception:
                pass

            # Allow the player and its iframe DOM to initialize.
            await page.wait_for_timeout(2000)
            page_html = await page.content()

            found_url, found_ref = await extract_m3u8_from_iframes(
                context,
                page,
                movie_url,
                page_html,
            )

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

        except Exception as exc:
            print(
                f"  ❌ Stream extraction error (attempt {attempt + 1}): {exc}",
                flush=True,
            )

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


# ---------------------------------------------------------------------------
# Movie listing parser
# ---------------------------------------------------------------------------

def parse_movie_cards(html_content: str):
    """Extract unique movie cards while excluding navigation/category pages."""
    soup = BeautifulSoup(html_content, "html.parser")
    cards = soup.select(".ml-item a, article a") or soup.find_all("a")

    movies = []
    seen = set()

    excluded_path_fragments = (
        "/category/",
        "/genre/",
        "/release-year/",
    )

    for anchor in cards:
        href = (anchor.get("href") or "").strip()

        if not href or href.startswith("#"):
            continue

        # Check the URL path rather than matching arbitrary query/text fragments.
        href_path = urlsplit(href).path.lower()

        if any(fragment in href_path for fragment in excluded_path_fragments):
            continue

        if re.search(r"/page/\d+(?:/|$)", href_path):
            continue

        img = anchor.find("img")
        if not img:
            continue

        title = (
            anchor.get("title")
            or img.get("alt")
            or anchor.get_text(" ", strip=True)
            or ""
        ).strip()

        poster = extract_poster_url(img)

        if title and len(title) > 2 and href not in seen:
            seen.add(href)
            movies.append(
                {
                    "title": title,
                    "url": href,
                    "poster": poster,
                }
            )

    return movies


# ---------------------------------------------------------------------------
# Supabase helpers
# ---------------------------------------------------------------------------

def preload_existing_movies():
    """
    Load existing rows once.

    Returns:
      existing_rows: all existing rows keyed by movie URL.
      existing_fresh: portable, sufficiently fresh stream rows.
    """
    existing_rows = {}
    existing_fresh = {}
    now = int(time.time())

    try:
        response = (
            supabase.table("movies")
            .select(
                "url, title, poster, category, stream_url, referer, extracted_at"
            )
            .execute()
        )

        for row in response.data or []:
            movie_url = row.get("url")
            if not movie_url:
                continue

            existing_rows[movie_url] = row
            extracted_at = safe_timestamp(row.get("extracted_at"))

            if (
                row.get("stream_url")
                and is_portable_stream_url(row["stream_url"])
                and extracted_at
                and now - extracted_at < FRESH_THRESHOLD
            ):
                existing_fresh[movie_url] = row

    except Exception as exc:
        print(f"⚠️ Could not preload existing movies: {exc}", flush=True)

    return existing_rows, existing_fresh


def update_movie_category(movie_url: str, category: str):
    """Update only the category column for an already-existing row."""
    try:
        (
            supabase.table("movies")
            .update({"category": category})
            .eq("url", movie_url)
            .execute()
        )
        return True

    except Exception as exc:
        print(
            f"⚠️ Category update failed for {movie_url}: {exc}",
            flush=True,
        )
        return False


# ---------------------------------------------------------------------------
# Main crawler
# ---------------------------------------------------------------------------

async def crawl_specific_pages():
    global MASTER_DATA

    if not TARGET_URLS or not MASTER_DATA["categories"]:
        MASTER_DATA["status"] = "error"
        print("❌ No target URLs configured. Check Supabase config.", flush=True)
        return

    MASTER_DATA["status"] = "crawling"
    MASTER_DATA["movies"] = []
    MASTER_DATA["total_movies"] = 0

    print("🚀 STARTING CRAWL WITH PATCHRIGHT...", flush=True)

    existing_rows, existing_fresh = preload_existing_movies()

    # Keep one in-memory record per movie URL. If the movie appears in more
    # than one listing, merge its categories rather than adding a duplicate.
    seen_movies = {}

    async with async_playwright() as playwright:
        browser = None

        try:
            browser = await playwright.chromium.launch(
                headless=False,
                channel="chrome",
            )

            context = await browser.new_context(no_viewport=True)
            await configure_ad_and_popup_guards(context)

            for target_url, category_info in zip(
                TARGET_URLS,
                MASTER_DATA["categories"],
            ):
                category_name = category_info["title"]

                print(
                    f"\n📂 Crawling category: {category_name} | {target_url}",
                    flush=True,
                )

                movies = []

                for nav_attempt in range(3):
                    list_page = await context.new_page()
                    html_content = ""
                    page_title = ""

                    try:
                        await list_page.goto(
                            target_url,
                            wait_until="domcontentloaded",
                            timeout=60000,
                        )

                        print("  ⏳ Waiting for movie grid...", flush=True)

                        try:
                            await list_page.wait_for_selector(
                                "article, .ml-item, a[href*='Watch-online']",
                                state="attached",
                                timeout=30000,
                            )
                            print(
                                "  ✅ Movie grid loaded successfully!",
                                flush=True,
                            )

                        except Exception:
                            print(
                                "  ⚠️ Movie grid took too long. Checking HTML...",
                                flush=True,
                            )

                        await list_page.wait_for_timeout(1500)
                        html_content = await list_page.content()
                        page_title = await list_page.title()

                    except Exception as exc:
                        print(
                            f"  ⚠️ Page load error on attempt "
                            f"{nav_attempt + 1}: {exc}",
                            flush=True,
                        )

                    finally:
                        await list_page.close()

                    movies = parse_movie_cards(html_content)

                    if not movies:
                        try:
                            response = await context.request.get(
                                target_url,
                                timeout=20000,
                            )

                            if response.ok:
                                movies = parse_movie_cards(
                                    await response.text()
                                )

                        except Exception:
                            pass

                    if movies:
                        break

                    print(
                        f"  ⚠️ Attempt {nav_attempt + 1} found 0 items "
                        f"(title='{page_title}'). Retrying...",
                        flush=True,
                    )
                    await asyncio.sleep(3)

                print(
                    f"  ✅ Found {len(movies)} movies in {category_name}.",
                    flush=True,
                )

                for index, movie in enumerate(movies, 1):
                    movie_url = movie["url"]

                    # Merge with any category already stored in Supabase.
                    old_row = existing_rows.get(movie_url) or {}
                    movie["category"] = merge_categories(
                        old_row.get("category"),
                        category_name,
                    )

                    # If this URL was already processed in another category,
                    # update the category field and don't extract it twice.
                    if movie_url in seen_movies:
                        previous_movie = seen_movies[movie_url]

                        merged_category = merge_categories(
                            previous_movie.get("category"),
                            category_name,
                        )

                        if merged_category != previous_movie.get("category"):
                            previous_movie["category"] = merged_category
                            update_movie_category(movie_url, merged_category)

                        print(
                            f"  [{index}/{len(movies)}] "
                            f"🏷️ Added category '{category_name}' to "
                            f"{movie['title']}",
                            flush=True,
                        )
                        continue

                    seen_movies[movie_url] = movie

                    # Fresh stream: reuse it, but still update category/poster.
                    if movie_url in existing_fresh:
                        cached = existing_fresh[movie_url]

                        movie["stream_url"] = cached["stream_url"]
                        movie["referer"] = cached.get("referer")
                        movie["extracted_at"] = cached.get("extracted_at")

                        # Avoid unnecessary Supabase writes when metadata
                        # has not changed since the row was preloaded.
                        update_payload = {}

                        if movie["category"] != cached.get("category"):
                            update_payload["category"] = movie["category"]

                        if (
                            movie.get("poster")
                            and movie.get("poster") != cached.get("poster")
                        ):
                            update_payload["poster"] = movie["poster"]

                        if update_payload:
                            try:
                                (
                                    supabase.table("movies")
                                    .update(update_payload)
                                    .eq("url", movie_url)
                                    .execute()
                                )
                                cached.update(update_payload)
                            except Exception as exc:
                                print(
                                    f"  ⚠️ Failed to update cached movie "
                                    f"{movie['title']}: {exc}",
                                    flush=True,
                                )

                        MASTER_DATA["movies"].append(movie)

                        print(
                            f"  [{index}/{len(movies)}] ⏭️ "
                            f"Skipping fresh stream: {movie['title']}",
                            flush=True,
                        )
                        continue

                    print(
                        f"  [{index}/{len(movies)}] 🎯 Extracting stream: "
                        f"{movie['title']}",
                        flush=True,
                    )

                    stream_data = await extract_stream_link(
                        context,
                        movie_url,
                    )

                    if stream_data["stream_url"]:
                        movie["stream_url"] = stream_data["stream_url"]
                        movie["referer"] = stream_data["referer"]
                        movie["extracted_at"] = stream_data["extracted_at"]

                        if not movie.get("poster") and stream_data.get("poster"):
                            movie["poster"] = stream_data["poster"]

                        try:
                            supabase.table("movies").upsert(movie).execute()
                            print(
                                f"  ✅ Saved: {movie['title']} "
                                f"[{movie['category']}]",
                                flush=True,
                            )

                            # Keep the in-memory cache in sync for later
                            # duplicate/category handling during this run.
                            existing_rows[movie_url] = movie

                        except Exception as exc:
                            print(
                                f"  ⚠️ Failed to save {movie['title']}: {exc}",
                                flush=True,
                            )

                        MASTER_DATA["movies"].append(movie)

                    else:
                        previous = existing_rows.get(movie_url)

                        if previous and previous.get("stream_url"):
                            # Never replace a previously working stream URL
                            # with NULL just because this extraction failed.
                            movie["stream_url"] = previous["stream_url"]
                            movie["referer"] = previous.get("referer")
                            movie["extracted_at"] = previous.get("extracted_at")

                            if not movie.get("poster") and previous.get("poster"):
                                movie["poster"] = previous["poster"]

                            update_payload = {
                                "category": movie["category"],
                            }

                            if movie.get("poster"):
                                update_payload["poster"] = movie["poster"]

                            try:
                                (
                                    supabase.table("movies")
                                    .update(update_payload)
                                    .eq("url", movie_url)
                                    .execute()
                                )
                            except Exception as exc:
                                print(
                                    f"  ⚠️ Failed to update metadata for "
                                    f"{movie['title']}: {exc}",
                                    flush=True,
                                )

                            print(
                                f"  ⚠️ Extraction missed; kept previous "
                                f"stream: {movie['title']}",
                                flush=True,
                            )

                        else:
                            movie["stream_url"] = None
                            movie["referer"] = None
                            movie["extracted_at"] = None

                            if not movie.get("poster") and stream_data.get("poster"):
                                movie["poster"] = stream_data["poster"]

                            try:
                                supabase.table("movies").upsert(movie).execute()
                                print(
                                    f"  ⚠️ No stream; saved metadata: "
                                    f"{movie['title']}",
                                    flush=True,
                                )
                                existing_rows[movie_url] = movie

                            except Exception as exc:
                                print(
                                    f"  ⚠️ Failed to save metadata for "
                                    f"{movie['title']}: {exc}",
                                    flush=True,
                                )

                        MASTER_DATA["movies"].append(movie)

                    await asyncio.sleep(random.uniform(0.5, 1.2))

        except Exception as exc:
            MASTER_DATA["status"] = "error"
            print(f"❌ Critical crawler error: {exc}", flush=True)

        finally:
            if browser:
                await browser.close()

            MASTER_DATA["total_movies"] = len(MASTER_DATA["movies"])

            if MASTER_DATA["status"] != "error":
                MASTER_DATA["status"] = "completed"

            print(
                f"\n🏁 CRAWL FINISHED! Processed "
                f"{MASTER_DATA['total_movies']} unique movies.",
                flush=True,
            )


# ---------------------------------------------------------------------------
# API endpoints
# ---------------------------------------------------------------------------

@app.get("/start_crawl")
async def start_crawl(background_tasks: BackgroundTasks):
    if MASTER_DATA["status"] == "crawling":
        return {
            "status": "already_running",
            "message": "Crawler is already running.",
        }

    background_tasks.add_task(crawl_specific_pages)

    return {
        "status": "started",
        "message": "Crawl started. Check terminal logs.",
    }


@app.get("/data")
def get_data():
    try:
        response = supabase.table("movies").select("*").execute()
        db_movies = response.data or []

        current_time = int(time.time())

        for movie in db_movies:
            extracted_at = safe_timestamp(movie.get("extracted_at"))

            if movie.get("stream_url") and extracted_at:
                if current_time - extracted_at > EXPIRY_LIMIT:
                    movie["stream_url"] = None
                    movie["referer"] = None
                    movie["extracted_at"] = None

        MASTER_DATA["movies"] = db_movies
        MASTER_DATA["total_movies"] = len(db_movies)

        return MASTER_DATA

    except Exception as exc:
        print(f"❌ Failed to fetch data from Supabase: {exc}", flush=True)
        raise HTTPException(status_code=500, detail="Database error")


@app.get("/stream")
async def get_stream(movie_url: str):
    print(f"🔍 Extracting fresh stream for: {movie_url}", flush=True)

    browser = None

    try:
        async with async_playwright() as playwright:
            browser = await playwright.chromium.launch(
                headless=False,
                channel="chrome",
            )

            context = await browser.new_context(no_viewport=True)
            await configure_ad_and_popup_guards(context)

            stream_data = await extract_stream_link(context, movie_url)

    except Exception as exc:
        print(f"❌ Stream endpoint error: {exc}", flush=True)
        raise HTTPException(status_code=500, detail="Stream extraction failed")

    finally:
        if browser:
            await browser.close()

    if not stream_data["stream_url"]:
        raise HTTPException(status_code=404, detail="Stream not found")

    update_payload = {
        "stream_url": stream_data["stream_url"],
        "referer": stream_data["referer"],
        "extracted_at": stream_data["extracted_at"],
    }

    if stream_data.get("poster"):
        update_payload["poster"] = stream_data["poster"]

    try:
        (
            supabase.table("movies")
            .update(update_payload)
            .eq("url", movie_url)
            .execute()
        )
        print("💾 Updated fresh stream in Supabase.", flush=True)

    except Exception as exc:
        print(f"⚠️ Failed to update fresh stream in DB: {exc}", flush=True)

    return {
        "status": "success",
        "stream_url": stream_data["stream_url"],
        "referer": stream_data["referer"],
        "extracted_at": stream_data["extracted_at"],
    }


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000)
