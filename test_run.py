import asyncio
from server import startup_event, crawl_specific_pages

async def main():
    await startup_event()
    await crawl_specific_pages()

if __name__ == "__main__":
    asyncio.run(main())