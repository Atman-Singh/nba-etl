import httpx
import asyncio

class Client:

    def __init__(self, timeout=30, concurrency=5):
        self.client = httpx.AsyncClient(timeout=timeout)
        self.semaphore = asyncio.Semaphore(concurrency)

    async def fetch(self, url):
        async with self.semaphore:
            response = await self.client.get(url)
            response.raise_for_status()
            return response.json()

    async def close(self):
        await self.client.aclose()


