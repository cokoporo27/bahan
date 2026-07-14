import httpx

from src.logs import logger


class Drachin:
    """Scraper untuk Drachin Reborn API (Drama China streaming).

    API base: https://android2024.my.id/stream/drachin/masterstream/api/
    Endpoint: api.php dengan parameter api_key + action endpoint.
    """

    BASE_URL = "https://android2024.my.id/stream/drachin/masterstream/api/"
    API_KEY = "cda11X92DgQqm6WaBuL4EconwZ7Aezi0F3rYKtjCSN1fsTV8Hl"

    def __init__(self):
        self.headers = {
            "User-Agent": "Android News App",
            "Data-Agent": "Android News App",
            "Cache-Control": "max-age=0",
        }
        self.default_params = {
            "api_key": self.API_KEY,
        }

    async def _req(self, endpoint: str, **params) -> dict | None:
        try:
            query_params = {**self.default_params, endpoint: "", **params}
            async with httpx.AsyncClient(headers=self.headers, timeout=30) as client:
                response = await client.get(
                    f"{self.BASE_URL}api.php", params=query_params
                )
                return response.json()
        except Exception as e:
            logger.error(f"❌ Drachin request error [{endpoint}]: {e}")
            return None

    async def recent(self, page: int = 1, count: int = 10) -> dict | None:
        return await self._req("get_recent_posts", page=page, count=count)

    async def videos(self, page: int = 1, count: int = 10) -> dict | None:
        return await self._req("get_video_posts", page=page, count=count)

    async def categories(self) -> dict | None:
        return await self._req("get_category_index")

    async def category(self, id: int, page: int = 1, count: int = 10) -> dict | None:
        return await self._req("get_category_posts", id=id, page=page, count=count)

    async def detail(self, id: int) -> dict | None:
        return await self._req("get_news_detail", id=id)

    async def search(self, query: str, page: int = 1, count: int = 10) -> dict | None:
        return await self._req("get_search_results", search=query, page=page, count=count)

    async def search_rtl(self, query: str, page: int = 1, count: int = 10) -> dict | None:
        return await self._req("get_search_results_rtl", search=query, page=page, count=count)

    async def comments(self, nid: int) -> dict | None:
        return await self._req("get_comments", nid=nid)


drachin = Drachin()


__all__ = [
    "Drachin",
    "drachin",
]
