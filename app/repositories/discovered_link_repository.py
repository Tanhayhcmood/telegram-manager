from sqlalchemy import select, func
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.discovered_link import DiscoveredLink, LinkStatus
from .base import BaseRepository


class DiscoveredLinkRepository(BaseRepository[DiscoveredLink]):
    def __init__(self, session: AsyncSession) -> None:
        super().__init__(DiscoveredLink, session)

    async def get_by_link(self, link: str) -> DiscoveredLink | None:
        result = await self._session.execute(
            select(DiscoveredLink).where(DiscoveredLink.link == link)
        )
        return result.scalar_one_or_none()

    async def exists(self, link: str) -> bool:
        return await self.get_by_link(link) is not None

    async def get_pending(self, limit: int = 50) -> list[DiscoveredLink]:
        """Return the oldest pending links first for bounded recovery scans."""
        result = await self._session.execute(
            select(DiscoveredLink)
            .where(DiscoveredLink.status == LinkStatus.PENDING)
            .order_by(DiscoveredLink.discovered_at.asc(), DiscoveredLink.id.asc())
            .limit(max(1, limit))
        )
        return list(result.scalars().all())

    async def count_by_status(self, status: LinkStatus) -> int:
        result = await self._session.execute(
            select(func.count())
            .select_from(DiscoveredLink)
            .where(DiscoveredLink.status == status)
        )
        return result.scalar_one()

    async def register(self, link: str, source: str) -> tuple[DiscoveredLink, bool]:
        existing = await self.get_by_link(link)
        if existing is not None:
            return existing, False
        record = DiscoveredLink(
            link=link,
            canonical_key=link,
            source=source,
            status=LinkStatus.PENDING,
        )
        self._session.add(record)
        await self._session.flush()
        await self._session.refresh(record)
        return record, True
