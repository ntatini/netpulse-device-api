import asyncio
import os

from sqlalchemy import ForeignKey, String, delete, select, update
from sqlalchemy.ext.asyncio import AsyncAttrs, async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship, selectinload


DATABASE_URL = os.getenv(
    "DATABASE_URL", "sqlite+aiosqlite:///./netpulse_sqlalchemy_lab.db"
)


class Base(AsyncAttrs, DeclarativeBase):
    pass


class DeviceNode(Base):
    __tablename__ = "device_nodes"

    id: Mapped[int] = mapped_column(primary_key=True)
    hostname: Mapped[str] = mapped_column(String(100), unique=True, nullable=False)
    ip_address: Mapped[str] = mapped_column(String(45), nullable=False)
    status: Mapped[str] = mapped_column(String(20), default="ACTIVE", nullable=False)
    alerts: Mapped[list["AlertEvent"]] = relationship(
        back_populates="device", cascade="all, delete-orphan", lazy="raise"
    )


class AlertEvent(Base):
    __tablename__ = "alert_events"

    id: Mapped[int] = mapped_column(primary_key=True)
    device_id: Mapped[int] = mapped_column(
        ForeignKey("device_nodes.id", ondelete="CASCADE"), nullable=False
    )
    severity: Mapped[str] = mapped_column(String(20), nullable=False)
    message: Mapped[str] = mapped_column(String(255), nullable=False)
    device: Mapped[DeviceNode] = relationship(back_populates="alerts")


async def run_lab() -> None:
    engine = create_async_engine(DATABASE_URL, echo=False)
    session_factory = async_sessionmaker(engine, expire_on_commit=False)

    try:
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)

        async with session_factory.begin() as db:
            previous_node_id = select(DeviceNode.id).where(
                DeviceNode.hostname == "core-rtr-01"
            )
            await db.execute(
                delete(AlertEvent).where(AlertEvent.device_id.in_(previous_node_id))
            )
            await db.execute(
                delete(DeviceNode).where(DeviceNode.hostname == "core-rtr-01")
            )

            node = DeviceNode(hostname="core-rtr-01", ip_address="10.10.1.1")
            db.add(node)
            await db.flush()
            node_id = node.id
            print(f"Created {node.hostname} with id={node_id} (transaction still open)")
            db.add(
                AlertEvent(
                    device_id=node.id, severity="INFO", message="Onboarded"
                )
            )

        async with session_factory() as db:
            node = await db.get(DeviceNode, node_id)
            print(f"Read by primary key: {node.hostname if node else 'not found'}")

            node = (
                await db.execute(
                    select(DeviceNode).where(DeviceNode.hostname == "core-rtr-01")
                )
            ).scalar_one_or_none()
            print(f"Read by hostname: {node.hostname if node else 'not found'}")

        async with session_factory() as db:
            stmt = (
                select(DeviceNode)
                .options(selectinload(DeviceNode.alerts))
                .where(DeviceNode.status == "ACTIVE")
                .order_by(DeviceNode.id.desc())
                .offset(0)
                .limit(50)
            )
            nodes = (await db.execute(stmt)).scalars().all()
            for node in nodes:
                print(
                    f"Eager-loaded {node.hostname}: "
                    f"{[alert.message for alert in node.alerts]}"
                )

        async with session_factory() as db:
            await db.execute(
                update(DeviceNode)
                .where(DeviceNode.id == node_id)
                .values(status="MAINTENANCE")
            )
            await db.commit()

        async with session_factory() as db:
            node = await db.get(DeviceNode, node_id)
            print(f"Updated status: {node.status if node else 'not found'}")
            await db.execute(delete(AlertEvent).where(AlertEvent.device_id == node_id))
            await db.execute(delete(DeviceNode).where(DeviceNode.id == node_id))
            await db.commit()
            print(f"Deleted device id={node_id}")
    finally:
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(run_lab())