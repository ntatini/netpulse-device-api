import asyncio
from contextlib import asynccontextmanager
from collections.abc import AsyncIterator

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import RedirectResponse

from app.db.collections import ensure_indexes
from app.db.mongo import close_mongo_client
from app.repositories.mongo_device_repository import MongoDeviceRepository
from app.repositories.mysql_device_repository import MySQLDeviceRepository
from app.routes.devices import repository, router as devices_router


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
	try:
		if isinstance(repository, MongoDeviceRepository):
			await asyncio.to_thread(ensure_indexes, repository.database)
		yield
	finally:
		if isinstance(repository, MySQLDeviceRepository):
			repository.close()
		close_mongo_client()


app = FastAPI(title="Device API", lifespan=lifespan)
app.add_middleware(
	CORSMiddleware,
	allow_origins=["http://localhost:5173"],
	allow_credentials=True,
	allow_methods=["*"],
	allow_headers=["*"],
)
app.include_router(devices_router)


@app.get("/", include_in_schema=False)
async def root() -> RedirectResponse:
       return RedirectResponse(url="/docs")