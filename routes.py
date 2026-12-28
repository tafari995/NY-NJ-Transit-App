import asyncio
import os
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, APIRouter, Request
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from sqlalchemy import text

import db
import transit_general
import transit_alerts
import path_arrivals
import lirr_arrivals
import mnr_arrivals
import subway_arrivals
import njt_arrivals


def _wait_for_db(retries: int = 20, delay: float = 1.5) -> None:
    for attempt in range(retries):
        try:
            with db.engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            return
        except Exception:
            if attempt == retries - 1:
                raise
            print(f"[startup] Waiting for database ({attempt + 1}/{retries})...")
            time.sleep(delay)


def _fast_startup() -> None:
    _wait_for_db()
    db.create_tables()
    njt_arrivals.attach_file_handler()


async def _background_refresh() -> None:
    await asyncio.to_thread(transit_general.refresh_static_gtfs)
    await asyncio.gather(
        asyncio.to_thread(transit_alerts.refresh_alerts),
        asyncio.to_thread(path_arrivals.refresh_path_arrivals),
        asyncio.to_thread(lirr_arrivals.refresh_lirr_arrivals),
        asyncio.to_thread(mnr_arrivals.refresh_mnr_arrivals),
        asyncio.to_thread(subway_arrivals.refresh_subway_arrivals),
        asyncio.to_thread(njt_arrivals.refresh_njt_arrivals),
    )


@asynccontextmanager
async def _lifespan(app: FastAPI):
    await asyncio.to_thread(_fast_startup)
    asyncio.create_task(_background_refresh())
    yield


def create_app(static_dir: str) -> FastAPI:
    app = FastAPI(lifespan=_lifespan)
    api = APIRouter()

    @api.get("/health")
    def health():
        return {"ok": True}

    @api.get("/agencies")
    def get_agencies():
        return transit_general._load_json("agencies.json")

    @api.get("/stations/{agency}")
    def get_stations(agency: str, limit: int = 10, offset: int = 0, search: str = "", route_id: str = ""):
        return transit_general.get_stations(agency, limit=limit, offset=offset, search=search, route_id=route_id)

    @api.get("/lines/{agency}")
    def get_lines(agency: str, limit: int = transit_general.LINES_PAGE_SIZE, offset: int = 0):
        return transit_general.get_lines(agency, limit=limit, offset=offset)

    @api.get("/schedules")
    def get_schedules(
        agency: str, origin: str, destination: str, line: str = "",
        limit: int = transit_general.ARRIVALS_DISPLAY_LIMIT, offset: int = 0,
    ):
        if agency == "path":
            schedules = path_arrivals.fetch_path_schedules(origin, destination, limit=limit, offset=offset)
        elif agency == "lirr":
            schedules = lirr_arrivals.fetch_lirr_schedules(origin, destination, route_id=line, limit=limit, offset=offset)
        elif agency == "mnr":
            schedules = mnr_arrivals.fetch_mnr_schedules(origin, destination, route_id=line, limit=limit, offset=offset)
        elif agency == "subway":
            schedules = subway_arrivals.fetch_subway_schedules(origin, destination, route_id=line, limit=limit, offset=offset)
        elif agency == "njt":
            schedules = njt_arrivals.fetch_njt_schedules(origin, destination, route_id=line, limit=limit, offset=offset)
        else:
            schedules = []
        return {"schedules": schedules, "agency": agency}

    @api.get("/alerts")
    def get_alerts(agency: str = "", route: str = "", limit: int = 10, offset: int = 0):
        result = transit_alerts.query_alerts(agency=agency, route=route, limit=limit, offset=offset)
        return {"alerts": result["alerts"], "count": len(result["alerts"]), "total": result["total"]}

    app.include_router(api, prefix="/api")

    if os.path.isdir(static_dir):
        assets_dir = os.path.join(static_dir, "assets")
        if os.path.isdir(assets_dir):
            app.mount("/assets", StaticFiles(directory=assets_dir), name="assets")

        @app.get("/{path:path}")
        async def spa_fallback(request: Request, path: str):
            file_path = os.path.join(static_dir, path)
            if path and os.path.isfile(file_path):
                return FileResponse(file_path)
            return FileResponse(
                os.path.join(static_dir, "index.html"),
                headers={
                    "Cache-Control": "no-cache, no-store, must-revalidate",
                    "Pragma": "no-cache",
                    "Expires": "0",
                },
            )

    return app
