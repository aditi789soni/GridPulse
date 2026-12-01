"""FastAPI router serving the GridPulse live control-room dashboard."""

from pathlib import Path

from fastapi import APIRouter
from fastapi.responses import FileResponse

DASHBOARD_DIR = Path(__file__).resolve().parent
STATIC_DIR = DASHBOARD_DIR / "static"
INDEX_HTML = STATIC_DIR / "index.html"

router = APIRouter(tags=["Dashboard"], include_in_schema=False)


@router.get("/", response_class=FileResponse)
@router.get("/dashboard", response_class=FileResponse)
async def serve_dashboard() -> FileResponse:
    """Serve the live GridPulse control-room web dashboard."""
    return FileResponse(
        INDEX_HTML,
        media_type="text/html; charset=utf-8",
        headers={"Cache-Control": "no-cache"},
    )
