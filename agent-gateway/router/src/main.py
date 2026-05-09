"""
Refactored main router application with modular architecture.
"""

import logging
from io import BytesIO
from typing import List, Optional

from fastapi import FastAPI, File, Form, UploadFile, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.params import Depends
from fastapi.responses import HTMLResponse, StreamingResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel, Field

from router.src.config import settings
from router.src.core import traffic_controller
from router.src.entities import UserRequest
from router.src.services import RouterOrchestrator

# Configure logging
logging.basicConfig(
    level=getattr(logging, settings.LOG_LEVEL),
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)

# Security
security = HTTPBearer()

# Initialize FastAPI app
app = FastAPI(
    title="Nasiko Router Service",
    description="AI-powered agent routing service",
    version="2.0.0",
)

# Add CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_origins_list,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Initialize orchestrator
orchestrator = RouterOrchestrator()


class AgentLimitUpdate(BaseModel):
    """Runtime rate-limit update for a single agent URL/id."""

    agent_id: Optional[str] = None
    max_concurrent: Optional[int] = Field(None, ge=1, le=100)
    queue_timeout_seconds: Optional[float] = Field(None, ge=0.1, le=300)


@app.get("/health")
async def health_check():
    """Health check endpoint."""
    try:
        health_status = await orchestrator.health_check()
        return health_status
    except Exception as e:
        logger.error(f"Health check failed: {e}")
        raise HTTPException(status_code=503, detail="Service unhealthy")


@app.get("/router/health")
async def health():
    return {"status": "ok"}


@app.post("/router")
async def process_request(
    session_id: str = Form(...),
    query: str = Form(...),
    route: Optional[str] = Form(None),
    files: Optional[List[UploadFile]] = File(
        None,
        max_length=settings.MAX_FILE_SIZE,
        description="Optional files to upload (PDF, TXT, DOCX, XLSX)",
    ),
    credentials: HTTPAuthorizationCredentials = Depends(security),
) -> StreamingResponse:
    """
    Process a user request through the router pipeline.

    Args:
        session_id: Unique session identifier
        query: User query text
        route: Optional direct route to specific agent
        files: Optional files to upload
        credentials: Bearer token credentials

    Returns:
        Streaming response with router processing updates

    Raises:
        HTTPException: For validation or processing errors
    """
    try:
        # Validate inputs
        validation_error = _validate_inputs(session_id, query)
        if validation_error:
            logger.error(f"Validation error: {validation_error}")
            raise HTTPException(status_code=400, detail=validation_error)

        # Process files
        files_to_forward = await _process_files(files)

        # Create request object
        request = UserRequest(session_id=session_id, query=query, route=route)
        logger.info(f"Processing request: {request}")
        logger.info(f"Files count: {len(files_to_forward)}")

        # Extract token
        token = credentials.credentials

        # Process through orchestrator
        return StreamingResponse(
            orchestrator.process_request(request, files_to_forward, token),
            media_type="application/json",
        )

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Unexpected error in process endpoint: {e}")
        raise HTTPException(status_code=500, detail=f"Internal server error: {str(e)}")


@app.get("/metrics")
async def get_metrics():
    """Get router service metrics."""
    return await traffic_controller.stats()


@app.get("/ops/traffic/stats")
async def get_traffic_stats():
    """Get cache and per-agent rate-limit stats."""
    return await traffic_controller.stats()


@app.delete("/ops/cache")
async def clear_cache():
    """Clear cached agent responses."""
    return await traffic_controller.cache.clear()


@app.post("/ops/limits/{agent_id:path}")
async def configure_agent_limit(agent_id: str, update: AgentLimitUpdate):
    """Update a per-agent concurrency limit and queue timeout at runtime."""
    return await traffic_controller.rate_limiter.configure(
        agent_id,
        max_concurrent=update.max_concurrent,
        queue_timeout_seconds=update.queue_timeout_seconds,
    )


@app.post("/ops/limits")
async def configure_agent_limit_from_body(update: AgentLimitUpdate):
    """Update a per-agent concurrency limit using a JSON body."""
    if not update.agent_id:
        raise HTTPException(status_code=400, detail="agent_id is required")
    return await traffic_controller.rate_limiter.configure(
        update.agent_id,
        max_concurrent=update.max_concurrent,
        queue_timeout_seconds=update.queue_timeout_seconds,
    )


@app.get("/ops/dashboard", response_class=HTMLResponse)
async def traffic_dashboard():
    """Minimal live dashboard for hackathon demos."""
    return """
<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Nasiko Traffic Control</title>
  <style>
    body { margin: 0; font-family: Inter, Arial, sans-serif; background: #f6f7f9; color: #17191c; }
    header { padding: 22px 28px; background: #15171f; color: white; }
    main { padding: 24px 28px; display: grid; gap: 18px; grid-template-columns: repeat(auto-fit, minmax(260px, 1fr)); }
    section { background: white; border: 1px solid #dddfe5; border-radius: 8px; padding: 18px; }
    h1 { margin: 0; font-size: 24px; letter-spacing: 0; }
    h2 { margin: 0 0 12px; font-size: 16px; letter-spacing: 0; }
    .metric { font-size: 34px; font-weight: 800; line-height: 1.1; }
    .label { color: #5f6672; font-size: 13px; margin-top: 4px; }
    pre { white-space: pre-wrap; overflow-wrap: anywhere; font-size: 12px; line-height: 1.45; }
  </style>
</head>
<body>
  <header><h1>Nasiko Traffic Control</h1></header>
  <main>
    <section><h2>Cache Hit Rate</h2><div id="hitRate" class="metric">0%</div><div class="label">Repeated requests served from cache</div></section>
    <section><h2>Cached Responses</h2><div id="entries" class="metric">0</div><div class="label">Active TTL entries</div></section>
    <section><h2>Queue Health</h2><div id="queued" class="metric">0</div><div class="label">Requests currently waiting</div></section>
    <section><h2>Rejected</h2><div id="rejected" class="metric">0</div><div class="label">Timed out before capacity opened</div></section>
    <section style="grid-column: 1 / -1;"><h2>Runtime Stats</h2><pre id="raw">{}</pre></section>
  </main>
  <script>
    async function refresh() {
      const response = await fetch('/ops/traffic/stats');
      const data = await response.json();
      const limits = Object.values(data.rate_limits || {});
      document.getElementById('hitRate').textContent = Math.round((data.cache.hit_rate || 0) * 100) + '%';
      document.getElementById('entries').textContent = data.cache.entries || 0;
      document.getElementById('queued').textContent = limits.reduce((sum, item) => sum + (item.queued || 0), 0);
      document.getElementById('rejected').textContent = limits.reduce((sum, item) => sum + (item.rejected || 0), 0);
      document.getElementById('raw').textContent = JSON.stringify(data, null, 2);
    }
    refresh();
    setInterval(refresh, 1500);
  </script>
</body>
</html>
"""


def _validate_inputs(session_id: str, query: str) -> Optional[str]:
    """
    Validate request inputs.

    Args:
        session_id: Session identifier
        query: User query

    Returns:
        Error message if validation fails, None otherwise
    """
    if not session_id or not session_id.strip():
        return "session_id cannot be empty"
    logger.info(f"Session id: {session_id}")

    if not query or not query.strip():
        return "query cannot be empty"

    return None


async def _process_files(files: Optional[List[UploadFile]]) -> List[tuple]:
    """
    Process uploaded files for forwarding.

    Args:
        files: List of uploaded files

    Returns:
        List of file tuples ready for forwarding

    Raises:
        HTTPException: If file processing fails
    """
    files_to_forward = []

    if not files:
        return files_to_forward

    for file in files:
        try:
            if file.size and file.size > settings.MAX_FILE_SIZE:
                raise HTTPException(
                    status_code=413,
                    detail=f"File {file.filename} exceeds maximum size of {settings.MAX_FILE_SIZE} bytes",
                )

            content_bytes = await file.read()
            bio = BytesIO(content_bytes)
            bio.seek(0)

            files_to_forward.append(
                (
                    "files",
                    (
                        file.filename,
                        bio,
                        file.content_type or "application/octet-stream",
                    ),
                )
            )

        except HTTPException:
            raise
        except Exception as e:
            logger.error(f"Error reading file {file.filename}: {e}")
            raise HTTPException(
                status_code=400, detail=f"Failed to read file {file.filename}: {str(e)}"
            )

    return files_to_forward


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        "main:app",
        host=settings.HOST,
        port=settings.PORT,
        reload=settings.RELOAD,
        log_level=settings.LOG_LEVEL.lower(),
    )
