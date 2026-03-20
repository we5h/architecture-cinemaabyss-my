import hashlib
import logging
import os
from typing import Dict

import httpx
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse

app = FastAPI(title="CinemaAbyss Proxy Service")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)

PORT = int(os.getenv("PORT", "8000"))
MONOLITH_URL = os.getenv("MONOLITH_URL", "http://monolith:8080").rstrip("/")
MOVIES_SERVICE_URL = os.getenv("MOVIES_SERVICE_URL", "http://movies-service:8081").rstrip("/")
EVENTS_SERVICE_URL = os.getenv("EVENTS_SERVICE_URL", "http://events-service:8082").rstrip("/")

GRADUAL_MIGRATION = os.getenv("GRADUAL_MIGRATION", "true").lower() == "true"
MOVIES_MIGRATION_PERCENT = int(os.getenv("MOVIES_MIGRATION_PERCENT", "0"))


def sanitize_percent(value: int) -> int:
    return max(0, min(100, value))


MOVIES_MIGRATION_PERCENT = sanitize_percent(MOVIES_MIGRATION_PERCENT)


@app.get("/health")
async def health() -> Dict[str, object]:
    return {
        "status": True,
        "service": "proxy-service",
        "gradual_migration": GRADUAL_MIGRATION,
        "movies_migration_percent": MOVIES_MIGRATION_PERCENT,
    }


def build_sticky_key(request: Request) -> str:
    """
    Детерминированный ключ для постепенного переключения.
    Сначала пытаемся взять что-то пользовательское, затем fallback на IP + path + query.
    """
    candidate = (
        request.headers.get("x-user-id")
        or request.headers.get("x-request-id")
        or request.headers.get("authorization")
        or request.client.host if request.client else "unknown"
    )

    return f"{candidate}|{request.url.path}|{request.url.query}"


def should_route_to_movies_service(request: Request) -> bool:
    if not GRADUAL_MIGRATION:
        return False

    if MOVIES_MIGRATION_PERCENT <= 0:
        return False

    if MOVIES_MIGRATION_PERCENT >= 100:
        return True

    sticky_key = build_sticky_key(request)
    hash_value = int(hashlib.sha256(sticky_key.encode("utf-8")).hexdigest(), 16) % 100
    return hash_value < MOVIES_MIGRATION_PERCENT


def filter_headers(request: Request) -> Dict[str, str]:
    """
    Не прокидываем hop-by-hop заголовки.
    Host тоже убираем, чтобы downstream сам корректно обработал запрос.
    """
    excluded = {
        "host",
        "content-length",
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailers",
        "transfer-encoding",
        "upgrade",
    }

    return {
        key: value
        for key, value in request.headers.items()
        if key.lower() not in excluded
    }


def pick_target_base_url(request: Request) -> str:
    path = request.url.path

    if path.startswith("/api/events"):
        return EVENTS_SERVICE_URL

    if path.startswith("/api/movies"):
        if should_route_to_movies_service(request):
            return MOVIES_SERVICE_URL
        return MONOLITH_URL

    return MONOLITH_URL


@app.api_route(
    "/{full_path:path}",
    methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "HEAD"],
)
async def reverse_proxy(full_path: str, request: Request) -> Response:
    target_base = pick_target_base_url(request)
    target_url = f"{target_base}/{full_path}"

    query_string = request.url.query
    if query_string:
        target_url = f"{target_url}?{query_string}"

    body = await request.body()
    headers = filter_headers(request)

    logger.info(
        "Proxy request: method=%s path=%s target=%s migration=%s percent=%s",
        request.method,
        request.url.path,
        target_base,
        GRADUAL_MIGRATION,
        MOVIES_MIGRATION_PERCENT,
    )

    try:
        async with httpx.AsyncClient(follow_redirects=True, timeout=30.0) as client:
            upstream_response = await client.request(
                method=request.method,
                url=target_url,
                headers=headers,
                content=body,
            )

        excluded_response_headers = {
            "content-encoding",
            "transfer-encoding",
            "connection",
        }

        response_headers = {
            key: value
            for key, value in upstream_response.headers.items()
            if key.lower() not in excluded_response_headers
        }

        response_headers["X-Proxy-Upstream"] = target_base

        return Response(
            content=upstream_response.content,
            status_code=upstream_response.status_code,
            headers=response_headers,
            media_type=upstream_response.headers.get("content-type"),
        )

    except httpx.RequestError as exc:
        logger.exception("Upstream request failed: %s", exc)
        return JSONResponse(
            status_code=502,
            content={
                "status": False,
                "error": "Bad Gateway",
                "details": str(exc),
                "target": target_base,
            },
        )
