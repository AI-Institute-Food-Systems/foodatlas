"""FastAPI application factory."""

from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.openapi.utils import get_openapi

from src.access_log import AccessLogMiddleware, configure_access_logger
from src.config import APISettings
from src.dependencies import init_session_factory
from src.public_keys import get_store, init_store
from src.rate_limit import TokenBucketLimiter
from src.routes import (
    bioactivity,
    chemical,
    disease,
    download,
    food,
    metadata,
    resolve,
)
from src.routes import v1 as v1_routes
from src.security_headers import SecurityHeadersMiddleware
from src.umami_sink import build_sink

PUBLIC_API_DESCRIPTION = """
FoodAtlas exposes its food-chemical-disease knowledge graph through a
versioned public REST API under `/v1/`.

### Authentication
All `/v1/` requests must include `Authorization: Bearer <key>`. To request
a key, use the contact form at https://www.foodatlas.ai/contact?api-access
and provide your name, affiliation, and intended use.

### Rate limits
Each key is limited to 60 requests per minute, with a burst capacity of 10
(meaning short spikes up to 10 requests can land at once before throttling
kicks in). Over-limit requests receive `429 Too Many Requests` with a
`Retry-After` header indicating when capacity will be available again.

### Versioning & terms
Endpoints under `/v1/` follow a stable contract. FoodAtlas is a publicly
funded research project (USDA-NSF). The data served by this API is
licensed under CC BY-NC 4.0: free for academic and non-commercial use,
with attribution. Cite FoodAtlas in any published work that uses this
data. For commercial use, contact aifs@ucdavis.edu. The source code is
MIT-licensed.
""".strip()


def create_app(settings: APISettings | None = None) -> FastAPI:
    """Create and configure the FastAPI application."""
    settings = settings or APISettings()
    init_store(settings)
    sink = build_sink(settings)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        init_session_factory()
        store = get_store()
        if store is not None and not settings.debug:
            await store.start()
        if sink is not None:
            await sink.start()
        try:
            yield
        finally:
            if sink is not None:
                await sink.stop()
            if store is not None:
                await store.stop()

    app = FastAPI(
        title="FoodAtlas API",
        version="1.0.0",
        description=PUBLIC_API_DESCRIPTION,
        contact={"name": "FoodAtlas Team", "email": "aifs@ucdavis.edu"},
        license_info={
            "name": "CC BY-NC 4.0",
            "url": "https://creativecommons.org/licenses/by-nc/4.0/",
        },
        lifespan=lifespan,
    )

    # Exposed for tests to swap in a mock transport before the lifespan runs.
    app.state.umami_sink = sink

    # The umami sink rides on the access-log middleware. The CloudWatch line
    # stays off in debug; the sink is only gated on its website id, so a local
    # run can post to a fake receiver without also disabling the middleware.
    log_enabled = settings.access_log_enabled and not settings.debug
    if log_enabled or sink is not None:
        if log_enabled:
            configure_access_logger()
        app.add_middleware(
            AccessLogMiddleware,
            path_prefix=settings.access_log_path_prefix,
            emit=None if log_enabled else _discard,
            sink=sink.enqueue if sink is not None else None,
        )

    if settings.rate_limit_enabled and not settings.debug:
        app.state.rate_limiter = TokenBucketLimiter(
            sustained_per_min=settings.rate_limit_per_minute,
            burst=settings.rate_limit_burst,
        )

    # Level 9 (the default) costs far more CPU for almost no extra size.
    app.add_middleware(GZipMiddleware, minimum_size=1000, compresslevel=5)

    # Added last so it is outermost and wraps every other middleware's
    # responses. No CORSMiddleware: nothing calls the API from a browser
    # (the site fetches server-side or via its same-origin /_proxy-api).
    app.add_middleware(SecurityHeadersMiddleware)

    @app.get("/health", tags=["health"], include_in_schema=False)
    async def health() -> dict[str, str]:
        """Liveness probe for the ALB target group (no auth required)."""
        return {"status": "ok"}

    # Internal UI router (not part of the public contract)
    app.include_router(food.router)
    app.include_router(chemical.router)
    app.include_router(disease.router)
    app.include_router(metadata.router)
    app.include_router(download.router)
    app.include_router(resolve.router)
    app.include_router(bioactivity.router)

    # Public versioned API
    app.include_router(v1_routes.router)

    app.openapi = _build_openapi(app)  # type: ignore[method-assign]
    return app


def _discard(_entry: dict[str, object]) -> None:
    """``emit`` stand-in when only the umami sink is on (log disabled/debug)."""


def _build_openapi(app: FastAPI):
    """Inject a Bearer security scheme so the /docs Authorize button works."""

    def custom_openapi():
        if app.openapi_schema:
            return app.openapi_schema
        schema = get_openapi(
            title=app.title,
            version=app.version,
            description=app.description,
            routes=app.routes,
            contact=app.contact,
            license_info=app.license_info,
        )
        schema.setdefault("components", {}).setdefault("securitySchemes", {})[
            "bearerAuth"
        ] = {"type": "http", "scheme": "bearer"}
        for path, methods in schema.get("paths", {}).items():
            if not path.startswith("/v1/"):
                continue
            for op in methods.values():
                if isinstance(op, dict):
                    op["security"] = [{"bearerAuth": []}]
        app.openapi_schema = schema
        return schema

    return custom_openapi


app = create_app()
