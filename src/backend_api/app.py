"""Маршруты HTTP и жизненный цикл одного управляющего ядра."""

from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, ExitStack, asynccontextmanager, contextmanager, nullcontext
import json
import logging

from anyio import CapacityLimiter
from anyio.to_thread import run_sync
from fastapi import FastAPI, Request
from fastapi.concurrency import contextmanager_in_threadpool, run_in_threadpool
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from starlette.requests import ClientDisconnect

from application_core import ApplicationCore, GraphPort, LanguagePort
from graph_neo4j import Neo4jGraphPort
from graph_neo4j.config import load_settings
from graph_neo4j.connection import open_driver

from .config import MAX_SUBMISSION_BODY_BYTES, BackendSettings, load_backend_settings
from .demo_language import language_for_mode
from .openapi import install_contract_docs, request_body, responses


logger = logging.getLogger("uvicorn.error")
HTTP_ERRORS = {
    "invalid_input": 400,
    "request_in_progress": 409,
    "request_id_conflict": 409,
    "insufficient_input": 422,
    "read_limit_exceeded": 422,
    "read_retry_exhausted": 422,
    "invalid_write_plan": 422,
    "context_limit_exceeded": 422,
    "llm_unavailable": 502,
    "invalid_llm_response": 502,
    "storage_unavailable": 503,
    "commit_unknown": 503,
    "snapshot_unavailable": 503,
    "llm_timeout": 504,
}


@contextmanager
def _neo4j_port() -> Iterator[GraphPort]:
    settings = load_settings()
    with open_driver(settings) as driver:
        yield Neo4jGraphPort(driver, settings.database)


@contextmanager
def _open_core(
    graph_factory: Callable[[], AbstractContextManager[GraphPort]],
    language_factory: Callable[[], AbstractContextManager[LanguagePort]],
) -> Iterator[ApplicationCore]:
    with ExitStack() as stack:
        graph = stack.enter_context(graph_factory())
        language = stack.enter_context(language_factory())
        yield ApplicationCore(graph, language)


def _invalid_json(message: str = "Отправьте корректный JSON в UTF-8.") -> JSONResponse:
    return JSONResponse(
        {"error": {"code": "invalid_input", "message": message}},
        status_code=400,
    )


def _unique_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate JSON key")
        result[key] = value
    return result


def _invalid_number(value: str) -> None:
    raise ValueError("Non-JSON numeric constant")


def _call_core(operation: Callable[..., dict], *args: object) -> JSONResponse:
    try:
        result = operation(*args)
        status = HTTP_ERRORS[result["error"]["code"]] if "error" in result else 200
        return JSONResponse(result, status_code=status)
    except Exception:
        # Не раскрывать запрос, настройки портов и диагностику исключения клиенту.
        logger.error("Необработанная ошибка при выполнении операции Backend API.")
        return JSONResponse({"detail": "Внутренняя ошибка сервера."}, status_code=500)


def _submit_json(core: ApplicationCore, body: bytearray) -> JSONResponse:
    try:
        value = json.loads(body.decode("utf-8"), object_pairs_hook=_unique_keys, parse_constant=_invalid_number)
    except (ValueError, RecursionError):
        return _invalid_json()
    return _call_core(core.submit, value)


def create_app(
    settings: BackendSettings | None = None,
    *,
    graph_factory: Callable[[], AbstractContextManager[GraphPort]] | None = None,
    language_factory: Callable[[], AbstractContextManager[LanguagePort]] | None = None,
) -> FastAPI:
    """Создать приложение без открытия соединений до события startup."""
    settings = settings if settings is not None else load_backend_settings()
    graph_resource = graph_factory if graph_factory is not None else _neo4j_port

    def configured_language() -> AbstractContextManager[LanguagePort]:
        return nullcontext(language_for_mode(settings.language_mode))

    language_resource = language_factory if language_factory is not None else configured_language

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        async with contextmanager_in_threadpool(_open_core(graph_resource, language_resource)) as core:
            app.state.bootstrap_limiter = CapacityLimiter(1)
            app.state.core = core
            try:
                yield
            finally:
                del app.state.core
                del app.state.bootstrap_limiter

    app = FastAPI(
        title="Смысловой граф",
        description="HTTP API управляющего ядра. Контракт обмена, ревизия 2.",
        version="2",
        redoc_url=None,
        redirect_slashes=False,
        lifespan=lifespan,
    )
    if settings.cors_origins:
        app.add_middleware(
            CORSMiddleware,
            allow_origins=settings.cors_origins,
            allow_methods=["GET", "POST"],
            allow_headers=["Content-Type"],
        )

    @app.get(
        "/api/health", summary="Состояние HTTP-сервера", response_model=None,
        responses={200: {"content": {"application/json": {
            "schema": {"type": "object", "required": ["status"], "properties": {"status": {"const": "ok"}}},
            "example": {"status": "ok"},
        }}}},
    )
    async def health() -> dict:
        return {"status": "ok"}

    @app.get("/api/bootstrap", summary="Загрузить снимок и историю", responses=responses("Bootstrap", (503,)))
    async def bootstrap(request: Request) -> JSONResponse:
        # Ожидающие снимок запросы не занимают рабочие потоки обработки POST.
        return await run_sync(
            _call_core, request.app.state.core.bootstrap, limiter=request.app.state.bootstrap_limiter,
        )

    @app.post(
        "/api/messages",
        summary="Обработать отправку пользователя",
        responses=responses("MessageResponse", tuple(sorted(set(HTTP_ERRORS.values())))),
        openapi_extra={"requestBody": request_body()},
    )
    async def messages(request: Request) -> JSONResponse:
        media_type = request.headers.get("content-type", "").partition(";")[0].strip().lower()
        if media_type != "application/json":
            return _invalid_json()
        body = bytearray()
        try:
            async for chunk in request.stream():
                if len(body) + len(chunk) > MAX_SUBMISSION_BODY_BYTES:
                    return _invalid_json(f"Тело JSON превышает {MAX_SUBMISSION_BODY_BYTES // 1024} КиБ.")
                body.extend(chunk)
        except ClientDisconnect:
            return _invalid_json()
        return await run_in_threadpool(_submit_json, request.app.state.core, body)

    install_contract_docs(app)
    return app
