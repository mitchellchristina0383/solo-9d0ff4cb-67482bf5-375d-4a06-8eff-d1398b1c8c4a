"""FastAPI 入口：ECMP 改表演练服务。

启动：``uvicorn app.main:app --host 0.0.0.0 --port 8000``，
然后打开 ``http://localhost:8000/docs``。

路由同时挂在根路径与 ``/api`` 前缀下（例如 ``POST /rebalance``
与 ``POST /api/rebalance`` 等价），并提供 ``/attach``、
``/change-table``、``.../end`` 等动作性别名。
"""

from __future__ import annotations

from typing import Optional

from fastapi import APIRouter, Body, FastAPI, Query, Request
from fastapi.responses import JSONResponse

from .ecmp import (
    BUCKET_COUNT,
    PORT_COUNT,
    Connection,
    ECMPError,
    SwitchState,
    normalize_port,
)
from .models import ConnectionCreate, RebalanceRequest, ResetRequest

router = APIRouter()


# --------------------------------------------------------------------------- #
# 序列化辅助
# --------------------------------------------------------------------------- #
def _conn_dict(state: SwitchState, conn: Connection, created: Optional[bool] = None) -> dict:
    table = state.current_table()
    data = conn.to_dict(table)
    if created is not None:
        data["created"] = created
    return data


# --------------------------------------------------------------------------- #
# 元信息 / 健康检查 / 全量状态
# --------------------------------------------------------------------------- #
@router.get("/", tags=["meta"], summary="服务信息与接口索引")
def root() -> dict:
    return {
        "service": "ecmp-rehash-drill",
        "version": "1.0.0",
        "buckets": BUCKET_COUNT,
        "ports": PORT_COUNT,
        "docs": "/docs",
        "health": "/health",
        "endpoints": {
            "attach": "POST /connections  (别名 POST /attach)",
            "list_connections": "GET /connections",
            "get_connection": "GET /connections/{connection_id}",
            "egress": "GET /connections/{connection_id}/egress",
            "end_connection": "DELETE /connections/{connection_id}  (别名 POST .../end)",
            "table": "GET /table",
            "rebalance": "POST /rebalance  (别名 /rehash, /change-table, /table/rebalance)",
            "exceptions": "GET /exceptions",
            "state": "GET /state",
            "reset": "POST /reset",
        },
    }


@router.get("/health", tags=["meta"], summary="健康检查")
def health(request: Request) -> dict:
    state: SwitchState = request.app.state.switch
    return {
        "status": "ok",
        "buckets": BUCKET_COUNT,
        "ports": PORT_COUNT,
        "active_connections": state.connection_count(),
    }


@router.get("/state", tags=["state"], summary="全量演练状态（桶表+连接+例外矩阵）")
def get_state(request: Request) -> dict:
    state: SwitchState = request.app.state.switch
    snap = state.snapshot()
    return {
        "buckets": BUCKET_COUNT,
        "ports": PORT_COUNT,
        "ports_info": [
            {"id": p, "name": f"uplink-{p}"} for p in range(PORT_COUNT)
        ],
        **snap,
    }


@router.post("/reset", tags=["state"], summary="重置：清空连接并恢复默认/指定桶表")
def reset_state(
    request: Request, payload: Optional[ResetRequest] = Body(default=None)
) -> dict:
    state: SwitchState = request.app.state.switch
    initial = payload.initial_table if payload is not None else None
    snap = state.reset(initial)
    return {"reset": True, **snap}


# --------------------------------------------------------------------------- #
# 连接管理
# --------------------------------------------------------------------------- #
@router.get(
    "/connections/list",
    tags=["connections"],
    summary="连接列表（信封形式 {total, connections}）",
)
def list_connections_envelope(request: Request) -> dict:
    state: SwitchState = request.app.state.switch
    table = state.current_table()
    conns = [c.to_dict(table) for c in state.list_connections()]
    return {"total": len(conns), "count": len(conns), "connections": conns}


@router.get(
    "/connections",
    tags=["connections"],
    summary="列出全部活动连接（直接返回数组）",
)
def list_connections(request: Request) -> list[dict]:
    state: SwitchState = request.app.state.switch
    table = state.current_table()
    return [c.to_dict(table) for c in state.list_connections()]


@router.post(
    "/connections",
    status_code=201,
    tags=["connections"],
    summary="按连接号 + 已算好的桶号接入",
)
@router.post(
    "/attach",
    status_code=201,
    tags=["connections"],
    summary="接入连接（/connections 的动作性别名）",
)
def attach_connection(
    request: Request, payload: ConnectionCreate
) -> JSONResponse:
    state: SwitchState = request.app.state.switch
    conn, created = state.attach(
        payload.connection_id,
        payload.bucket,
        duplicate_policy=payload.duplicate_policy,
    )
    body = _conn_dict(state, conn, created=created)
    if not created:
        # 幂等策略下的重复接入：返回 200 而不是 201。
        return JSONResponse(status_code=200, content=body)
    return JSONResponse(status_code=201, content=body)


@router.get(
    "/connections/{connection_id}",
    tags=["connections"],
    summary="查询连接（含固化出口与当前是否例外）",
)
def get_connection(request: Request, connection_id: str) -> dict:
    state: SwitchState = request.app.state.switch
    conn = state.get_connection(connection_id)
    return _conn_dict(state, conn)


@router.get(
    "/egress/{connection_id}",
    tags=["connections"],
    summary="只查出口（GET /connections/{id}/egress 的短别名）",
)
@router.get(
    "/connections/{connection_id}/egress",
    tags=["connections"],
    summary="查询某条连接的出口",
)
def get_egress(request: Request, connection_id: str) -> dict:
    state: SwitchState = request.app.state.switch
    conn = state.get_connection(connection_id)
    table = state.current_table()
    current_port = int(table[conn.bucket])
    return {
        "connection_id": conn.connection_id,
        "id": conn.connection_id,
        "bucket": conn.bucket,
        "egress_port": conn.egress_port,
        "egress": conn.egress_port,
        "port": conn.egress_port,
        "table_port": current_port,
        "exception": conn.egress_port != current_port,
    }


@router.delete(
    "/connections/{connection_id}",
    tags=["connections"],
    summary="结束连接（删除后不再占用例外）",
)
def delete_connection(request: Request, connection_id: str) -> dict:
    state: SwitchState = request.app.state.switch
    conn = state.end_connection(connection_id)
    return {
        "ended": True,
        "deleted": True,
        "connection_id": conn.connection_id,
        "id": conn.connection_id,
        "bucket": conn.bucket,
        "egress_port": conn.egress_port,
    }


@router.post(
    "/end/{connection_id}",
    tags=["connections"],
    summary="结束连接（短别名）",
)
@router.post(
    "/connections/{connection_id}/end",
    tags=["connections"],
    summary="结束连接（DELETE 的 POST 别名）",
)
def end_connection_post(request: Request, connection_id: str) -> dict:
    return delete_connection(request, connection_id)


# --------------------------------------------------------------------------- #
# 桶表 / 例外查询
# --------------------------------------------------------------------------- #
@router.get("/table", tags=["table"], summary="查看在用桶表与各口桶数")
def get_table(request: Request) -> dict:
    state: SwitchState = request.app.state.switch
    table = state.current_table()
    from .ecmp import table_counts

    return {
        "buckets": BUCKET_COUNT,
        "ports": PORT_COUNT,
        "in_use_table": list(table),
        "table": list(table),
        "table_by_bucket": {str(b): int(p) for b, p in enumerate(table)},
        "port_counts": table_counts(table),
        "exception_count": state.current_exception_count(),
        "active_connections": state.connection_count(),
    }


@router.get(
    "/exceptions",
    tags=["table"],
    summary="当前例外连接；可按出口筛选并限制样本数",
)
def list_exceptions(
    request: Request,
    port: Optional[str] = Query(
        default=None,
        alias="port",
        description=(
            "端口筛选（0/1/2，也接受 p0、port-1、uplink-2）。"
            "给出时统计固化在该口的活动连接数与其中的例外数，"
            "并只返回该口的例外样本；省略则统计全部连接与全部例外。"
        ),
    ),
    limit: Optional[int] = Query(
        default=None,
        alias="limit",
        ge=0,
        description=(
            "样本上限：按接入先后从最早的例外开始，最多返回这么多条。"
            "省略时返回全部例外。"
        ),
    ),
) -> dict:
    state: SwitchState = request.app.state.switch

    port_id = normalize_port(port) if port is not None else None
    limit_value = int(limit) if limit is not None else None

    # 计数读计数矩阵、样本按接入顺序多路归并，均在同一把锁内完成，
    # 因此两个计数与样本必然取自同一时点。
    summary = state.exception_summary(port_id, limit_value)
    summary["count"] = summary["returned"]

    if port is None and limit is None:
        # 保留无参数查询的原有返回契约：{count, exceptions}，明细字段不变。
        return {
            "count": summary["returned"],
            "exceptions": summary["exceptions"],
        }
    return summary


# --------------------------------------------------------------------------- #
# 改表
# --------------------------------------------------------------------------- #
@router.post(
    "/rebalance",
    tags=["rebalance"],
    summary="按目标桶数求最少例外分配，上限内启用，超限保留原表",
)
@router.post(
    "/change-table",
    tags=["rebalance"],
    summary="改表（/rebalance 的动作性别名）",
)
@router.post(
    "/rehash",
    tags=["rebalance"],
    summary="ECMP 重哈希/改表（/rebalance 的领域术语别名）",
)
@router.post(
    "/table/rebalance",
    tags=["rebalance"],
    summary="改表（/rebalance 的资源路径别名）",
)
def rebalance(
    request: Request,
    payload: Optional[RebalanceRequest] = Body(default=None),
    # 无 JSON body 时也允许纯查询参数快速调用，例如：
    # POST /rebalance?target_counts=4&target_counts=2&target_counts=2&exception_cap=1
    target_counts_query: Optional[list[str]] = Query(
        default=None,
        alias="target_counts",
        description="查询参数形式的目标桶数（可重复或逗号分隔）",
    ),
    exception_cap_query: Optional[int] = Query(
        default=None, alias="exception_cap"
    ),
    strict: bool = Query(
        default=False,
        description="为 true 时，因超上限未启用返回 409（默认 200 + applied=false）",
    ),
) -> JSONResponse:
    if payload is None:
        if not target_counts_query:
            from fastapi.exceptions import RequestValidationError

            # 走 FastAPI 标准 422 形态。
            raise RequestValidationError(
                [
                    {
                        "type": "missing",
                        "loc": ("body", "target_counts"),
                        "msg": "Field required: target_counts",
                    }
                ]
            )
        raw_values: list[str] = []
        for item in target_counts_query:
            raw_values.extend(part.strip() for part in str(item).split(",") if part.strip())
        try:
            targets = [int(v) for v in raw_values]
        except ValueError as exc:
            raise ECMPError("target_counts contains non-integer values") from exc
        payload = RebalanceRequest(
            target_counts=targets,
            exception_cap=exception_cap_query,
        )

    state: SwitchState = request.app.state.switch
    result = state.rebalance(
        target_counts=payload.target_counts,
        exception_cap=payload.exception_cap,
        mode=payload.mode,
        dry_run=payload.dry_run,
        plan_delay_seconds=payload.plan_delay_ms / 1000.0,
    )
    if strict and result["status"] == "cap_exceeded":
        return JSONResponse(status_code=409, content=result)
    return JSONResponse(status_code=200, content=result)


# --------------------------------------------------------------------------- #
# App 工厂与异常处理
# --------------------------------------------------------------------------- #
def create_app(state: Optional[SwitchState] = None) -> FastAPI:
    app = FastAPI(
        title="ECMP 改表演练 API",
        description=(
            "8 个哈希桶 / 3 个上联口的 ECMP 改表演练。\n\n"
            "- 用 `POST /connections` 填连接号和已算好的桶号接入；\n"
            "- `GET /connections/{id}/egress` 查出口，"
            "`DELETE /connections/{id}` 结束连接；\n"
            "- 新连接按在用桶表选口，老连接沿用接入时固化的出口，"
            "与当前桶表不一致的每条连接计一条例外；\n"
            "- `POST /rebalance` 填各口目标桶数与例外上限，"
            "求桶数达标且例外最少的分配：上限内启用，超限保留原表，"
            "响应始终带“在用桶表”和“最少所需例外数”。\n\n"
            "同一组接口也挂在 `/api` 与 `/api/v1` 前缀下。"
        ),
        version="1.0.0",
    )
    app.state.switch = state or SwitchState()
    app.include_router(router)
    app.include_router(router, prefix="/api", include_in_schema=False)
    app.include_router(router, prefix="/api/v1", include_in_schema=False)

    @app.exception_handler(ECMPError)
    async def ecmp_error_handler(_: Request, exc: ECMPError) -> JSONResponse:
        return JSONResponse(
            status_code=exc.http_status,
            content={
                "error": exc.code,
                "code": exc.code,
                "detail": exc.message,
                "message": exc.message,
            },
        )

    return app


app = create_app()
