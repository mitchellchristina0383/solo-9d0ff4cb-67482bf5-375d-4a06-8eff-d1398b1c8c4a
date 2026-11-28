# syntax=docker/dockerfile:1

# ---------------------------------------------------------------------------
# base：运行时依赖 + 应用代码
# ---------------------------------------------------------------------------
FROM python:3.12-slim AS base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app

EXPOSE 8000

HEALTHCHECK --interval=5s --timeout=3s --start-period=5s --retries=12 CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/health', timeout=2).status == 200 else 1)"

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]

# ---------------------------------------------------------------------------
# test：在运行时镜像上追加 dev 依赖与测试，供 docker compose --profile test run
# ---------------------------------------------------------------------------
FROM base AS test

COPY requirements-dev.txt ./
RUN pip install --no-cache-dir -r requirements-dev.txt

COPY tests ./tests
COPY pytest.ini ./

CMD ["python", "-m", "pytest", "-v"]

# ---------------------------------------------------------------------------
# runtime 作为最后一个阶段，使直接 docker build . 也得到精简运行镜像
# （compose 主服务同样显式指定 target: runtime）
# ---------------------------------------------------------------------------
FROM base AS runtime
