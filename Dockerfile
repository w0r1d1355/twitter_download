# syntax=docker/dockerfile:1
FROM python:3.11-slim

# 不缓冲日志输出 / 不写 .pyc / 标记容器运行 / 默认下载目录
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    IN_DOCKER=1 \
    SAVE_PATH=/data

WORKDIR /app

# 先装依赖（单独一层，便于利用构建缓存）
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 拷贝应用代码（已通过 .dockerignore 排除下载产物 / 缓存 / 虚拟环境等）
COPY . .

# 持久化数据目录：settings.json / cookies.txt / 下载产物统一放在 /data
RUN mkdir -p /data \
    && cp settings.json /app/settings.default.json

VOLUME ["/data"]

EXPOSE 7860

COPY docker-entrypoint.sh /usr/local/bin/docker-entrypoint.sh
RUN chmod +x /usr/local/bin/docker-entrypoint.sh

ENTRYPOINT ["docker-entrypoint.sh"]
CMD ["webui"]
