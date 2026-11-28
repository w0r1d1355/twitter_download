#!/bin/sh
set -e

# 持久化目录：settings.json / cookies.txt / 下载产物
mkdir -p /data

# 首次运行：若 /data 中尚无 settings.json，则从镜像内置模板复制一份
if [ ! -f /data/settings.json ] && [ -f /app/settings.default.json ]; then
    cp /app/settings.default.json /data/settings.json
    echo "[entrypoint] 已生成默认配置: /data/settings.json"
fi

# 默认启动 WebUI：监听 0.0.0.0，端口可用 PORT 环境变量覆盖
if [ "$1" = "webui" ] || [ -z "$1" ]; then
    if [ "$1" = "webui" ]; then
        shift
    fi
    exec python webui.py \
        --host 0.0.0.0 \
        --port "${PORT:-7860}" \
        --no-browser \
        --config-file /data/settings.json \
        "$@"
fi

# 透传其它命令，例如：
#   docker run --rm twitter-downloader python main.py user matchach --mode media
exec "$@"
