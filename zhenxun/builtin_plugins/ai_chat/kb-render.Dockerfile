# 可选的离线网页渲染环境；构建后取本地 image ID 配置到 Bot。
ARG PLAYWRIGHT_VERSION=1.56.0
FROM mcr.microsoft.com/playwright/python:v${PLAYWRIGHT_VERSION}-noble
ARG PLAYWRIGHT_VERSION
RUN python -m pip install --no-cache-dir "playwright==${PLAYWRIGHT_VERSION}"
USER pwuser
