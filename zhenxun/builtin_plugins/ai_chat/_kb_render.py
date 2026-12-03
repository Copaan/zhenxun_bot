"""在无网络、无宿主挂载的可选 Chromium 容器内渲染，仅由 Bot 读取获准资源。"""

import asyncio
import base64
import json
import os
from pathlib import Path
import re
import shutil
from uuid import uuid4

from ._kb_fetch import extract, within


async def render_page(url, scope, reader, assets=()):
    """运行管理员预置的只读 Playwright 镜像，未配置时拒绝渲染。"""
    image = os.getenv("ZX_KNOWLEDGE_RENDER_IMAGE", "")
    docker = shutil.which("docker")
    if not docker or not re.fullmatch(r"sha256:[a-f0-9]{64}", image):
        raise ValueError("需预置 Docker 与指定摘要的 Python Playwright/Chromium 镜像。")
    name = "zx-kb-" + uuid4().hex
    worker = Path(__file__).with_name("_kb_render_worker.py").read_text("utf8")
    proc = await asyncio.create_subprocess_exec(
        docker,
        "run",
        "--pull=never",
        "--rm",
        "-i",
        "--name",
        name,
        "--network",
        "none",
        "--read-only",
        "--cap-drop",
        "ALL",
        "--security-opt",
        "no-new-privileges",
        "--user",
        "1000:1000",
        "--tmpfs",
        "/tmp:rw,nosuid,nodev,size=160m",
        "--env",
        "HOME=/tmp",
        "--memory",
        "640m",
        "--pids-limit",
        "150",
        "--cpus",
        "1",
        "--entrypoint",
        "python",
        image,
        "-u",
        "-c",
        worker,
        url,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
        limit=4_500_000,
    )

    async def serve():
        budget = 12 * 1024 * 1024
        for _ in range(80):
            line = await proc.stdout.readline()
            if not line:
                break
            msg = json.loads(line)
            if "html" in msg:
                return await asyncio.to_thread(
                    extract, msg["html"].encode(), url, scope
                )
            target = msg.get("url", "")
            origin = next((a for a in assets if within(target, a)), None)
            permitted = scope if msg.get("document") else origin
            result = None
            if not permitted and within(target, scope):
                permitted = scope
            if permitted and within(target, permitted):
                try:
                    _, h, data, final = await reader.get(target, permitted)
                    budget -= len(data)
                    if budget < 0:
                        raise ValueError("渲染资源超过限额。")
                    if final == target:
                        result = {
                            "type": h.get("Content-Type", ""),
                            "headers": {
                                k: v
                                for k, v in h.items()
                                if k.lower()
                                in {
                                    "access-control-allow-origin",
                                    "content-security-policy",
                                    "cross-origin-resource-policy",
                                    "x-content-type-options",
                                    "cross-origin-opener-policy",
                                    "cross-origin-embedder-policy",
                                }
                            },
                            "data": base64.b64encode(data).decode(),
                        }
                except (ValueError, OSError):
                    pass
            if budget < 0:
                break
            proc.stdin.write(json.dumps(result).encode() + b"\n")
            await proc.stdin.drain()
        raise ValueError("隔离渲染未取得正文，请核对组件与获准资源范围。")

    try:
        return await asyncio.wait_for(serve(), 60)
    finally:
        proc.stdin.close()
        cleanup = await asyncio.create_subprocess_exec(
            docker,
            "rm",
            "-f",
            name,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
        )
        try:
            await asyncio.wait_for(cleanup.wait(), 8)
        finally:
            if proc.returncode is None:
                proc.kill()
            await proc.wait()
