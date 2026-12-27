"""检查并合并 DSH 桌面 profile 中属于当前真寻实例的接入项。"""

from io import StringIO
import json
import os
from pathlib import Path
import tempfile
from urllib.parse import urlsplit
from urllib.request import url2pathname

from filelock import FileLock, Timeout
from ruamel.yaml import YAML, YAMLError
from ruamel.yaml.comments import CommentedSeq

from .dsh_desktop import LEGACY_EXECUTOR, DshUnavailable

_BRIDGE_IDS = {"zhenxun-forwarding-retry", "zhenxun-bridge"}


def _conflict() -> DshUnavailable:
    return DshUnavailable("桌面接入项重复、已自定义或不属于当前真寻，未覆盖配置。")


def _guard_path(name) -> Path | None:
    if not isinstance(name, str):
        return None
    uri = urlsplit(name)
    if uri.scheme == "file" and not uri.netloc and not uri.fragment:
        return Path(url2pathname(uri.path))
    if not uri.scheme and Path(name).name == "dsh_guard.mjs":
        return Path(name)
    return None


def _same_path(left: Path | None, right: Path | None) -> bool:
    if left is None or right is None:
        return False
    try:
        return left.resolve() == right.resolve()
    except OSError:
        return False


def _update_guard(row: dict, wanted: dict) -> bool:
    config = row.get("config")
    if (
        set(row) - {"id", "name", "config"}
        or not isinstance(config, dict)
        or set(config) != {"root", "mode"}
        or config["mode"] != wanted["config"]["mode"]
        or not isinstance(config["root"], str)
    ):
        raise _conflict()
    current_root = Path(config["root"])
    wanted_root = Path(wanted["config"]["root"])
    current_guard = _guard_path(row.get("name"))
    wanted_guard = _guard_path(wanted["name"])
    same_instance = _same_path(current_root, wanted_root) and _same_path(
        current_guard, wanted_guard
    )
    stale_moved = (
        current_guard is not None
        and current_guard.name == "dsh_guard.mjs"
        and not current_guard.exists()
        and not current_root.exists()
    )
    if not (same_instance or stale_moved):
        raise _conflict()
    changed = False
    if row["name"] != wanted["name"]:
        row["name"] = wanted["name"]
        changed = True
    if config["root"] != wanted["config"]["root"]:
        config["root"] = wanted["config"]["root"]
        changed = True
    return changed


def _is_standard_compaction(node: dict, wanted: dict) -> bool:
    if (
        node.get("id") != wanted["id"]
        or node.get("name") != wanted["name"]
        or node.get("group") is not True
        or not isinstance(items := node.get("config"), list)
        or not all(isinstance(p, dict) for p in items)
    ):
        return False
    # 只迁移真寻生成过的默认项，不因 ID 相同而覆写自定义压缩策略。
    basic, pruner = wanted["config"]
    defaults = {"maxOverflowRetries": 0, "compactionRetries": 0}
    allowed = [
        pruner,
        {**basic, "config": defaults},
        {**basic, "config": {"maxOverflowRetries": 0}},
    ]
    return all(item in allowed for item in items)


def _update_chat(row: dict, wanted: dict) -> bool:
    config = row.get("config")
    if (
        row.get("id") != wanted["id"]
        or row.get("name") != wanted["name"]
        or set(row) - {"id", "name", "config"}
        or not isinstance(config, dict)
        or config.get("id") != wanted["config"]["id"]
        or not isinstance(plugins := config.get("plugins"), list)
        or not all(isinstance(p, dict) for p in plugins)
    ):
        raise _conflict()
    expected = wanted["config"]["plugins"]
    compaction, guard = expected[0], expected[-1]
    executor = LEGACY_EXECUTOR
    by_id = {p.get("id"): p for p in plugins}
    existing_compaction = by_id.get(compaction["id"])
    if (
        len(by_id) != len(plugins)
        or by_id.keys() - {compaction["id"], executor["id"], guard["id"]}
        or guard["id"] not in by_id
        or (
            existing_compaction is not None
            and existing_compaction != compaction
            and not _is_standard_compaction(existing_compaction, compaction)
        )
        or by_id.get(executor["id"], executor) != executor
    ):
        raise _conflict()
    changed = _update_guard(by_id[guard["id"]], guard)
    if executor in expected and executor["id"] not in by_id:
        plugins.insert(0, executor.copy())
        changed = True
    elif executor not in expected and executor["id"] in by_id:
        plugins.remove(by_id[executor["id"]])
        changed = True
    if existing_compaction is None:
        plugins.insert(0, compaction)
        changed = True
    elif existing_compaction != compaction:
        idx = plugins.index(existing_compaction)
        plugins[idx] = compaction
        changed = True
    return changed


def _containers(roots):
    """遍历 YAML 容器，并标出别名再次引用的同一对象。"""
    pending, seen = list(roots), set()
    while pending:
        node = pending.pop()
        if not isinstance(node, list | dict):
            continue
        repeated = id(node) in seen
        yield node, repeated
        if not repeated:
            seen.add(id(node))
            pending.extend(node.values() if isinstance(node, dict) else node)


def _inserted(items, top: bool):
    """遍历 Cordis 插入的条目和组，不把预设内的插件当成宿主组件。"""
    if not isinstance(items, list) or not all(isinstance(r, dict) for r in items):
        raise DshUnavailable("桌面补丁的 insert 列表无法识别，未覆盖配置。")
    for row in items:
        yield row, top
        if row.get("group") is True and isinstance(row.get("config"), list):
            yield from _inserted(row["config"], False)


def _merge(rows, chat, bridge) -> list[str]:
    if not isinstance(rows, list) or not all(isinstance(r, dict) for r in rows):
        raise DshUnavailable("桌面补丁不是有效的配置项列表，未覆盖配置。")
    found = {}
    changed = []
    reserved = {chat["id"], *_BRIDGE_IDS}
    targets = set()
    for patch in rows:
        if patch.get("id"):
            targets.add(patch["id"])
        if "insert" not in patch:
            continue
        for row, top in _inserted(patch["insert"], set(patch) == {"insert"}):
            key, cfg = row.get("id"), row.get("config")
            if key == chat["id"] or (
                row.get("name") == chat["name"]
                and isinstance(cfg, dict)
                and cfg.get("id") == chat["config"]["id"]
            ):
                kind = "chat"
            elif key in _BRIDGE_IDS or (
                isinstance(cfg, dict)
                and cfg.get("mode") == "bridge"
                and (source := _guard_path(row.get("name")))
                and source.name == "dsh_guard.mjs"
            ):
                kind = "bridge"
            else:
                continue
            if kind in found or not top or not key:
                raise _conflict()
            reserved.add(key)
            found[kind] = row
    if reserved & targets:
        raise _conflict()
    additions = []
    for kind, wanted, update in (
        ("chat", chat, _update_chat),
        ("bridge", bridge, _update_guard),
    ):
        if kind not in found:
            additions.append(wanted)
        elif not update(found[kind], wanted):
            continue
        else:
            aliases = [node for node, repeat in _containers([rows]) if repeat]
            shared = {id(node) for node, _ in _containers(aliases)}
            if any(
                id(node) in shared or getattr(node, "merge", None)
                for node, _ in _containers([found[kind]])
            ):
                raise DshUnavailable("接入项使用了共享 YAML 锚点，未改动其他配置。")
        changed.append(kind)
    if additions:
        rows.append({"insert": additions})
    return changed


def _read(path: Path) -> bytes | None:
    try:
        return path.read_bytes()
    except FileNotFoundError:
        return None


def _prepare(raw: bytes | None, chat: dict, bridge: dict, *, render=False):
    codec = YAML(typ="rt")
    codec.preserve_quotes = True
    text = (raw or b"").decode("utf-8-sig")
    codec.line_break = "\r\n" if "\r\n" in text else "\n"
    rows = codec.load(text)
    prefix = ""
    if rows is None and all(
        not line.split("#", 1)[0].strip() for line in text.splitlines()
    ):
        prefix = text.rstrip("\r\n") + codec.line_break if text else ""
        rows = CommentedSeq()
    needs = _merge(rows, chat, bridge)
    if not needs or not render:
        return needs, None
    rows.fa.set_block_style()
    stream = StringIO()
    codec.dump(rows, stream)
    encoding = "utf-8-sig" if raw and raw.startswith(b"\xef\xbb\xbf") else "utf-8"
    return needs, (prefix + stream.getvalue()).encode(encoding)


def desktop_profile(home: Path, entries: tuple[dict, dict], *, write=False) -> dict:
    """检查或原子更新已初始化的桌面 profile，保留其他配置与上次原文备份。"""
    profile = home.resolve() / "profiles" / "desktop"
    path = profile / "cordis.patch.yml"
    try:
        if path.is_symlink() or profile.is_symlink():
            raise DshUnavailable("桌面配置路径被重定向，未操作。")
        manifest = json.loads((profile / "package.json").read_text("utf-8-sig"))
        if (
            not isinstance(manifest, dict)
            or manifest.get("name") != "dsh-profile-desktop"
        ):
            raise DshUnavailable("未识别到桌面 profile，请核对桌面数据目录。")
        if not write:
            needs, _ = _prepare(_read(path), *entries)
            return {"state": "needs_config" if needs else "current", "needs": needs}
        with FileLock(profile / ".zhenxun-profile.lock", timeout=3):
            raw = _read(path)
            _, content = _prepare(raw, *entries, render=True)
            if content is None:
                return {"state": "current", "changed": False}
            if _prepare(content, *entries)[0]:
                raise DshUnavailable("生成的桌面补丁未通过校验，未替换原文件。")
            backup = None
            fd, name = tempfile.mkstemp(dir=profile, suffix=".tmp")
            temporary = Path(name)
            try:
                with os.fdopen(fd, "wb") as f:
                    f.write(content)
                    f.flush()
                    os.fsync(f.fileno())
                if raw is not None:
                    backup = str(profile / "cordis.patch.yml.bak")
                    # 备份只保留第一次接管前的原始文件。
                    if not Path(backup).exists():
                        with tempfile.NamedTemporaryFile(
                            dir=profile, suffix=".tmp", delete=False
                        ) as saved:
                            saved.write(raw)
                        os.replace(saved.name, backup)
                if _read(path) != raw:
                    raise DshUnavailable("桌面配置已被其他程序修改，请刷新后重试。")
                os.replace(temporary, path)
            finally:
                temporary.unlink(missing_ok=True)
            if _prepare(_read(path), *entries)[0]:
                raise DshUnavailable("磁盘中的桌面补丁未通过回读校验，请刷新检查。")
            return {"state": "current", "changed": True, "backup": backup}
    except Timeout as exc:
        raise DshUnavailable("另一项桌面配置操作尚未完成，请刷新后重试。") from exc
    except FileNotFoundError as exc:
        raise DshUnavailable(
            "桌面 profile 尚未初始化，请先打开桌面并核对数据目录。"
        ) from exc
    except (YAMLError, ValueError, TypeError, OSError, RecursionError) as exc:
        raise DshUnavailable(
            "桌面配置无法解析或读写，请检查文件格式及目录权限。"
        ) from exc
