"""在原实例在线时准备本任务候选，仅在复核通过后请求自动切换。"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
import shutil

import psutil

from . import policy, preflight
from . import state as tasks
from .paths import io_path
from .progress import blocking, tracking
from .progress import report as report_progress


def phase(request: dict, name: str, **values) -> None:
    previous = request.get("preparation", {})
    waiting = name in {
        "waiting_credentials",
        "waiting_decision",
        "blocked",
        "interrupted",
    }
    tasks.save(
        request,
        progress=None,
        preparation={
            **previous,
            "step": previous.get("step") if waiting else name,
            "phase": name,
            **values,
        },
    )


def claim(request: dict) -> None:
    """同一 launcher 内也只允许一个实际 worker 执行在线准备。"""
    from .restore import _worker_identity

    with tasks.mutation.mutation_guard(request["operation_id"]):
        current = tasks.load(request["operation_id"])
        if not current or current["revision"] != request["revision"]:
            raise RuntimeError("migration_record_changed")
        previous = request.get("preparation_worker")
        worker = _worker_identity()
        if previous and previous != worker:
            try:
                process = psutil.Process(int(previous["pid"]))
                if process.create_time() == previous["created_at"]:
                    raise RuntimeError("migration_preparation_executor_still_active")
            except psutil.NoSuchProcess:
                pass
        tasks.save(request, preparation_worker=worker, previous_worker=worker)


def checkpoint(request: dict) -> None:
    if tasks.cancellation_requested(request):
        raise asyncio.CancelledError


def discard_candidate(request: dict) -> None:
    """仅撤销尚未激活的本任务候选，归属不明时保留材料。"""
    from zhenxun.services.nonebot_store import storage

    with (
        tasks.mutation.mutation_guard(request["operation_id"]),
        storage.transaction_lock(),
    ):
        child = storage.pending_transaction()
        if not child:
            if (request.get("dependencies") or {}).get("staged"):
                raise RuntimeError("migration_preparation_child_missing")
            return
        if child.get("parent_operation_id") != request["operation_id"]:
            raise RuntimeError("migration_dependency_owner_changed")
        if (
            not child.get("preparation_only")
            or child.get("orm_write_started")
            or storage.load_manifest().get("active_generation")
            != child.get("base_manifest", {}).get("active_generation")
        ):
            raise RuntimeError("migration_preparation_activation_unconfirmed")
        child.update(state="failed", rollback_confirmed=True)
        storage.save_pending_transaction(child)
        storage.archive_settled()
        tasks.save(request, dependencies=None, prepared_candidate=None)


def _child(request: dict) -> dict | None:
    from zhenxun.services.nonebot_store import storage

    report = request.get("dependencies") or {}
    child = storage.pending_transaction()
    if not report.get("staged"):
        if child and child.get("parent_operation_id") == request["operation_id"]:
            raise RuntimeError("migration_preparation_child_binding_missing")
        return None
    if (
        not child
        or child.get("parent_operation_id") != request["operation_id"]
        or child.get("revision") != report.get("revision")
        or not child.get("preparation_only")
    ):
        raise RuntimeError("migration_preparation_child_changed")
    return child


async def _dependencies(request: dict, package: Path, choices: policy.Choices) -> None:
    from zhenxun.services.nonebot_store import runtime, storage

    from . import backup, restore_deps

    phase(request, "dependencies")
    database = json.loads((package / "database/manifest.json").read_text("utf-8"))
    tables = database["tables"]
    if not request.get("dependencies"):
        saved = json.loads((package / backup.DEPENDENCIES).read_text("utf-8"))
        selected = policy.selected_tables({**request, "excluded_tables": []}, tables)
        excluded = set()
        associations = {}
        omitted = {
            **choices.omissions.get("plugin", {}),
            **choices.omissions.get("requirement", {}),
        }
        if choices.supplement and selected:
            occupied = await preflight.occupied_tables(request, selected)
            for item in choices.supplement["items"]:
                if conflicts := occupied.intersection(item.get("tables", [])):
                    omitted[item["name"]] = "关联表已有数据，不覆盖：" + "、".join(
                        sorted(conflicts)
                    )

        def decide(key: str, reason: str) -> None:
            if not associations:
                associations.update(
                    restore_deps.plugin_associations(saved, tables, selected)
                )
            related = associations.get(key, {}).get("tables", [])
            kind = "requirement"
            if key in saved["plugins"]:
                kind = "plugin"
                module = saved["plugins"][key].get("module_name")
                if not module:
                    raise RuntimeError("migration_failed_plugin_scope_unknown:" + key)
                if module == "zhenxun" or module.startswith(
                    ("zhenxun.models", "zhenxun.builtin_plugins")
                ):
                    raise RuntimeError("本体数据表不能作为插件数据跳过")
                if related and policy.mode(request) == "replace_database":
                    raise RuntimeError(
                        f"完全替换不能遗漏 {key} 的数据表，"
                        "请修复依赖或中止后改用按表恢复"
                    )
            if not request.get("skip_failed"):
                choices.skip(kind, key, reason, related)
            excluded.update(related)

        files = (
            io_path(package / "files") if "plugins" in request["categories"] else None
        )
        report = await restore_deps.stage_restore(
            saved,
            request["skip_failed"],
            files,
            parent_operation_id=request["operation_id"],
            omitted=omitted,
            on_failure=decide,
            choices=choices,
            progress=tasks.progress_writer(request, "dependencies"),
        )
        skipped = report["skipped_plugins"] + report["skipped_requirements"]
        links = {key: associations[key] for key in skipped if key in associations}
        if links:
            await blocking(
                restore_deps.bind_skipped_sources,
                links,
                files,
                saved,
                choices.supplement,
            )
        for issue in choices.pending:
            if issue["kind"] in {"plugin", "requirement"}:
                issue.update(links.get(issue["name"], {}))
        tasks.save(
            request,
            associations=links,
            dependencies=None if choices.pending else report,
            excluded_tables=sorted(excluded),
            selected_count=len(selected - excluded),
            omissions=choices.omissions,
        )
    checkpoint(request)
    if not choices.pending:
        preflight.check_plugin_sources(request, package, tables)
    child = _child(request)
    if child is None:
        return
    phase(request, "building")
    build = await blocking(runtime._staged_build, child)
    if build is None:
        from zhenxun.services.runtime_mutation import runtime_mutation_coordinator

        async with runtime_mutation_coordinator.operation(
            "migration_preparation", owner=request["operation_id"]
        ):
            build = await runtime.prepare_generation(
                child, cancel_requested=lambda: tasks.cancellation_requested(request)
            )
        with (
            tasks.mutation.mutation_guard(request["operation_id"]),
            storage.transaction_lock(),
        ):
            current = _child(request)
            if not current or current.get("record_revision") != child.get(
                "record_revision"
            ):
                storage.remove_generation(build["generation"])
                raise RuntimeError("migration_preparation_child_changed")
            runtime.stage_generation(current, build)
            child = _child(request)
            if not child:
                raise RuntimeError("migration_preparation_child_changed")
    tasks.save(
        request,
        prepared_candidate={
            "revision": child["revision"],
            "generation": build["generation"],
            "digest": build["digest"],
        },
    )


def authorize(request: dict) -> None:
    """旧 worker 退出后将已核验候选授权给本次切换，禁止重新联网构建。"""
    from zhenxun.services.nonebot_store import runtime, storage

    with (
        tasks.mutation.mutation_guard(request["operation_id"]),
        storage.transaction_lock(),
    ):
        child = _child(request)
        if child is None:
            return
        build = runtime._staged_build(child)
        proof = request.get("prepared_candidate") or {}
        if not build or any(
            proof.get(key) != build.get(key) for key in ("generation", "digest")
        ):
            raise RuntimeError("migration_prepared_candidate_changed")
        child.update(
            preparation_only=False, prepared_for_migration=True, state="pending_restart"
        )
        storage.save_pending_transaction(child)


def hold(request: dict) -> None:
    """未写入原实例时收回候选激活权限，保留同任务准备材料。"""
    from zhenxun.services.nonebot_store import storage

    report = request.get("dependencies") or {}
    if not report.get("staged"):
        return
    with (
        tasks.mutation.mutation_guard(request["operation_id"]),
        storage.transaction_lock(),
    ):
        child = storage.pending_transaction()
        if (
            not child
            or child.get("parent_operation_id") != request["operation_id"]
            or child.get("revision") != report.get("revision")
            or child.get("orm_write_started")
            or storage.load_manifest().get("active_generation")
            != child.get("base_manifest", {}).get("active_generation")
        ):
            raise RuntimeError("migration_preparation_activation_unconfirmed")
        child.update(
            preparation_only=True, prepared_for_migration=False, state="preparing"
        )
        storage.save_pending_transaction(child)


async def run(
    request: dict,
    password: str | None,
    restart,
    confirmation: str | None = None,
    refresh_attempts: int = 0,
    *,
    decision: str | None = None,
    selected_items: list[dict] | None = None,
):
    """准备失败保留同任务重试材料，通过复核才进入停写窗口。"""
    from . import backup, restore

    claim(request)
    choices = policy.Choices(request)
    for item in selected_items or []:
        kind = item["kind"]
        choices.omissions.setdefault(kind, {})[item["name"]] = item["reason"]
        if decision == "skip_all":
            choices.automatic.add(kind)
    tasks.save(
        request,
        restart_info=None,
        omissions=choices.omissions,
        skip_all=sorted(choices.automatic),
    )
    phase(
        request,
        "checking",
        issue=None,
        issues=[],
        error=None,
        retryable=False,
        confirmation_required=False,
        password_required=False,
    )
    package, _ = restore._paths(request)
    extraction_pending = False
    fingerprint = request.get("archive_digest")
    try:
        checkpoint(request)
        if request["kind"] == "restore":
            source = Path(request["archive_path"])
            receipt = request["archive_stat"]
            stat = source.stat()
            if [stat.st_size, stat.st_mtime_ns] != receipt:
                raise RuntimeError("migration_source_package_changed")
            with tracking(request, "preparing"):
                fingerprint = await blocking(preflight.file_digest, source)
            if request.get("archive_digest") not in {None, fingerprint}:
                raise RuntimeError("migration_source_package_changed")
            if (
                not request.get("package_digest")
                and not password
                and await blocking(backup.is_encrypted, source)
            ):
                phase(
                    request,
                    "waiting_credentials",
                    password_required=True,
                    retryable=True,
                    error="请补充原备份包密码以继续准备，原实例未变更",
                )
                return
            if not request.get("package_digest"):
                if package.exists():
                    await blocking(shutil.rmtree, io_path(package))
                await blocking(preflight.archive_check, source, password, choices)
                phase(request, "extracting")
                with tracking(request, "preparing"):
                    manifest = await blocking(
                        backup.extract,
                        source,
                        package,
                        password,
                        choices,
                    )
                extraction_pending = bool(choices.pending)
                if set(request["categories"]) - set(manifest["categories"]):
                    raise RuntimeError("migration_package_categories_changed")
                phase(request, "validating")
                with tracking(request, "preparing"):
                    if fingerprint != await blocking(preflight.file_digest, source):
                        raise RuntimeError("migration_source_package_changed")
                    await blocking(preflight.validate_data, package / "database")
                    package_digest = (
                        None
                        if extraction_pending
                        else await blocking(preflight.tree_digest, package)
                    )
                tasks.save(
                    request,
                    archive_digest=fingerprint,
                    package_digest=package_digest,
                    unrestorable_files=[
                        path
                        for path in manifest["unrestorable_files"]
                        if path.startswith("files/")
                        and backup.category_for(path[6:]) in choices.categories
                        and not choices.omitted(path[6:])
                    ],
                    source_skipped_files=[
                        path
                        for path in manifest.get("skipped_files") or ()
                        if isinstance(path, str)
                        and backup.category_for(path) in choices.categories
                        and not choices.omitted(path)
                    ],
                    omissions=choices.omissions,
                )
            else:
                with tracking(request, "preparing"):
                    if request["package_digest"] != await blocking(
                        preflight.tree_digest, package
                    ):
                        raise RuntimeError("migration_prepared_package_changed")
        checkpoint(request)
        baseline = await blocking(preflight.environment)
        if request.get("preparation_environment") not in {None, baseline}:
            discard_candidate(request)
        tasks.save(request, preparation_environment=baseline)
        phase(request, "files")
        space = preflight.SpaceBudget()
        with tracking(request, "preparing"):
            file_targets = await blocking(
                preflight.files_check,
                request,
                package,
                choices,
                space=space,
            )
        tasks.save(request, omissions=choices.omissions, file_counts=choices.counts)
        if request["kind"] == "restore":
            await _dependencies(request, package, choices)
        checkpoint(request)
        phase(request, "database")
        with tracking(request, "preparing"):
            checked = await preflight.database_check(
                request,
                package if request["kind"] == "restore" else None,
                estimate=True,
            )
            previous = checked
            if request["kind"] == "switch":
                previous = await preflight.database_check(
                    {
                        **request,
                        "kind": "restore",
                        "db_url": request["previous_db_url"],
                        "snapshot_required": True,
                        "restore_mode": "replace_tables",
                    },
                    estimate=True,
                )
                if previous["identity"] == checked["identity"]:
                    raise RuntimeError("migration_same_database_identity")
            warnings = await blocking(
                preflight.database_space, space, request, package, checked, previous
            )
        if warnings:
            from zhenxun.services.log import logger

            checked["warnings"].extend(warnings)
            for warning in warnings:
                logger.warning(warning, "迁移")
        tasks.save(
            request,
            target_identity=checked["identity"],
            preflight_database=checked,
            target_preview=checked.get("preview"),
        )
        if choices.pending:
            pending = choices.pending
            phase(
                request,
                "waiting_decision",
                step="dependencies"
                if any(item["kind"] in {"plugin", "requirement"} for item in pending)
                else "files",
                issues=pending,
                issue=pending[0] if len(pending) == 1 else None,
                retryable=True,
                password_required=bool(password and extraction_pending),
                error=f"预检发现 {len(pending)} 项可选内容需要处理",
            )
            return
        if choices.supplement and any(
            name not in file_targets and not choices.omitted(name)
            for name in choices.files
        ):
            raise RuntimeError("原备份中的补充文件不可用，请核对备份及平台")
        if choices.supplement and not (
            file_targets or (request.get("dependencies") or {}).get("restored")
        ):
            raise RuntimeError("本轮没有可补充的项目，请中止本轮后重新选择")
        if request["kind"] == "restore":
            phase(request, "orm_check")
            orm = await preflight.orm_check(request, package)
            tasks.save(request, orm_preflight=orm)
        checkpoint(request)
        report = request.get("dependencies") or {}
        impact = {
            name: report.get(name)
            for name in (
                "nearby",
                "skipped_plugins",
                "skipped_requirements",
                "skip_reasons",
                "platform_only",
                "unsupported_requirements",
            )
        }
        impact["files"] = sorted(file_targets)
        if choices.supplement:
            impact["restored"] = report.get("restored", [])
            impact["tables"] = checked.get("tables", [])
        impact["omissions"] = choices.omissions
        impact["excluded_tables"] = request.get("excluded_tables", [])
        impact["structure"] = checked["structure"]
        impact_digest = preflight.digest(impact)
        previous_impact = request.get("confirmed_impact")
        changed = any(
            report.get(name)
            for name in ("nearby", "skipped_plugins", "skipped_requirements")
        )
        if (
            choices.supplement
            or choices.omissions
            or (previous_impact and previous_impact != impact_digest)
        ):
            changed = True
        if (
            changed
            and confirmation != impact_digest
            and previous_impact != impact_digest
        ):
            phase(
                request,
                "waiting_confirmation",
                confirmation_required=True,
                impact_digest=impact_digest,
                changes=impact,
                retryable=True,
            )
            return
        tasks.save(
            request, confirmed_impact=impact_digest, prepared_target_files=file_targets
        )
        phase(request, "rechecking", checks=checked, confirmation_required=False)
        with tracking(request, "preparing"):
            refreshed = await preflight.database_check(
                request, package if request["kind"] == "restore" else None
            )
            if (
                refreshed["identity"] != checked["identity"]
                or refreshed["structure"] != checked["structure"]
            ):
                raise RuntimeError("migration_preflight_database_changed")
            if file_targets != await blocking(preflight.files_check, request, package):
                raise RuntimeError("migration_preflight_files_changed")
            if await blocking(preflight.environment) != baseline:
                raise RuntimeError("migration_preflight_environment_changed")
            if request["kind"] == "restore":
                report_progress("复核插件数据库", "", unit="step")
                await preflight.orm_check(request, package)
                current_digest = await blocking(preflight.tree_digest, package)
                if current_digest != request["package_digest"]:
                    raise RuntimeError("migration_prepared_package_changed")
        checkpoint(request)
        tasks.save(request, preflight_ready=True, original_modified=False)
        phase(request, "switching", retryable=False)
        await restore._submit(request, restart)
    except asyncio.CancelledError:
        if tasks.cancellation_requested(request):
            await cancel(request)
        else:
            phase(
                request,
                "interrupted",
                retryable=True,
                error="准备已暂停，原实例未变更；重启后可继续原任务",
            )
        raise
    except policy.OptionalFailure as error:
        tasks.save(request, omissions=choices.omissions, archive_digest=fingerprint)
        phase(
            request,
            "waiting_decision",
            issue=error.item,
            retryable=True,
            error=str(error),
            password_required=bool(password and not request.get("package_digest")),
        )
    except Exception as error:
        if request["state"] == "preparing":
            if (
                str(error)
                in {
                    "migration_preflight_environment_changed",
                    "migration_preflight_database_changed",
                    "migration_preflight_files_changed",
                }
                and refresh_attempts < 1
            ):
                return await run(
                    request, password, restart, confirmation, refresh_attempts + 1
                )
            phase(request, "blocked", retryable=True, error=restore._message(error))
        else:
            raise
    finally:
        if request["state"] == "preparing":
            # 已校验的包留给原任务重试，未完成的解压内容不能复用。
            if request["kind"] == "restore" and not request.get("package_digest"):
                try:
                    task_root = tasks.task_path(request["operation_id"]).resolve()
                    if (
                        package.is_dir()
                        and not package.is_symlink()
                        and package.resolve().is_relative_to(task_root)
                    ):
                        await blocking(shutil.rmtree, io_path(package))
                except OSError as error:
                    tasks.save(request, cleanup_error=restore._message(error))
            tasks.save(request, preparation_worker=None)


async def cancel(request: dict) -> None:
    """执行器退出后清理本任务候选，不触发原实例或数据库回退。"""
    from . import restore

    try:
        discard_candidate(request)
        await blocking(restore.cleanup, request)
    except (OSError, RuntimeError) as error:
        phase(
            request, "cleanup_pending", error=restore._message(error), retryable=False
        )
        tasks.save(request, cleanup_error=restore._message(error))
        return
    tasks.finish(
        request, state="canceled", original_modified=False, preparation_worker=None
    )
