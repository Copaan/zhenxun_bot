from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, StrictBool

from zhenxun.utils.enum import BlockType


class GlobalSelection(BaseModel):
    modules: list[str] = Field(min_length=1, max_length=256)
    expected_revision: str = Field(min_length=64, max_length=64)


class PluginRangeUpdate(GlobalSelection):
    block_type: BlockType | None
    set_range: bool = False


class GlobalToggle(GlobalSelection):
    target: Literal["tasks", "task_defaults", "plugin_defaults"]
    enabled: bool


class TaskDefaultUpdate(BaseModel):
    module: str = Field(min_length=1, max_length=255)
    default_status: bool
    expected_revision: str = Field(min_length=64, max_length=64)


class AccountPolicyUpdate(BaseModel):
    expected_revision: str = Field(min_length=64, max_length=64)
    block_plugins: list[str] = Field(default_factory=list)
    block_tasks: list[str] = Field(default_factory=list)


class GroupPolicyUpdate(AccountPolicyUpdate):
    forced_plugins: list[str] | None = None
    forced_tasks: list[str] | None = None
    touched_tasks: list[str] | None = None


class FeatureGroupTarget(BaseModel):
    model_config = ConfigDict(extra="forbid")

    platform_scope: str = Field(min_length=1, max_length=32)
    group_id: str = Field(min_length=1, max_length=191)
    channel_id: str = Field(max_length=191)
    expected_revision: str = Field(pattern="^[0-9a-f]{64}$")


class FeatureGroupsUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    kind: Literal["plugins", "tasks"]
    module: str = Field(min_length=1, max_length=255)
    enabled: StrictBool
    targets: list[FeatureGroupTarget] = Field(min_length=1, max_length=32)


class PolicyCreate(BaseModel):
    name: str = Field(min_length=1, max_length=80)
    description: str = Field(default="", max_length=255)
    source_bot_id: str | None = Field(default=None, max_length=255)
    source_revision: str | None = Field(default=None, min_length=64, max_length=64)
    block_plugins: list[str] = Field(default_factory=list)
    block_tasks: list[str] = Field(default_factory=list)
    bind_bot_ids: list[str] = Field(default_factory=list)
    expected_revisions: dict[str, str] = Field(default_factory=dict)


class PolicyUpdate(BaseModel):
    expected_revision: str = Field(min_length=64, max_length=64)
    name: str = Field(min_length=1, max_length=80)
    description: str = Field(default="", max_length=255)
    block_plugins: list[str] = Field(default_factory=list)
    block_tasks: list[str] = Field(default_factory=list)


class PolicyBindingUpdate(BaseModel):
    policy_id: int = Field(gt=0)
    expected_policy_revision: str | None = Field(
        default=None, min_length=64, max_length=64
    )
    bot_ids: list[str] = Field(min_length=1)
    expected_revisions: dict[str, str]


class PolicyCopy(BaseModel):
    source_bot_id: str = Field(min_length=1, max_length=255)
    source_revision: str = Field(min_length=64, max_length=64)
    target_bot_ids: list[str] = Field(min_length=1)
    expected_revisions: dict[str, str]


class ScopedPolicyImport(AccountPolicyUpdate):
    bot_id: str = Field(min_length=1, max_length=191)
    platform_scope: str = Field(min_length=1, max_length=32)
    group_id: str = Field(min_length=1, max_length=191)
    channel_id: str = Field(default="", max_length=191)
    forced_plugins: list[str] = Field(default_factory=list)
    forced_tasks: list[str] = Field(default_factory=list)


class AccountPolicyImport(AccountPolicyUpdate):
    bot_id: str
    policy_id: int | None = None


class TemplatePolicyImport(PolicyUpdate):
    id: int
    bound_bot_ids: list[str] | None = None


class GlobalFeatureImport(BaseModel):
    status: bool
    block_type: BlockType | None = None
    default_status: bool


class GlobalPolicyImport(BaseModel):
    expected_revision: str = Field(min_length=64, max_length=64)
    plugins: dict[str, GlobalFeatureImport]


class GlobalTaskPolicyImport(BaseModel):
    expected_revision: str = Field(min_length=64, max_length=64)
    tasks: dict[str, GlobalFeatureImport]


class PolicyDocument(BaseModel):
    version: int = Field(default=1, ge=1, le=1)
    scopes: list[ScopedPolicyImport] = Field(default_factory=list)
    accounts: list[AccountPolicyImport] = Field(default_factory=list)
    policies: list[TemplatePolicyImport] = Field(default_factory=list)
    global_policy: GlobalPolicyImport | None = None
    global_tasks: GlobalTaskPolicyImport | None = None
