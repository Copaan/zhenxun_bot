from typing import Annotated, Any

from nonebot.dependencies import Dependent
from nonebot.params import Depends
from nonebot_plugin_uninfo import Session

from zhenxun.services.uninfo_patch import get_event_session

EventUninfo = Annotated[Session, Depends(get_event_session)]


class FastHandler(Dependent[Any]):
    """显式使用快速求值，保留 Matcher 的依赖缓存、上下文和退出栈。"""

    async def __call__(self, **kwargs: Any) -> Any:
        # 注册时不提前加载 hooks 插件。
        from zhenxun.builtin_plugins.hooks.auth.fast_eval import fast_eval_dependent

        return await fast_eval_dependent(self, **kwargs)
