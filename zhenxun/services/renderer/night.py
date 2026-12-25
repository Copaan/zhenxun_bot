import contextlib
from datetime import datetime

from zhenxun.configs.config import Config

__all__ = ["is_night_mode"]


def is_night_mode(now: datetime | None = None) -> bool:
    """判断图片是否使用夜间配色

    参数:
        now: 判断用的时间，默认为当前时间

    返回:
        bool: 使用暗色主题，或开启了自动切换且处于夜间时段时为 True
    """
    if Config.get_config("UI", "THEME", "default") == "dark":
        return True
    if not Config.get_config("help", "AUTO_NIGHT_MODE", True):
        return False
    start, end = 19, 7
    hours = str(Config.get_config("help", "NIGHT_HOURS", "19-7"))
    with contextlib.suppress(ValueError):
        start, end = (int(value) % 24 for value in hours.split("-"))
    hour = (now or datetime.now()).hour
    if start > end:
        return hour >= start or hour < end
    return start <= hour < end
