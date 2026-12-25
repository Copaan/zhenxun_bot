from datetime import date, datetime, timedelta
import os
from pathlib import Path
import re
import time
from zoneinfo import ZoneInfo

DEFAULT_TIMEZONE = "Asia/Shanghai"
"""未配置 TIMEZONE 时使用的时区"""
_CRON_WEEKDAYS = ("sun", "mon", "tue", "wed", "thu", "fri", "sat")
"""crontab 星期序号对应的 APScheduler 星期名称"""
_ZONE_NAME = re.compile(r"^[A-Za-z0-9_+\-/]+$")

_LUNAR_START = date(1990, 1, 27)
"""农历 1990 年正月初一"""
_LUNAR_YEARS = [
    int(value, 16)
    for value in (
        "04af5 04970 064b0 074a3 0ea50 06b58 05ac0 0ab60 096d5 092e0 0c960 0d954 0d4a0 "
        "0da50 07552 056a0 0abb7 025d0 092d0 0cab5 0a950 0b4a0 0baa4 0ad50 055d9 04ba0 "
        "0a5b0 15176 052b0 0a930 07954 06aa0 0ad50 05b52 04b60 0a6e6 0a4e0 0d260 0ea65 "
        "0d530 05aa0 076a3 096d0 04afb 04ad0 0a4d0 1d0b6 0d250 0d520 0dd45 0b5a0 056d0 "
        "055b2 049b0 0a577 0a4b0 0aa50 1b255 06d20 0ada0 14b63 09370 049f8 04970 064b0 "
        "168a6 0ea50 06aa0 1a6c4 0aae0 092e0 0d2e3 0c960 0d557 0d4a0 0da50 05d55 056a0 "
        "0a6d0 055d4 052d0 0a9b8 0a950 0b4a0 0b6a6 0ad50 055a0 0aba4 0a5b0 052b0 0b273 "
        "06930 07337 06aa0 0ad50 14b55 04b60 0a570 054e4 0d160 0e968 0d520 0daa0 16aa6 "
        "056d0 04ae0 0a9d4 0a2d0 0d150 0f252 0d520"
    ).split()
]
"""农历 1990-2100 年的月份数据：低 4 位为闰月，4-15 位为一至十二月是否大月，
第 16 位为闰月是否大月"""
_LUNAR_FESTIVALS = {
    (1, 1): "春节",
    (1, 15): "元宵",
    (2, 2): "龙抬头",
    (5, 5): "端午",
    (7, 7): "七夕",
    (7, 15): "中元",
    (8, 15): "中秋",
    (9, 9): "重阳",
    (12, 8): "腊八",
    (12, 23): "小年",
}
"""农历节日（月, 日）"""
_SOLAR_FESTIVALS = {
    (1, 1): "元旦",
    (2, 14): "情人节",
    (3, 8): "妇女节",
    (3, 12): "植树节",
    (5, 1): "劳动节",
    (5, 4): "青年节",
    (6, 1): "儿童节",
    (7, 1): "建党节",
    (8, 1): "建军节",
    (9, 10): "教师节",
    (10, 1): "国庆",
    (12, 24): "平安夜",
    (12, 25): "圣诞",
}
"""公历节日（月, 日）"""


def check_timezone(name: str) -> str | None:
    """检查时区名称是否可用

    参数:
        name: IANA 时区名称，如 Asia/Shanghai

    返回:
        str | None: 错误信息，可用时为 None
    """
    if not _ZONE_NAME.fullmatch(name or ""):
        return "时区名称只能包含字母、数字和 _ + - /，例如 Asia/Shanghai"
    try:
        ZoneInfo(name)
    except Exception:
        return f"未知时区 {name}，请填写 IANA 时区名称，例如 Asia/Shanghai"
    return None


def apply_process_timezone(name: str) -> None:
    """把进程的本地时区设为指定时区，time.localtime、datetime.now 与日志时间
    都按该时区计算；系统缺少时区数据（如 Windows）时按当前的 UTC 偏移设置

    参数:
        name: IANA 时区名称
    """
    if hasattr(time, "tzset") and (Path("/usr/share/zoneinfo") / name).is_file():
        os.environ["TZ"] = name
        time.tzset()
        return
    offset = datetime.now(ZoneInfo(name)).utcoffset() or timedelta()
    if "TZ" not in os.environ and datetime.now().astimezone().utcoffset() == offset:
        return
    minutes = int(offset.total_seconds()) // 60
    sign, minutes = ("-", minutes) if minutes >= 0 else ("+", -minutes)
    os.environ["TZ"] = f"UTC{sign}{minutes // 60}:{minutes % 60:02d}"
    if hasattr(time, "tzset"):
        time.tzset()
    else:
        import ctypes

        ctypes.cdll.ucrtbase._tzset()


class TimeUtils:
    @staticmethod
    def zone() -> ZoneInfo:
        """Bot 使用的时区（.env.dev 的 TIMEZONE）

        返回:
            ZoneInfo: 时区
        """
        from zhenxun.configs.config import BotConfig

        return ZoneInfo(BotConfig.timezone)

    @classmethod
    def now(cls) -> datetime:
        """Bot 时区的当前时间

        返回:
            datetime: 带时区的当前时间
        """
        return datetime.now(cls.zone())

    @classmethod
    def get_day_start(cls, target_date: date | datetime | None = None) -> datetime:
        """获取某天的0点时间

        返回:
            datetime: 今天某天的0点时间
        """
        zone = cls.zone()
        if not target_date:
            target_date = datetime.now(zone)

        if isinstance(target_date, datetime) and target_date.tzinfo is None:
            target_date = target_date.replace(tzinfo=zone)

        return (
            target_date.replace(hour=0, minute=0, second=0, microsecond=0)
            if isinstance(target_date, datetime)
            else datetime.combine(target_date, datetime.min.time(), tzinfo=zone)
        )

    @classmethod
    def is_valid_date(cls, date_text: str, separator: str = "-") -> bool:
        """日期是否合法

        参数:
            date_text: 日期
            separator: 分隔符

        返回:
            bool: 日期是否合法
        """
        try:
            datetime.strptime(date_text, f"%Y{separator}%m{separator}%d")
            return True
        except ValueError:
            return False

    @classmethod
    def parse_time_string(cls, time_str: str) -> int:
        """
        将带有单位的时间字符串 (e.g., "10s", "5m", "1h", "1d") 解析为总秒数。
        """
        time_str = time_str.lower().strip()
        match = re.match(r"^(\d+)([smhd])$", time_str)
        if not match:
            raise ValueError(
                f"无效的时间格式: '{time_str}'。请使用如 '30s', '10m', '2h', '1d'的格式"
            )

        value, unit = int(match.group(1)), match.group(2)

        if unit == "s":
            return value
        if unit == "m":
            return value * 60
        if unit == "h":
            return value * 3600
        if unit == "d":
            return value * 86400
        return 0

    @classmethod
    def parse_interval_to_dict(cls, interval_str: str) -> dict:
        """
        将时间间隔字符串解析为 APScheduler 的 interval 触发器所需的字典。
        """
        time_str_lower = interval_str.lower().strip()
        match = re.match(r"^(\d+)([smhd])$", time_str_lower)
        if not match:
            raise ValueError(
                "时间间隔格式错误, 请使用如 '30m', '2h', '1d', '10s' 的格式。"
            )

        value, unit = int(match.group(1)), match.group(2)

        if unit == "s":
            return {"seconds": value}
        if unit == "m":
            return {"minutes": value}
        if unit == "h":
            return {"hours": value}
        if unit == "d":
            return {"days": value}
        return {}

    @staticmethod
    def crontab_weekday(field: str) -> str:
        """把标准 crontab 的星期字段转为 APScheduler 的星期名称（APScheduler 的数字
        0 表示周一，crontab 的 0 表示周日）

        参数:
            field: 星期字段，支持 *、列表、范围与步长

        返回:
            str: 逗号分隔的星期名称，* 原样返回

        异常:
            ValueError: 字段无效
        """

        def weekday(token: str) -> int:
            if token.isdigit() and int(token) <= 7:
                return int(token)
            if token in _CRON_WEEKDAYS:
                return _CRON_WEEKDAYS.index(token)
            raise ValueError(f"星期 {token} 无效")

        if field == "*":
            return field
        days: set[int] = set()
        for part in field.lower().split(","):
            base, _, step = part.partition("/")
            if step and not (step.isdigit() and int(step) > 0):
                raise ValueError(f"步长 {step} 无效")
            if base == "*":
                start, end = 0, 6
            elif "-" in base:
                start, end = (weekday(t) for t in base.split("-", 1))
                if start and not end:
                    end = 7
            else:
                start = weekday(base)
                end = 6 if step else start
            if start > end:
                raise ValueError(f"星期范围 {base} 无效")
            days.update(d % 7 for d in range(start, end + 1, int(step or 1)))
        return ",".join(_CRON_WEEKDAYS[d] for d in sorted(days))

    @classmethod
    def format_duration(cls, seconds: float) -> str:
        """
        将秒数格式化为易于阅读的字符串 (例如 "1小时5分钟", "30.5秒")
        """
        seconds = round(seconds, 1)
        if seconds < 0.1:
            return "不到1秒"
        if seconds < 60:
            return f"{seconds}秒"

        minutes, sec_remainder = divmod(int(seconds), 60)

        if minutes < 60:
            if sec_remainder == 0:
                return f"{minutes}分钟"
            return f"{minutes}分钟{sec_remainder}秒"

        hours, rem_minutes = divmod(minutes, 60)
        if rem_minutes == 0:
            return f"{hours}小时"
        return f"{hours}小时{rem_minutes}分钟"

    @staticmethod
    def lunar(day: date) -> tuple[int, int, bool, int] | None:
        """公历日期转为农历年月日

        参数:
            day: 公历日期

        返回:
            tuple[int, int, bool, int] | None: 农历年、月、是否闰月、日，
                超出数据范围时为 None
        """
        offset = (day - _LUNAR_START).days
        if offset < 0:
            return None
        for index, info in enumerate(_LUNAR_YEARS):
            leap = info & 0xF
            months = [(m, False, 29 + (info >> (16 - m) & 1)) for m in range(1, 13)]
            if leap:
                months.insert(leap, (leap, True, 29 + (info >> 16 & 1)))
            for month, is_leap, length in months:
                if offset < length:
                    return _LUNAR_START.year + index, month, is_leap, offset + 1
                offset -= length
        return None

    @classmethod
    def lunar_date(cls, day: date) -> str | None:
        """公历日期转为农历日期文本

        参数:
            day: 公历日期

        返回:
            str | None: 如 "农历丙午年 九月廿六"，超出数据范围时为 None
        """
        if not (lunar := cls.lunar(day)):
            return None
        year, month, is_leap, number = lunar
        stem = "甲乙丙丁戊己庚辛壬癸"[(year - 4) % 10]
        branch = "子丑寅卯辰巳午未申酉戌亥"[(year - 4) % 12]
        name = ("闰" if is_leap else "") + "正二三四五六七八九十冬腊"[month - 1]
        day_name = {10: "初十", 20: "二十", 30: "三十"}.get(number) or (
            "初十廿"[number // 10] + "一二三四五六七八九"[number % 10 - 1]
        )
        return f"农历{stem}{branch}年 {name}月{day_name}"

    @classmethod
    def festival(cls, day: date) -> str | None:
        """日期对应的节日简称，农历节日优先

        参数:
            day: 公历日期

        返回:
            str | None: 如 "中秋"、"国庆"，不是节日时为 None
        """
        lunar = cls.lunar(day)
        if lunar and not lunar[2]:
            if name := _LUNAR_FESTIVALS.get((lunar[1], lunar[3])):
                return name
            tomorrow = cls.lunar(day + timedelta(days=1))
            if tomorrow and tomorrow[1:] == (1, False, 1):
                return "除夕"
        if day.month in (4, 12):
            # 清明、冬至按 21 世纪节气通式计算，2021 年冬至为例外
            y = day.year % 100
            base = 4.81 if day.month == 4 else 21.94
            term = int(y * 0.2422 + base) - y // 4
            if (day.year, day.month) == (2021, 12):
                term -= 1
            if day.day == term:
                return "清明" if day.month == 4 else "冬至"
        if day.weekday() == 6 and (day.month, (day.day - 1) // 7) in ((5, 1), (6, 2)):
            return "母亲节" if day.month == 5 else "父亲节"
        return _SOLAR_FESTIVALS.get((day.month, day.day))
