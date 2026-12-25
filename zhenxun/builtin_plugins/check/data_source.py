import contextlib
from dataclasses import dataclass
from datetime import datetime, timezone
from functools import cache
import os
from pathlib import Path
import platform
import subprocess

import nonebot
from nonebot.utils import run_sync
import psutil
from pydantic import BaseModel

from zhenxun.configs.config import BotConfig
from zhenxun.services.help_service import is_night_mode
from zhenxun.services.log import logger
from zhenxun.services.startup import startup_coordinator
from zhenxun.utils.http_utils import AsyncHttpx

BAIDU_URL = "https://www.baidu.com/"
GOOGLE_URL = "https://www.google.com/"

VERSION_FILE = Path() / "__version__"


def _bot_uptime() -> str:
    """返回本次真寻启动至今的时长，满一天时在时分秒前附加天数。"""
    started = datetime.fromisoformat(startup_coordinator.started_at)
    elapsed = datetime.now(timezone.utc) - started
    days, rest = divmod(max(0, int(elapsed.total_seconds())), 86400)
    hours, rest = divmod(rest, 3600)
    minutes, seconds = divmod(rest, 60)
    clock = f"{hours:02}:{minutes:02}:{seconds:02}"
    return f"{days} 天 {clock}" if days else clock


def _process_memory() -> str:
    """返回当前真寻进程的常驻内存（RSS），不含子进程。"""
    try:
        rss = psutil.Process().memory_info().rss
    except (psutil.Error, OSError):
        return "未知"
    if rss >= 1024**3:
        return f"{rss / 1024**3:.2f} GiB"
    return f"{rss / 1024**2:.1f} MiB"


def _sysfs_cpu_freq() -> float:
    """读取 Linux sysfs 中所有核心的最高频率

    返回:
        float: 频率（MHz），无法获取时为 0
    """
    best = 0
    for cpu in Path("/sys/devices/system/cpu").glob("cpu[0-9]*"):
        for name in ("cpuinfo_max_freq", "scaling_max_freq", "scaling_cur_freq"):
            with contextlib.suppress(OSError, ValueError):
                best = max(best, int((cpu / "cpufreq" / name).read_text().strip()))
                break
    return best / 1000


def _cpuinfo_freq() -> float:
    """读取 /proc/cpuinfo 中的 cpu MHz

    返回:
        float: 频率（MHz），无法获取时为 0
    """
    best = 0.0
    with contextlib.suppress(OSError, UnicodeDecodeError):
        for line in Path("/proc/cpuinfo").read_text(encoding="utf-8").splitlines():
            key, _, value = line.partition(":")
            if key.strip().lower() == "cpu mhz":
                with contextlib.suppress(ValueError):
                    best = max(best, float(value))
    return best


def _command_freq(args: list[str], keys: tuple[str, ...], scale: float) -> float:
    """执行命令并按优先级读取频率字段

    参数:
        args: 命令参数
        keys: 依次尝试的字段名，为空时把整段输出当作数值
        scale: 换算为 MHz 的除数

    返回:
        float: 频率（MHz），无法获取时为 0
    """
    with contextlib.suppress(OSError, subprocess.SubprocessError, ValueError):
        env = {**os.environ, "LC_ALL": "C"}
        result = subprocess.run(
            args, capture_output=True, text=True, env=env, timeout=5
        )
        if result.returncode != 0:
            return 0
        if not keys:
            return float(result.stdout.strip()) / scale
        fields = {}
        for line in result.stdout.splitlines():
            key, _, value = line.partition(":")
            fields[key.strip()] = value.strip()
        for key in keys:
            if fields.get(key):
                return float(fields[key].replace(",", ".")) / scale
    return 0


def get_cpu_freq() -> float:
    """获取 CPU 频率，psutil 获取不到时依次读取 sysfs、/proc/cpuinfo、lscpu 与 sysctl

    返回:
        float: 频率（GHz），无法获取时为 0
    """
    with contextlib.suppress(Exception):
        if freq := psutil.cpu_freq():
            if mhz := freq.current or freq.max:
                return round(mhz / 1000, 2)
    system = platform.system()
    if system == "Linux":
        mhz = (
            _sysfs_cpu_freq()
            or _cpuinfo_freq()
            or _command_freq(["lscpu"], ("CPU max MHz", "CPU MHz"), 1)
        )
    elif system == "Darwin":
        mhz = _command_freq(
            ["sysctl", "-n", "hw.cpufrequency_max"], (), 1_000_000
        ) or _command_freq(["sysctl", "-n", "hw.cpufrequency"], (), 1_000_000)
    else:
        mhz = 0
    return round(mhz / 1000, 2)


@cache
def get_cpu_brand() -> str:
    """获取 CPU 型号

    依次读取 Windows 注册表、macOS sysctl、Linux /proc/cpuinfo 与 lscpu，
    都无法获取时使用 platform.processor()。

    返回:
        str: CPU 型号，无法获取时为 Unknown
    """
    system = platform.system()
    if system == "Windows":
        with contextlib.suppress(OSError):
            import winreg

            with winreg.OpenKey(
                winreg.HKEY_LOCAL_MACHINE,
                r"HARDWARE\DESCRIPTION\System\CentralProcessor\0",
            ) as key:
                if brand := str(winreg.QueryValueEx(key, "ProcessorNameString")[0]):
                    return brand.strip()
    elif system == "Darwin":
        with contextlib.suppress(OSError, subprocess.SubprocessError):
            result = subprocess.run(
                ["sysctl", "-n", "machdep.cpu.brand_string"],
                capture_output=True,
                text=True,
                timeout=5,
            )
            if result.returncode == 0 and result.stdout.strip():
                return result.stdout.strip()
    else:
        with contextlib.suppress(OSError, UnicodeDecodeError):
            with open("/proc/cpuinfo", encoding="utf-8") as f:
                for line in f:
                    key, _, value = line.partition(":")
                    if key.strip() == "model name" and value.strip():
                        return value.strip()
        with contextlib.suppress(OSError, subprocess.SubprocessError):
            env = os.environ.copy()
            env["LC_ALL"] = "C"
            result = subprocess.run(
                ["lscpu"], capture_output=True, text=True, env=env, timeout=5
            )
            for line in result.stdout.splitlines():
                key, _, value = line.partition(":")
                if key.strip() == "Model name" and value.strip():
                    return value.strip()
    return platform.processor() or "Unknown"


@dataclass
class CPUInfo:
    core: int | None
    """CPU 物理核心数"""
    usage: float
    """CPU 占用百分比，取值范围(0,100]"""
    freq: float
    """CPU 的时钟速度（单位：GHz）"""

    @classmethod
    def get_cpu_info(cls):
        cpu_core = psutil.cpu_count(logical=False) or psutil.cpu_count()
        cpu_usage = psutil.cpu_percent(interval=0.1)
        return CPUInfo(core=cpu_core, usage=cpu_usage, freq=get_cpu_freq())


@dataclass
class RAMInfo:
    """RAM 信息（单位：GiB）"""

    total: float
    """RAM 总量"""
    usage: float
    """当前 RAM 占用量/GiB"""

    @classmethod
    def get_ram_info(cls):
        memory = psutil.virtual_memory()
        ram_total = round(memory.total / (1024**3), 2)
        ram_usage = round(memory.used / (1024**3), 2)

        return RAMInfo(total=ram_total, usage=ram_usage)


@dataclass
class SwapMemory:
    """Swap 信息（单位：GiB）"""

    total: float
    """Swap 总量"""
    usage: float
    """当前 Swap 占用量/GiB"""

    @classmethod
    def get_swap_info(cls):
        swap = psutil.swap_memory()
        swap_total = round(swap.total / (1024**3), 2)
        swap_usage = round(swap.used / (1024**3), 2)

        return SwapMemory(total=swap_total, usage=swap_usage)


@dataclass
class DiskInfo:
    """硬盘信息"""

    total: float
    """硬盘总量"""
    usage: float
    """当前硬盘占用量/GiB"""

    @classmethod
    def get_disk_info(cls):
        disk_root = Path().resolve().anchor  # 跨平台：取当前工作目录所在盘的根
        disk = psutil.disk_usage(disk_root)
        disk_total = round(disk.total / (1024**3), 2)
        disk_usage = round(disk.used / (1024**3), 2)

        return DiskInfo(total=disk_total, usage=disk_usage)


class SystemInfo(BaseModel):
    """系统信息"""

    cpu: CPUInfo
    """CPU信息"""
    ram: RAMInfo
    """RAM信息"""
    swap: SwapMemory
    """SWAP信息"""
    disk: DiskInfo
    """DISK信息"""

    def get_system_info(self):
        return {
            "cpu_info": " · ".join(
                part
                for part in (
                    f"{self.cpu.core} 核" if self.cpu.core else "",
                    f"{self.cpu.freq} GHz" if self.cpu.freq else "",
                )
                if part
            ),
            "cpu_process": self.cpu.usage,
            "ram_info": f"{self.ram.usage} / {self.ram.total} GiB",
            "ram_process": (
                0 if self.ram.total == 0 else (self.ram.usage / self.ram.total * 100)
            ),
            "swap_enabled": self.swap.total > 0,
            "swap_info": f"{self.swap.usage} / {self.swap.total} GiB",
            "swap_process": (
                0 if self.swap.total == 0 else (self.swap.usage / self.swap.total * 100)
            ),
            "disk_info": f"{self.disk.usage} / {self.disk.total} GiB",
            "disk_process": (
                0 if self.disk.total == 0 else (self.disk.usage / self.disk.total * 100)
            ),
        }


@run_sync
def __build_status() -> dict:
    """在线程中采集系统资源及真寻进程快照。"""
    cpu = CPUInfo.get_cpu_info()
    ram = RAMInfo.get_ram_info()
    swap = SwapMemory.get_swap_info()
    disk = DiskInfo.get_disk_info()

    data = SystemInfo(cpu=cpu, ram=ram, swap=swap, disk=disk).get_system_info()
    data["uptime"] = _bot_uptime()
    data["process_memory"] = _process_memory()
    data["brand_raw"] = get_cpu_brand()
    return data


async def __get_network_info():
    """网络请求"""
    baidu, google = True, True
    try:
        await AsyncHttpx.get(BAIDU_URL, timeout=5)
    except Exception as e:
        logger.warning("自检：百度无法访问...", e=e)
        baidu = False
    try:
        await AsyncHttpx.get(GOOGLE_URL, timeout=5)
    except Exception as e:
        logger.warning("自检：谷歌无法访问...", e=e)
        google = False
    return baidu, google


def __get_version() -> str | None:
    """获取版本信息"""
    if VERSION_FILE.exists():
        with open(VERSION_FILE, encoding="utf-8") as f:
            if text := f.read():
                return text.split(":")[-1].strip()
    return None


async def get_status_info() -> dict:
    """获取自检页面数据"""
    data = await __build_status()

    system = platform.uname()
    baidu, google = await __get_network_info()
    data["baidu"] = baidu
    data["google"] = google

    data["system"] = f"{system.system} {system.release}"
    data["version"] = __get_version()
    data["plugin_count"] = len(nonebot.get_loaded_plugins())
    data["nickname"] = BotConfig.self_nickname
    data["night"] = is_night_mode()
    return data
