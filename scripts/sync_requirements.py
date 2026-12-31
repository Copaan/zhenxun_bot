"""从本体声明生成兼容 pip 的直接依赖列表，不读取或重写锁文件。"""

import argparse
from pathlib import Path

try:
    import tomllib
except ModuleNotFoundError:
    import tomli as tomllib


def render(project: dict) -> str:
    """保留原始声明顺序、extras 和平台标记，可选依赖只作注释。"""
    lines = list(project["dependencies"])
    for extra, values in project.get("optional-dependencies", {}).items():
        label = "Telegram 适配器" if extra == "telegram" else extra
        lines.append(f"# 可选：{label}（uv sync --extra {extra}）")
        lines.extend(f"# {value}" for value in values)
    return "\n".join(lines) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="仅检查，不写入")
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    project = tomllib.loads((root / "pyproject.toml").read_text("utf-8"))["project"]
    expected = render(project)
    target = root / "requirements.txt"
    if target.is_file() and target.read_text("utf-8") == expected:
        return
    if args.check:
        parser.error("依赖声明不一致，请运行 python scripts/sync_requirements.py")
    target.write_text(expected, encoding="utf-8", newline="\n")


if __name__ == "__main__":
    main()
