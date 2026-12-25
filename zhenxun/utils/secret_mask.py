import re

MASK = "••••••"
"""替代隐藏内容的文字"""
_NAME = r"(?:key(?!word|board)|token(?!iz)|passw(?:or)?d|cookie|secret)"
_SECRET_NAME = re.compile(_NAME, re.IGNORECASE)
_USERINFO = re.compile(r"(://)[^/@\s]+@")
_ASSIGNED = re.compile(
    rf"([\w-]*{_NAME}[\w-]*[\"']?\s*[=:]\s*[\"']?|--[\w-]*{_NAME}[\w-]*\s+)"
    r"(?:(?:bearer|basic)\s+)?[^\s&\"',;]+",
    re.IGNORECASE,
)
_BEARER = re.compile(r"\b(bearer|basic)\s+[\w\-.~+/=]{8,}", re.IGNORECASE)


def is_secret_name(name: str) -> bool:
    """判断配置名或参数名是否表示密钥、口令一类的内容

    参数:
        name: 名称

    返回:
        bool: 是否需要隐藏对应的值
    """
    return bool(_SECRET_NAME.search(name))


def mask_secret(value: str) -> str:
    """隐藏密钥的主体，足够长时保留首尾用于辨认

    参数:
        value: 原始内容

    返回:
        str: 隐藏后的内容，空内容原样返回
    """
    if len(value) < 16:
        return MASK if value else value
    return f"{value[:5]}{MASK}{value[-4:]}"


def mask_text(text: str) -> str:
    """隐藏文字中夹带的账号口令，包括链接里的账号、密钥参数和认证头

    参数:
        text: 原始文字

    返回:
        str: 隐藏后的文字
    """
    text = _USERINFO.sub(rf"\1{MASK}@", text)
    text = _BEARER.sub(rf"\1 {MASK}", text)
    return _ASSIGNED.sub(rf"\1{MASK}", text)
