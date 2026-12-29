"""运行时和离线迁移共用的 ORM 列转换，不初始化 Bot 或数据库连接。"""


def column_converters(executor) -> dict:
    """各列把 Python 值转换为数据库值的函数

    参数:
        executor: 模型的执行器

    返回:
        dict: 列名 -> 转换函数，参数为值与模型
    """
    converters = getattr(executor, "column_map", None)
    if not converters:
        fields = executor.model._meta.fields_map
        converters = {
            name: fields[name].to_db_value for name in executor.regular_columns_all
        }
    return converters
