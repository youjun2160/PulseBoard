"""应用配置：环境变量进入代码的唯一入口。

规则：除本文件外，任何地方都不许读 `os.environ`。这样"有哪些配置项、
默认值是什么、类型是什么"只有一个答案，改配置不必全局搜索。
"""

from __future__ import annotations

import functools
from enum import StrEnum

from pydantic import Field, PostgresDsn, RedisDsn
from pydantic_settings import BaseSettings, SettingsConfigDict

from pulseboard import __version__


class AppEnv(StrEnum):
    """运行环境。以后"只在 dev 生效"的宽松默认值（如打开 /docs）靠它判断。"""

    DEV = "dev"
    TEST = "test"
    PROD = "prod"


# 本机开发用的默认值：段 4 的 compose 会通过环境变量覆盖它们。
# 写成模块常量而不是字符串字面量，是因为 mypy 严格模式下 `default=` 的字面量
# 类型是 `str`，与字段声明的 `PostgresDsn` 不兼容。
DEFAULT_DATABASE_URL = PostgresDsn(
    "postgresql+asyncpg://pulseboard:pulseboard@localhost:5432/pulseboard"
)
DEFAULT_REDIS_URL = RedisDsn("redis://localhost:6379/0")


class Settings(BaseSettings):
    """优先级：进程环境变量 > .env 文件 > 这里的默认值。"""

    model_config = SettingsConfigDict(
        env_prefix="PB_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_env: AppEnv = AppEnv.DEV
    service_name: str = "pulseboard-api"
    version: str = __version__
    log_level: str = "info"

    database_url: PostgresDsn = Field(
        default=DEFAULT_DATABASE_URL,
        description="SQLAlchemy async DSN；段 4 由 compose 注入真实值",
    )
    redis_url: RedisDsn = Field(default=DEFAULT_REDIS_URL)

    # 上限 5000ms 是防呆：readiness 一慢，负载均衡就会把流量送进"还没好"的实例。
    readiness_timeout_ms: int = Field(default=500, ge=50, le=5000)


@functools.lru_cache
def get_settings() -> Settings:
    """进程内只解析一次；测试里要换配置就 get_settings.cache_clear()。"""
    return Settings()
