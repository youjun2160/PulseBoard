"""配置层测试：默认值、环境变量覆盖、以及写错时立刻失败。"""

import pytest
from pydantic import ValidationError

from pulseboard.common.config import AppEnv, Settings


def test_defaults_are_local_dev_friendly() -> None:
    settings = Settings(_env_file=None)
    assert settings.app_env is AppEnv.DEV
    assert str(settings.redis_url) == "redis://localhost:6379/0"
    assert settings.readiness_timeout_ms == 500


def test_env_var_overrides_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PB_LOG_LEVEL", "debug")
    assert Settings(_env_file=None).log_level == "debug"


def test_bad_dsn_fails_fast() -> None:
    with pytest.raises(ValidationError):
        Settings(_env_file=None, database_url="not-a-url")
