import logging

import pytest

from common.log import get_logger
from common.settings import Settings


def test_local_lands_files_in_data_folder() -> None:
    settings = Settings(pipeline_env="local", local_data_root="./data/")
    assert settings.catalog is None
    assert settings.landing_root == "./data/landing"


def test_dev_uses_dev_catalog_and_adls_container() -> None:
    settings = Settings(pipeline_env="dev", storage_account="stpulse")
    assert settings.catalog == "energiewende_dev"
    assert settings.landing_root == "abfss://landing@stpulse.dfs.core.windows.net/dev"


def test_prod_uses_prod_catalog() -> None:
    settings = Settings(pipeline_env="prod", storage_account="stpulse")
    assert settings.catalog == "energiewende"


def test_cloud_env_without_storage_account_fails_loudly() -> None:
    settings = Settings(pipeline_env="dev", storage_account=None)
    with pytest.raises(ValueError, match="STORAGE_ACCOUNT"):
        _ = settings.landing_root


def test_logger_writes_one_json_line(capsys: pytest.CaptureFixture[str]) -> None:
    get_logger("test").info("hello", extra={"fields": {"rows": 3}})
    line = capsys.readouterr().out.strip()
    assert '"msg": "hello"' in line
    assert '"rows": 3' in line
    assert logging.getLogger("test").propagate is False
