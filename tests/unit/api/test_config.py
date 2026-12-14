from pathlib import Path

import pytest

from stock_market_platform.api.config import PROJECT_ROOT, ApiSettings


def _settings(data_lake_root: Path) -> ApiSettings:
    return ApiSettings(
        postgres_database="test",
        postgres_user="test",
        postgres_password="test",
        data_lake_root=data_lake_root,
    )


@pytest.mark.parametrize("configured_as_gold_root", [False, True])
def test_api_settings_resolve_gold_root(
    tmp_path: Path,
    configured_as_gold_root: bool,
) -> None:
    gold_root = tmp_path / "gold"
    gold_root.mkdir()
    (tmp_path / "manifest.json").write_text("{}", encoding="utf-8")
    (gold_root / "manifest.json").write_text("{}", encoding="utf-8")
    configured_root = gold_root if configured_as_gold_root else tmp_path

    settings = _settings(configured_root)

    assert settings.data_lake_root == gold_root


def test_api_settings_default_to_the_gold_product_root() -> None:
    settings = ApiSettings(
        postgres_database="test",
        postgres_user="test",
        postgres_password="test",
    )

    assert settings.data_lake_root == PROJECT_ROOT / "data" / "gold"
