import os
import pytest
import pandas as pd
from unittest.mock import MagicMock
from scd2_loader import SCD2Loader

TEST_CONFIG = {
    "parquet_folder": "tests/test_data",
    "table_name": "dim_building_properties",
    "primary_key": "property_id",
    "database_uri": "sqlite:///:memory:",
    "processed_log": "tests/processed_files.txt"
}

@pytest.fixture
def setup_test_env(tmp_path):
    data_dir = tmp_path / "test_data"
    data_dir.mkdir()

    df1 = pd.DataFrame({
        "property_id": [1, 2],
        "address": ["123 A St", "456 B St"]
    })
    df1.to_parquet(data_dir / "2025-06-01.parquet")

    df2 = pd.DataFrame({
        "property_id": [1, 2],
        "address": ["123 A St", "456 B Ave"]
    })
    df2.to_parquet(data_dir / "2025-06-02.parquet")

    log_file = tmp_path / "processed_files.txt"
    config = TEST_CONFIG.copy()
    config["parquet_folder"] = str(data_dir)
    config["processed_log"] = str(log_file)

    yield config, data_dir, log_file

def test_detects_new_files(setup_test_env):
    config, _, _ = setup_test_env
    loader = SCD2Loader(config)
    new_files = loader._get_unprocessed_files()
    assert len(new_files) == 2

def test_log_processed_file(setup_test_env):
    config, _, log_file = setup_test_env
    loader = SCD2Loader(config)
    loader._log_processed_file("2025-06-01.parquet")
    loader._log_processed_file("2025-06-02.parquet")
    with open(log_file) as f:
        lines = f.read().splitlines()
    assert "2025-06-01.parquet" in lines
    assert "2025-06-02.parquet" in lines
