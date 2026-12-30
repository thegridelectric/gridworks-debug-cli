"""Regression tests for eGauge CSV output."""

import csv
from datetime import datetime
from datetime import timezone
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import patch

from gwdcli.csv.egauge_download import EGDArgInfo
from gwdcli.csv.egauge_download import egauge_download


def test_sort_readings_with_timestamps(tmp_path: Path) -> None:
    """The meter returns newest first. Keep every reading with its timestamp."""
    text = (
        "Date & Time,Power\n"
        "2025-01-01 12:02:00,9\n"
        "2025-01-01 12:01:00,2\n"
        "2025-01-01 12:00:00,7\n"
    )
    output = tmp_path / "meter.csv"
    with (
        patch("gwdcli.csv.egauge_download.CSVSettings.load"),
        patch("gwdcli.csv.egauge_download.EGDArgInfo", spec=EGDArgInfo) as info,
    ):
        info.return_value.download = AsyncMock(return_value=(200, text))
        info.return_value.egauge_csv_path = output
        result = egauge_download(
            scada="example",
            config_path=tmp_path / "config.json",
            start=datetime(2025, 1, 1, tzinfo=timezone.utc),
            duration="3m",
            yesterday=False,
            period=60,
            local_time=False,
            write_tz=True,
            raw=False,
            dry_run=False,
            thirsty_run=False,
        )
    assert result == 0
    with output.open(newline="") as stream:
        assert list(csv.reader(stream)) == [
            ["Date & Time", "Power"],
            ["2025-01-01 12:00:00+00:00", "7"],
            ["2025-01-01 12:01:00+00:00", "2"],
            ["2025-01-01 12:02:00+00:00", "9"],
        ]
