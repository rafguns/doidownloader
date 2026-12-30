from pathlib import Path
from unittest.mock import AsyncMock, patch

from click.testing import CliRunner

from doidownloader.__main__ import main


def test_data_dir_groups_files_and_closes_log_handler(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    runner = CliRunner()
    with patch(
        "doidownloader.__main__.save_fulltexts_from_dois", new_callable=AsyncMock
    ):
        for folder in ("first/run", "second"):
            result = runner.invoke(main, ["--data-dir", folder, "10.1234/example"])
            assert result.exit_code == 0, result.output
            assert {p.name for p in Path(folder).iterdir()} == {
                "doi-fulltexts.db",
                "robots.txt",
                "log.txt",
            }
    assert Path("first/run/log.txt").read_text().count("Application start") == 1
    assert {p.name for p in tmp_path.iterdir()} == {"first", "second"}


def test_absolute_database_and_help(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    runner = CliRunner()
    assert runner.invoke(main, ["--help"]).exit_code == 0
    assert not list(tmp_path.iterdir())

    database = tmp_path / "custom.sqlite"
    with patch(
        "doidownloader.__main__.save_fulltexts_from_dois", new_callable=AsyncMock
    ):
        result = runner.invoke(
            main,
            [
                "--data-dir",
                "state",
                "--database",
                str(database),
                "10.1234/example",
            ],
        )
    assert result.exit_code == 0, result.output
    assert database.is_file()
    assert {p.name for p in Path("state").iterdir()} == {"log.txt", "robots.txt"}
