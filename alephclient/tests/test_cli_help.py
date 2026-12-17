from click.testing import CliRunner

from alephclient.cli import cli


def test_subcommand_help_does_not_require_a_host(monkeypatch):
    for name in (
        "ALEPHCLIENT_HOST",
        "ALEPH_HOST",
        "MEMORIOUS_ALEPH_HOST",
    ):
        monkeypatch.delenv(name, raising=False)
    runner = CliRunner()
    result = runner.invoke(cli, ["--host", "", "write-entities", "--help"])
    assert result.exit_code == 0, result.output
    assert "foreign_id" in result.output
    assert "Missing Aleph host URL" not in result.output


def test_command_still_requires_a_host(monkeypatch):
    monkeypatch.delenv("ALEPHCLIENT_HOST", raising=False)
    runner = CliRunner()
    result = runner.invoke(
        cli, ["--host", "", "write-entities", "--foreign-id", "demo"]
    )
    assert result.exit_code != 0
    assert "Missing Aleph host URL" in result.output


def test_group_help_does_not_require_a_host():
    runner = CliRunner()
    result = runner.invoke(cli, ["--help"])
    assert result.exit_code == 0, result.output
    assert "Aleph" in result.output
