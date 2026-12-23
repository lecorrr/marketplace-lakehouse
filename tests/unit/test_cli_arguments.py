"""What a person can get wrong on the command line."""

from __future__ import annotations

import pytest

from marketplace_lakehouse.cli import main


@pytest.mark.parametrize(
    ("arguments", "message"),
    [
        (["at", "yesterday"], "argument moment: 'yesterday' is not like '2026-09-25 14:05'"),
        (["at", "2026-09-25", "--known-at", "now"], "--known-at: 'now' is not like"),
        (["numbers", "25.09.2026"], "argument day: '25.09.2026' is not like 2026-09-25"),
        (["advance", "--days", "0"], "argument --days: 0 is not at least 1"),
        (["advance", "--days", "2", "--to", "2026-09-25"], "not allowed with argument --days"),
        (["upkeep", "--keep-days", "-1"], "argument --keep-days: -1 is not at least 0"),
        (["build", "--anew", "offer"], "invalid choice: 'offer'"),
        (["versions", "clicks", "1"], "invalid choice: 'clicks'"),
        (["reset"], "the following arguments are required: --yes"),
        (["--aws", "compare"], "leave out --aws: `compare` is for the shop and the lake here"),
    ],
)
def test_a_wrong_argument_is_explained(
    arguments: list[str], message: str, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as exit_:
        main(arguments)

    assert exit_.value.code == 2
    assert message in capsys.readouterr().err
