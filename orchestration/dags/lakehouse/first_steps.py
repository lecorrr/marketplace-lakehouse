"""What to do first when a command has failed. Airflow shows it with the task, and the message about
the failed run has it too."""

FIRST_STEPS = {
    "advance": "First: `mlh status` says whether the shop is open and what day it is there.",
    "load": (
        "First: see who did not answer, and clear this task when it does again. Nothing is lost: "
        "the next load goes on where the last one ended."
    ),
    "build": (
        "First: clear this task, nothing is ever half done. If it says the same again, `mlh build "
        "--anew <table>` makes the table again from everything that was loaded."
    ),
    "dbt": (
        "First: the log says which model or test it was. Until this is through, reports show the "
        "numbers of the last good run."
    ),
    "upkeep": "First: clear this task. Until then the lake is only larger and slower, not wrong.",
    "check contracts": (
        "First: agree with the shop's team what the column is for, and change the contract in "
        "src/marketplace_lakehouse/contracts/shop."
    ),
    "check rejected": (
        "First: `mlh rejected <table>` shows the rows and what is wrong with them. They are kept, "
        "so nothing has to be sent again."
    ),
    "check freshness": (
        "First: ask whoever runs that source whether it still sends. To find nothing new is no "
        "failure for a load, so nothing else will tell."
    ),
    "check volumes": (
        "First: `mlh check source` says whether the source itself has no more than that. If so, "
        "it was a strange day, and those who read the reports should know why."
    ),
    "check truth": (
        "First: tell those who read the reports not to use these numbers. `mlh check source` and "
        "`mlh check history` say whether it is the lake that is wrong or the warehouse."
    ),
    "check source": (
        "First: `mlh load` and check again. Rows that still differ were changed without the source "
        "saying so: docs/runbook.md has a way to load each kind of table again."
    ),
    "check history": (
        "First: `mlh build` and check again. If versions still overlap, `mlh build --anew <table>` "
        "makes the table again from everything that was loaded."
    ),
}


def first_step(arguments: str) -> str:
    words = arguments.split()
    return FIRST_STEPS[" ".join(words[:2]) if words[0] == "check" else words[0]]
