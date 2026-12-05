"""Known-answer tests for Lakeflow Designer custom operators.

A custom operator is a YAML file whose logic is a plain Python run(config, inputs, spark)
function. These tests load that function straight from the file and run it on rows where we
already know the right answer, so any change in behavior shows up as a failing row.

How a test runs:

1. load_operator() reads the YAML file and runs its Python source, so `run` is the exact
   function the operator uses in a workflow.
2. The test builds a small DataFrame of rows whose answers are already known (BUSINESS_DAYS
   below), like "Christmas week 2024".
3. It calls run(config, {"data": df}, spark) with the operator's own settings filled in,
   matched by the words in their names and titles (find_setting below), so differently named
   settings still test fine.
4. Every row's answer is compared with the known one - one test per row, so a failure names
   the row that changed; when an answer changes on purpose, edit the row's number directly.

Pick the file with the OPERATOR_FILE environment variable: a file name in the project root or
in operators/, or a full path. Without it, every operator's newest version in those folders is
tested (superseded versions are not re-tested), and an operator with no known answers fails
(an untested operator should never look green).
"""
import glob
import os
import re
from datetime import date

import pytest
import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SEARCH_DIRS = [ROOT, os.path.join(ROOT, "operators")]


# ---------------------------------------------------------------------------
# Known answers
# ---------------------------------------------------------------------------

# Business days: the start day is not counted, the end day is.
# The table holds the current version's answers: when an answer changes on purpose, edit the
# row's number directly.
# (label, start, end, answer skipping weekends, answer also skipping US federal holidays)
BUSINESS_DAYS = [
    ("Mon to Fri", "2025-01-06", "2025-01-10", 4, 4),
    ("Fri to Mon over a weekend", "2025-01-10", "2025-01-13", 1, 1),
    ("Same day", "2025-03-05", "2025-03-05", 0, 0),
    ("End before start", "2025-01-10", "2025-01-06", -4, -4),
    ("Missing end date", "2025-01-06", None, None, None),
    ("Christmas week 2024", "2024-12-23", "2024-12-27", 4, 3),
    ("Thanksgiving week 2025", "2025-11-24", "2025-11-28", 4, 3),
    ("July 4 2026 is a Saturday, observed Friday", "2026-06-29", "2026-07-06", 5, 4),
    ("New Year 2027", "2026-12-28", "2027-01-04", 5, 4),
    ("All of 2025", "2024-12-31", "2025-12-31", 261, 250),
]


def find_setting(spec, word, types=None):
    """The config key whose name or title mentions `word`, e.g. "start" -> start_date_column."""
    for key, prop in spec.get("config", {}).get("properties", {}).items():
        text = f"{key} {prop.get('title', '')}".lower().replace("_", " ")
        if re.search(rf"\b{word}", text) and (types is None or prop.get("type") in types):
            return key
    return None


def business_days_settings(spec):
    settings = {
        "start": find_setting(spec, "start"),
        "end": find_setting(spec, "end"),
        "output": find_setting(spec, "output"),
        "holidays": find_setting(spec, "holiday", types=("boolean",)),
    }
    missing = [k for k in ("start", "end") if not settings[k]]
    assert not missing, f"could not find the {missing} date setting(s) in the operator config"
    return settings


def business_days_run(spec, run, spark, skip_holidays):
    """Build the known-answer rows, call the operator's run() once, return {label: answer}."""
    s = business_days_settings(spec)
    rows = [(label, _d(start), _d(end)) for label, start, end, _, _ in BUSINESS_DAYS]
    df = spark.createDataFrame(rows, "label string, start date, end date")
    config = {s["start"]: "start", s["end"]: "end"}
    output = "business_days"
    if s["output"]:
        config[s["output"]] = output
    if s["holidays"]:
        config[s["holidays"]] = skip_holidays
    result = run(config, {"data": df}, spark)["data"]
    if output not in result.columns:  # no output setting: use the one column the operator added
        added = [c for c in result.columns if c not in df.columns]
        assert len(added) == 1, f"expected the operator to add one column, it added {added}"
        output = added[0]
    return {r["label"]: r[output] for r in result.collect()}


def business_days_expected(spec, label, skip_holidays):
    # The table holds the current version's answers, so a row's number is the expected one.
    weekend_answer, holiday_answer = next((w, h) for l, _, _, w, h in BUSINESS_DAYS if l == label)
    return holiday_answer if skip_holidays else weekend_answer


# Which known answers belong to which operator: matched on the operator name or file name.
KNOWN_ANSWERS = {
    "business days": {
        "labels": [row[0] for row in BUSINESS_DAYS],
        "run": business_days_run,
        "expected": business_days_expected,
        "modes": lambda spec: [False, True] if business_days_settings(spec)["holidays"] else [False],
    },
}


# ---------------------------------------------------------------------------
# Loading operator files
# ---------------------------------------------------------------------------

def _d(text):
    return date.fromisoformat(text) if text else None


def _version(text):
    return tuple(int(p) for p in text.split(".") if p.isdigit())


def operator_files():
    wanted = os.environ.get("OPERATOR_FILE", "").strip()
    if wanted:
        candidates = [wanted] if os.path.isabs(wanted) else [os.path.join(d, wanted) for d in SEARCH_DIRS]
        found = [p for p in candidates if os.path.isfile(p)]
        return found[:1] or [candidates[0]]  # a missing file fails with a clear message below
    # Superseded versions are not re-tested: only each operator's newest version is.
    newest = {}  # operator name -> (version, path)
    for path in sorted(p for d in SEARCH_DIRS for p in glob.glob(os.path.join(d, "*.yaml"))):
        with open(path) as f:
            spec = yaml.safe_load(f) or {}
        name = spec.get("name") or path
        version = _version(str(spec.get("version", "0")))
        if name not in newest or version > newest[name][0]:
            newest[name] = (version, path)
    files = [newest[name][1] for name in sorted(newest)]
    return files or [os.path.join(ROOT, "<no operator files found>")]


def load_operator(path):
    """Read an operator file and return (definition, run function).

    exec runs the operator's Python source right here, so the tests exercise the exact code
    the file ships - never a copy of it.
    """
    if not os.path.isfile(path):
        pytest.fail(f"operator file not found: {path}")
    with open(path) as f:
        spec = yaml.safe_load(f)
    namespace = {}
    exec(spec["run_function"]["code"], namespace)
    return spec, namespace["run"]


def answers_for(path):
    try:
        with open(path) as f:
            spec = yaml.safe_load(f) or {}
    except OSError:
        spec = {}
    text = f"{spec.get('name', '')} {os.path.basename(path)}".lower().replace("-", " ").replace("_", " ")
    return next((answers for key, answers in KNOWN_ANSWERS.items() if key in text), None)


def known_answer_cases():
    cases = []
    for path in operator_files():
        answers = answers_for(path)
        labels = answers["labels"] if answers else [None]
        for label in labels:
            cases.append(pytest.param(path, label, id=f"{os.path.basename(path)} | {label or 'no known answers'}"))
    return cases


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession
    return SparkSession.getActiveSession() or SparkSession.builder.master("local[1]").getOrCreate()


@pytest.fixture(scope="session")
def results():
    return {}  # one run per (file, holidays on/off), shared by all rows


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("path", operator_files(), ids=os.path.basename)
def test_operator_file_is_complete(path):
    spec, run = load_operator(path)
    assert spec.get("name"), "operator has no name"
    assert spec.get("version"), "operator has no version"
    assert spec.get("ports", {}).get("output"), "operator has no output"
    assert callable(run), "operator logic has no run() function"


@pytest.mark.parametrize("path, label", known_answer_cases())
def test_known_answer(path, label, spark, results):
    # One test per known row: the operator runs once per file and mode (cached in `results`),
    # then this row's answer is compared against the known one.
    answers = answers_for(path)
    if answers is None:
        pytest.fail(f"No known answers for {os.path.basename(path)}: add its rows to KNOWN_ANSWERS in this file")
    spec, run = load_operator(path)
    for skip_holidays in answers["modes"](spec):
        key = (path, skip_holidays)
        if key not in results:
            results[key] = answers["run"](spec, run, spark, skip_holidays)
        got = results[key][label]
        expected = answers["expected"](spec, label, skip_holidays)
        mode = "holidays skipped" if skip_holidays else "weekends only"
        assert got == expected, f"{label} ({mode}): expected {expected}, got {got}"
