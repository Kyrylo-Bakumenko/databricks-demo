# Custom operators

Lakeflow Designer custom operators, one YAML file each, and the tests that check them.

* **`tests/test_operators.py`** loads an operator file, runs its Python `run()` function on rows where we already know the answer, and fails on any row that comes out different. An operator with no known answers fails too, so nothing untested looks green.
* **`run_tests`** (notebook) runs the same tests in the workspace for the file named in `OPERATOR_FILE`, and reports passed, failed and skipped counts.
* **`.github/workflows/operator-tests.yml`** runs the tests on every pull request (GitHub Actions, local Spark).

## Add tests for a new operator

1. Add a list of rows with their known answers next to `BUSINESS_DAYS`.
2. Add an entry to `KNOWN_ANSWERS` that matches the operator's name.

## Change an answer on purpose

When a new version changes results deliberately, add a line to `CHANGED_IN`, for example
`"1.1.0": {"Thanksgiving week 2025": 2, "All of 2025": 249},`. Older versions keep their old answers.
