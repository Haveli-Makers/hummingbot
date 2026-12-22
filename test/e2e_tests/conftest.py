"""
Free and paid E2E tests.

Every live test is marked @pytest.mark.free (its orders never fill, so it costs
nothing) or @pytest.mark.paid (it buys and sells at the market, so it costs real
money). A plain run takes the free tests only and lists the paid ones as skipped;
a run with --paid takes the paid tests only.
"""

import pytest

_PAID_SKIP_REASON = "costs real money (it buys and sells at the market): run it with --paid"


def pytest_addoption(parser):
    parser.addoption(
        "--paid", action="store_true", default=False,
        help="E2E tests: run only the paid tests (07, 08, 10). They buy and sell at the market and "
             "cost real money; each exchange's estimated cost is printed before its first paid order.")


def pytest_report_header(config):
    if config.getoption("--paid"):
        return ("PAID run: tests 07, 08 and 10 only. They buy and sell at the market and COST REAL MONEY "
                "(spread, fees, 1% TDS on INR sells). Each exchange's estimate is printed before its "
                "first paid order.")
    return ("FREE run: only orders that never fill, nothing is spent. Tests 07, 08 and 10 cost real "
            "money and are skipped; run them with --paid.")


def pytest_collection_modifyitems(config, items):
    paid_run = config.getoption("--paid")
    kept, left_out = [], []
    for item in items:
        paid = item.get_closest_marker("paid") is not None
        if "cx" in getattr(item, "fixturenames", ()):
            if paid == (item.get_closest_marker("free") is not None):
                raise pytest.UsageError(
                    f"{item.nodeid} must be marked either @pytest.mark.free (its orders never fill) "
                    f"or @pytest.mark.paid (it trades at the market), not both or neither.")
        if paid and not paid_run:
            item.add_marker(pytest.mark.skip(reason=_PAID_SKIP_REASON))
        elif paid_run and not paid:
            left_out.append(item)
            continue
        elif paid_run:
            callspec = getattr(item, "callspec", None)
            cfg = callspec.params.get("cx") if callspec is not None else None
            if cfg is not None and getattr(cfg, "no_paid_tests", False):
                item.add_marker(pytest.mark.skip(
                    reason=f"{cfg.key}_NO_PAID_TESTS=true: no paid tests on {cfg.connector_name}"))
        kept.append(item)
    if left_out:
        config.hook.pytest_deselected(items=left_out)
        items[:] = kept
