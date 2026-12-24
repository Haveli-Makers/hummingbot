"""
Free and paid E2E tests.

Every live test is marked @pytest.mark.free (its orders never fill, so it costs
nothing) or @pytest.mark.paid (it buys and sells at the market, so it costs real
money). A plain run takes the free tests only and lists the paid ones as skipped;
a run with --paid takes the paid tests only.

Tests marked @pytest.mark.spot_only (07, 08, 10: they sell coins the account
holds) are skipped on perpetual exchanges, which test_perpetual_e2e.py covers.
"""

import pytest

_PAID_SKIP_REASON = "costs real money (it buys and sells at the market): run it with --paid"
_SPOT_ONLY_SKIP_REASON = ("spot only: it sells coins the account holds; on a perpetual exchange "
                          "test_perpetual_e2e.py tests 18-21 cover fills")


def pytest_addoption(parser):
    parser.addoption(
        "--paid", action="store_true", default=False,
        help="E2E tests: run only the paid tests (07, 08, 10; 18-21 on perpetual exchanges). They trade "
             "at the market and cost real money; each exchange's estimated cost is printed before its "
             "first paid order.")


def pytest_report_header(config):
    if config.getoption("--paid"):
        return ("PAID run: tests 07, 08 and 10 (spot) and 18-21 (perpetual) only. They trade at the market "
                "and COST REAL MONEY (spread, fees, 1% TDS on INR spot sells). Each exchange's estimate is "
                "printed before its first paid order.")
    return ("FREE run: only orders that never fill, nothing is spent. Tests 07, 08, 10 and 18-21 cost "
            "real money and are skipped; run them with --paid.")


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
        callspec = getattr(item, "callspec", None)
        cfg = callspec.params.get("cx") if callspec is not None else None
        if item.get_closest_marker("spot_only") is not None and getattr(cfg, "is_perpetual", False):
            # Before the paid check, so this reason (it never runs here) is the one shown.
            item.add_marker(pytest.mark.skip(reason=_SPOT_ONLY_SKIP_REASON))
            kept.append(item)
            continue
        if paid and not paid_run:
            item.add_marker(pytest.mark.skip(reason=_PAID_SKIP_REASON))
        elif paid_run and not paid:
            left_out.append(item)
            continue
        elif paid_run:
            if cfg is not None and getattr(cfg, "no_paid_tests", False):
                item.add_marker(pytest.mark.skip(
                    reason=f"{cfg.key}_NO_PAID_TESTS=true: no paid tests on {cfg.connector_name}"))
        kept.append(item)
    if left_out:
        config.hook.pytest_deselected(items=left_out)
        items[:] = kept
