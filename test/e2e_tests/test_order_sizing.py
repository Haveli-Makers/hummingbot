"""
Offline unit tests for order_sizing.py: no exchange, no network, no .env.

    pytest test/e2e_tests/test_order_sizing.py -q
"""

import unittest
from decimal import Decimal as D
from test.e2e_tests import order_sizing as sizing


def _estimate(pair="BTC-INR", cost="1", needed="100", available="1000", fill="0.5", held="0") -> sizing.PairEstimate:
    return sizing.PairEstimate(
        trading_pair=pair,
        min_order_value=D("100"),
        min_value_source="exchange trading rules",
        resting_amount=D(fill),
        fill_amount=D(fill),
        best_bid=D("4500000"),
        best_ask=D("4510000"),
        round_trip_cost=None if cost is None else D(cost),
        quote_needed=D(needed),
        quote_available=D(available),
        base_available=D(held),
    )


class RoundUpToStepTests(unittest.TestCase):

    def test_rounds_up_to_the_next_step(self):
        self.assertEqual(D("0.000035"), sizing.round_up_to_step(D("0.0000341"), D("0.000001")))

    def test_an_amount_on_the_step_is_unchanged(self):
        self.assertEqual(D("0.000035"), sizing.round_up_to_step(D("0.000035"), D("0.000001")))

    def test_no_step_leaves_the_amount_alone(self):
        self.assertEqual(D("0.0000341"), sizing.round_up_to_step(D("0.0000341"), D("0")))


class MinOrderValueTests(unittest.TestCase):

    def test_unpublished_floor_applies_when_the_exchange_publishes_nothing(self):
        self.assertEqual((D("50"), "measured floor, not published by the exchange"),
                         sizing.min_order_value("wazirx", "INR", [D("0"), D("0")]))

    def test_csx_floor_is_60_inr(self):
        self.assertEqual(D("60"), sizing.min_order_value("csx", "inr", [D("1")])[0])

    def test_a_higher_published_minimum_wins_over_the_floor(self):
        self.assertEqual((D("100"), "exchange trading rules"),
                         sizing.min_order_value("wazirx", "INR", [D("100"), D("0")]))

    def test_published_minimum_is_used_where_no_floor_is_known(self):
        self.assertEqual((D("150"), "exchange trading rules"),
                         sizing.min_order_value("coinswitch", "INR", [D("150"), None]))

    def test_env_override_raises_the_minimum(self):
        self.assertEqual((D("200"), ".env MIN_ORDER_VALUE"),
                         sizing.min_order_value("coinswitch", "INR", [D("150")], D("200")))

    def test_env_override_below_the_published_minimum_is_ignored(self):
        self.assertEqual(D("150"), sizing.min_order_value("coinswitch", "INR", [D("150")], D("10"))[0])

    def test_env_override_replaces_the_measured_floor(self):
        self.assertEqual(D("40"), sizing.min_order_value("wazirx", "INR", [D("0")], D("40"))[0])

    def test_nothing_known_is_zero(self):
        self.assertEqual((D("0"), "none published"), sizing.min_order_value("zebpay", "USDT", [None]))


class SmallestAmountTests(unittest.TestCase):

    CASES = [
        # min value, price, step
        (D("60"), D("4455000"), D("0.000001")),     # CSX BTC-INR
        (D("150"), D("4458600"), D("0.000001")),    # CoinSwitch BTC-INR
        (D("100"), D("4455000"), D("0.00001")),     # CoinDCX BTC-INR
        (D("50"), D("89.5"), D("0.01")),            # WazirX USDT-INR
        (D("6"), D("1180"), D("0.001")),            # a USDT pair
    ]

    def test_is_the_smallest_amount_on_the_step_that_clears_the_minimum(self):
        for min_value, price, step in self.CASES:
            with self.subTest(min_value=min_value, price=price):
                amount = sizing.smallest_amount(min_value, price, step)
                target = min_value * sizing.SIZE_MARGIN
                self.assertEqual(D("0"), amount % step)
                self.assertGreaterEqual(amount * price, target)
                self.assertLess((amount - step) * price, target)

    def test_csx_btc_needs_0_000014(self):
        # ₹60 × 1.03 at a ₹44.55 lakh sell-back price is 0.00001387 BTC.
        self.assertEqual(D("0.000014"), sizing.smallest_amount(D("60"), D("4455000"), D("0.000001")))

    def test_minimum_size_is_respected(self):
        # 0.01 × 1.03 / 100 is 0.000103, under the 0.0005 minimum size.
        self.assertEqual(D("0.0005"), sizing.smallest_amount(D("0.01"), D("100"), D("0.0001"), D("0.0005")))

    def test_with_no_minimum_value_it_is_one_step(self):
        self.assertEqual(D("0.0001"), sizing.smallest_amount(D("0"), D("100"), D("0.0001")))

    def test_a_price_of_zero_is_refused(self):
        with self.assertRaises(ValueError):
            sizing.smallest_amount(D("60"), D("0"), D("0.000001"))


class OrderAmountTests(unittest.TestCase):

    def test_resting_buys_clear_the_minimum_at_their_own_price(self):
        mid = D("4500000")
        amount = sizing.resting_buy_amount(D("150"), mid, 0.95, D("0.000001"))
        self.assertGreaterEqual(amount * mid * D("0.95"), D("150") * sizing.SIZE_MARGIN)

    def test_the_fill_sell_back_clears_the_minimum_after_the_buy_fee(self):
        bid, fee = D("4500000"), D("0.005")
        amount = sizing.fill_amount(D("150"), bid, D("0.000001"), buy_fee=fee)
        sell_back_value = amount * (1 - fee) * bid * (1 - sizing.TAKER_PREMIUM)
        self.assertGreaterEqual(sell_back_value, D("150") * sizing.SIZE_MARGIN)

    def test_wazirx_btc_with_its_real_step_is_two_steps(self):
        # WazirX BTC-INR: ₹50 minimum, 0.2% fee, 5 decimal places. One step (0.00001 BTC,
        # ~₹44.5 at the sell-back price) is under ₹50, so the fill order is two steps.
        amount = sizing.fill_amount(D("50"), D("4497502"), D("0.00001"), D("0.00001"), D("0.002"))
        self.assertEqual(D("0.00002"), amount)

    def test_fill_amount_is_smaller_than_the_resting_amount(self):
        # Resting buys sit 5% under the market, so they need more coin for the same value.
        bid = D("4500000")
        fill = sizing.fill_amount(D("150"), bid, D("0.000001"))
        resting = sizing.resting_buy_amount(D("150"), bid, sizing.AUTO_BUY_PRICE_OFFSET, D("0.000001"))
        self.assertLess(fill, resting)


class BookCostTests(unittest.TestCase):

    LEVELS = [(D("100"), D("1")), (D("101"), D("2"))]

    def test_average_price_within_the_best_level(self):
        self.assertEqual(D("100"), sizing.average_fill_price(self.LEVELS, D("0.5")))

    def test_average_price_walks_the_book(self):
        self.assertEqual((D("100") + D("202")) / 3, sizing.average_fill_price(self.LEVELS, D("3")))

    def test_too_thin_a_book_has_no_price(self):
        self.assertIsNone(sizing.average_fill_price(self.LEVELS, D("4")))

    def test_no_amount_has_no_price(self):
        self.assertIsNone(sizing.average_fill_price(self.LEVELS, D("0")))

    def test_round_trip_cost_counts_spread_fees_and_tax(self):
        cost = sizing.round_trip_cost(D("1"), [(D("101"), D("10"))], [(D("99"), D("10"))],
                                      buy_fee=D("0.001"), sell_fee=D("0.001"), sell_tax=D("0.01"))
        # spent 101 × 1.001 = 101.101; received 99 × (1 - 0.011) = 97.911
        self.assertEqual(D("3.190"), cost)

    def test_round_trip_cost_needs_both_sides(self):
        self.assertIsNone(sizing.round_trip_cost(D("1"), [(D("101"), D("10"))], []))

    def test_quote_needed_is_the_larger_of_three_resting_buys_and_one_fill(self):
        self.assertEqual(D("300"), sizing.quote_needed(D("1"), D("100"), D("1"), D("100")))
        self.assertEqual(D("505"), sizing.quote_needed(D("1"), D("100"), D("5"), D("100")))

    def test_margin_needed_divides_three_resting_orders_by_the_leverage(self):
        # 3 × 22 × 0.27 = 17.82 beats 2 × 22 × 0.285 × 1.01 = 12.6654; ÷ 5x
        self.assertEqual(D("3.564"), sizing.margin_needed(D("22"), D("0.27"), D("22"), D("0.285"), 5))

    def test_margin_needed_counts_the_partial_close_position_of_two_fill_sizes(self):
        # 2 × 10 × 100 × 1.01 = 2020 beats 3 × 1 × 100 = 300; ÷ 4x
        self.assertEqual(D("505"), sizing.margin_needed(D("1"), D("100"), D("10"), D("100"), 4))

    def test_margin_needed_at_1x_is_the_whole_value(self):
        self.assertEqual(D("2020"), sizing.margin_needed(D("1"), D("100"), D("10"), D("100"), 1))

    def test_margin_needed_refuses_leverage_below_1(self):
        with self.assertRaises(ValueError):
            sizing.margin_needed(D("1"), D("100"), D("1"), D("100"), 0)


class ChoosePairTests(unittest.TestCase):

    def test_picks_the_cheapest_round_trip(self):
        chosen = sizing.choose_pair([_estimate("BTC-INR", "4.3"), _estimate("USDT-INR", "0.8"),
                                     _estimate("ETH-INR", "2.1")])
        self.assertEqual("USDT-INR", chosen.trading_pair)

    def test_prefers_a_pair_the_account_can_fund(self):
        chosen = sizing.choose_pair([_estimate("USDT-INR", "0.8", needed="2000"),
                                     _estimate("BTC-INR", "4.3")])
        self.assertEqual("BTC-INR", chosen.trading_pair)

    def test_falls_back_to_the_cheapest_when_none_is_affordable(self):
        chosen = sizing.choose_pair([_estimate("BTC-INR", "4.3", needed="2000"),
                                     _estimate("USDT-INR", "0.8", needed="2000")])
        self.assertEqual("USDT-INR", chosen.trading_pair)

    def test_skips_a_pair_too_thin_to_price(self):
        chosen = sizing.choose_pair([_estimate("DOGE-INR", None), _estimate("BTC-INR", "4.3")])
        self.assertEqual("BTC-INR", chosen.trading_pair)

    def test_skips_a_pair_the_account_already_holds(self):
        # WazirX on 22 Dec: USDT-INR was cheaper, but the account held 10.1 USDT, and
        # test 07 would have sold 0.53 of it instead of buying its own.
        chosen = sizing.choose_pair([_estimate("USDT-INR", "0.94", fill="0.53", held="10.1"),
                                     _estimate("BTC-INR", "1.50", fill="0.00002")])
        self.assertEqual("BTC-INR", chosen.trading_pair)

    def test_holding_less_than_one_fill_order_does_not_count(self):
        # Test 07 then buys a full fill order and sells back only that much.
        chosen = sizing.choose_pair([_estimate("USDT-INR", "0.94", fill="0.53", held="0.2"),
                                     _estimate("BTC-INR", "1.50", fill="0.00002")])
        self.assertEqual("USDT-INR", chosen.trading_pair)

    def test_takes_the_cheapest_held_pair_when_every_pair_is_held(self):
        chosen = sizing.choose_pair([_estimate("USDT-INR", "0.94", fill="0.53", held="10.1"),
                                     _estimate("BTC-INR", "1.50", fill="0.00002", held="0.001")])
        self.assertEqual("USDT-INR", chosen.trading_pair)

    def test_an_affordable_held_pair_beats_one_the_account_cannot_fund(self):
        # A pair the account can't fund would only skip the tests.
        chosen = sizing.choose_pair([_estimate("USDT-INR", "0.94", fill="0.53", held="10.1"),
                                     _estimate("BTC-INR", "1.50", fill="0.00002", needed="2000")])
        self.assertEqual("USDT-INR", chosen.trading_pair)

    def test_refuses_when_no_pair_can_be_priced(self):
        with self.assertRaises(ValueError):
            sizing.choose_pair([_estimate("DOGE-INR", None)])

    def test_refuses_mixed_quote_currencies(self):
        with self.assertRaises(ValueError):
            sizing.choose_pair([_estimate("BTC-INR", "4.3"), _estimate("BTC-USDT", "0.1")])


class ParsePairListTests(unittest.TestCase):

    def test_upper_cases_and_drops_blanks_and_repeats(self):
        self.assertEqual(["BTC-INR", "ETH-INR"], sizing.parse_pair_list(" btc-inr, ETH-INR,,BTC-INR "))

    def test_empty_or_missing_is_no_pairs(self):
        self.assertEqual([], sizing.parse_pair_list(""))
        self.assertEqual([], sizing.parse_pair_list(None))


class AutoOffsetTests(unittest.TestCase):

    def test_offsets_stay_inside_coindcx_price_band(self):
        self.assertGreater(sizing.AUTO_BUY_PRICE_OFFSET, 0.8)
        self.assertLess(sizing.AUTO_SELL_PRICE_OFFSET, 1.2)

    def test_edited_price_moves_up_without_reaching_the_market(self):
        # Test 06 places the edited buy at mid × (buy offset + |buy offset - edit multiplier|).
        buy, edit = sizing.AUTO_BUY_PRICE_OFFSET, sizing.AUTO_EDIT_PRICE_MULTIPLIER
        edited = buy + abs(buy - edit)
        self.assertGreater((edited - buy) / buy, 0.001)
        self.assertLess(edited, 1)


if __name__ == "__main__":
    unittest.main()
