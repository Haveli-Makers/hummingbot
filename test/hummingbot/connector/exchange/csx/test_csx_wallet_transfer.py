import asyncio
import json
from decimal import Decimal
from test.isolated_asyncio_wrapper_test_case import IsolatedAsyncioWrapperTestCase
from unittest.mock import AsyncMock

from aioresponses import aioresponses

from hummingbot.connector.exchange.csx import csx_constants as CONSTANTS, csx_web_utils as web_utils
from hummingbot.connector.exchange.csx.csx_exchange import CsxExchange
from hummingbot.connector.wallet_transfer.wallet_transfer_data_types import (
    TransferOutcomeUnknownError,
    TransferState,
    TransferType,
    WalletTransfer,
)
from hummingbot.core.event.event_logger import EventLogger
from hummingbot.core.event.events import MarketEvent

# A valid 32-byte (64 hex char) Ed25519 private key so CsxAuth accepts it.
_VALID_SECRET = "aa" * 32


class CsxWalletTransferTest(IsolatedAsyncioWrapperTestCase):
    def setUp(self):
        super().setUp()
        self.exchange = CsxExchange(
            csx_api_key="primary",
            csx_api_secret=_VALID_SECRET,
            csx_master_api_key="master",
            csx_master_api_secret=_VALID_SECRET,
            trading_pairs=["BTC-INR"],
            trading_required=False,
            domain=CONSTANTS.DEFAULT_DOMAIN,
        )
        self.exchange._set_current_timestamp(1700000000)
        self.completed_logger = EventLogger()
        self.failed_logger = EventLogger()
        self.exchange.add_listener(MarketEvent.WalletTransferCompleted, self.completed_logger)
        self.exchange.add_listener(MarketEvent.WalletTransferFailed, self.failed_logger)

    def _profile_url(self):
        return web_utils.private_rest_url(CONSTANTS.PROFILE_PATH_URL)

    def _transfer_url(self):
        return web_utils.private_rest_url(CONSTANTS.MASTER_TRANSFER_FUNDS_PATH_URL)

    @aioresponses()
    async def test_sub_to_master_transfer_resolves_master_from_parent_id(self, mock_api):
        # The connector's own (broker) profile exposes parentID = the master account's brokerID,
        # which is preferred over the profile's own brokerID when resolving the master side.
        mock_api.get(self._profile_url(),
                     body=json.dumps({"data": {"brokerID": "sub-self", "parentID": "master-123"}}))
        mock_api.post(self._transfer_url(), body=json.dumps({"message": "Transferred funds successfully"}))

        transfer = WalletTransfer(
            client_transfer_id="t1",
            transfer_type=TransferType.SUB_TO_MASTER,
            asset="INR",
            amount=Decimal("20"),
            creation_timestamp=1700000000.0,
            source="sub-456",
        )
        await self.exchange._create_transfer(transfer)

        self.assertEqual(1, len(self.completed_logger.event_log))
        self.assertEqual(0, len(self.failed_logger.event_log))
        completed = self.exchange.get_transfer("t1")
        self.assertEqual(TransferState.COMPLETED, completed.state)
        self.assertEqual("sub-456", completed.source)
        self.assertEqual("master-123", completed.destination)  # resolved from parentID

    @aioresponses()
    async def test_master_to_sub_transfer_resolves_master_from_parent_id(self, mock_api):
        mock_api.get(self._profile_url(),
                     body=json.dumps({"data": {"brokerID": "sub-self", "parentID": "master-123"}}))
        mock_api.post(self._transfer_url(), body=json.dumps({"message": "Transferred funds successfully"}))

        transfer = WalletTransfer(
            client_transfer_id="t2",
            transfer_type=TransferType.MASTER_TO_SUB,
            asset="INR",
            amount=Decimal("20"),
            creation_timestamp=1700000000.0,
            destination="sub-456",
        )
        await self.exchange._create_transfer(transfer)

        self.assertEqual(1, len(self.completed_logger.event_log))
        completed = self.exchange.get_transfer("t2")
        self.assertEqual("master-123", completed.source)  # resolved from parentID
        self.assertEqual("sub-456", completed.destination)

    @aioresponses()
    async def test_sub_to_master_auto_resolves_both_sides_from_connected_creds(self, mock_api):
        # With both keys connected, omitting the sub id makes the connector resolve BOTH sides from
        # its own (primary/sub) profile in a single /me/ call: brokerID = sub, parentID = master.
        mock_api.get(self._profile_url(),
                     body=json.dumps({"data": {"brokerID": "sub-self", "parentID": "master-123"}}), repeat=True)
        mock_api.post(self._transfer_url(), body=json.dumps({"message": "Transferred funds successfully"}))

        transfer = WalletTransfer(
            client_transfer_id="t-auto",
            transfer_type=TransferType.SUB_TO_MASTER,
            asset="INR",
            amount=Decimal("20"),
            creation_timestamp=1700000000.0,
            # source (sub) and destination (master) both omitted -> resolved by the connector
        )
        await self.exchange._create_transfer(transfer)

        self.assertEqual(1, len(self.completed_logger.event_log))
        completed = self.exchange.get_transfer("t-auto")
        self.assertEqual("sub-self", completed.source)       # own brokerID
        self.assertEqual("master-123", completed.destination)  # parentID

    @aioresponses()
    async def test_master_to_sub_auto_resolves_both_sides(self, mock_api):
        mock_api.get(self._profile_url(),
                     body=json.dumps({"data": {"brokerID": "sub-self", "parentID": "master-123"}}), repeat=True)
        mock_api.post(self._transfer_url(), body=json.dumps({"message": "Transferred funds successfully"}))

        transfer = WalletTransfer(
            client_transfer_id="t-auto-m2s",
            transfer_type=TransferType.MASTER_TO_SUB,
            asset="INR",
            amount=Decimal("20"),
            creation_timestamp=1700000000.0,
        )
        await self.exchange._create_transfer(transfer)

        completed = self.exchange.get_transfer("t-auto-m2s")
        self.assertEqual("master-123", completed.source)     # parentID
        self.assertEqual("sub-self", completed.destination)  # own brokerID

    def test_csx_does_not_require_explicit_sub_account(self):
        # CSX can resolve the sub id from the configured creds, so the public methods must not
        # demand it (omitting it is allowed; it is resolved in _place_internal_transfer).
        self.assertFalse(self.exchange.requires_explicit_sub_account)

    @aioresponses()
    async def test_explicit_master_account_skips_resolution(self, mock_api):
        # When the master id is passed explicitly, no profile lookup is needed.
        mock_api.post(self._transfer_url(), body=json.dumps({"message": "Transferred funds successfully"}))

        transfer = WalletTransfer(
            client_transfer_id="t-explicit",
            transfer_type=TransferType.SUB_TO_MASTER,
            asset="INR",
            amount=Decimal("20"),
            creation_timestamp=1700000000.0,
            source="sub-456",
            destination="master-explicit",
        )
        await self.exchange._create_transfer(transfer)

        self.assertEqual(1, len(self.completed_logger.event_log))
        self.assertEqual("master-explicit", self.exchange.get_transfer("t-explicit").destination)

    async def test_transfer_answered_200_without_the_success_message_is_unknown(self):
        # Refusals come as non-2xx. A 200 with any other message can't be read either way, so it must
        # never be COMPLETED (funds may not have moved) nor FAILED (they may have).
        messages = ["Insufficient balance", "Transfer unsuccessful", "Funds could not be transferred",
                    "Not transferred funds successfully"]
        unknown_logger = EventLogger()
        self.exchange.add_listener(MarketEvent.WalletTransferUnknown, unknown_logger)
        for i, message in enumerate(messages):
            with self.subTest(message=message), aioresponses() as mock_api:
                mock_api.post(self._transfer_url(), body=json.dumps({"message": message}))
                transfer = WalletTransfer(
                    client_transfer_id=f"t3-{i}", transfer_type=TransferType.SUB_TO_MASTER, asset="INR",
                    amount=Decimal("20"), creation_timestamp=1700000000.0, source="sub-456", destination="master-123",
                )
                await self.exchange._create_transfer(transfer)
                tracked = self.exchange.get_transfer(f"t3-{i}")
                self.assertEqual(TransferState.UNKNOWN, tracked.state)
                self.assertIn(message, tracked.error_message)
        self.assertEqual(len(messages), len(unknown_logger.event_log))
        self.assertEqual(0, len(self.completed_logger.event_log))
        self.assertEqual(0, len(self.failed_logger.event_log))

    @aioresponses()
    async def test_transfer_success_message_with_more_text_completes(self, mock_api):
        mock_api.post(self._transfer_url(), body=json.dumps(
            {"message": "Transferred funds successfully from master-123 to sub-456"}))
        transfer = WalletTransfer(
            client_transfer_id="t-more", transfer_type=TransferType.MASTER_TO_SUB, asset="INR",
            amount=Decimal("20"), creation_timestamp=1700000000.0, source="master-123", destination="sub-456",
        )
        await self.exchange._create_transfer(transfer)
        self.assertEqual(TransferState.COMPLETED, self.exchange.get_transfer("t-more").state)

    @aioresponses()
    async def test_transfer_refused_with_an_error_status_is_failed(self, mock_api):
        mock_api.post(self._transfer_url(), status=400, body=json.dumps({"message": "Insufficient balance"}))
        transfer = WalletTransfer(
            client_transfer_id="t-400", transfer_type=TransferType.MASTER_TO_SUB, asset="INR",
            amount=Decimal("20"), creation_timestamp=1700000000.0, source="master-123", destination="sub-456",
        )
        await self.exchange._create_transfer(transfer)
        self.assertEqual(TransferState.FAILED, self.exchange.get_transfer("t-400").state)
        self.assertEqual(1, len(self.failed_logger.event_log))

    @aioresponses()
    async def test_get_profile(self, mock_api):
        profile = {"data": {"brokerID": "master-123", "userName": "M"}}
        mock_api.get(self._profile_url(), body=json.dumps(profile), repeat=True)

        prof = await self.exchange.get_profile(use_master=True)
        self.assertEqual("master-123", prof.get("brokerID"))

    @aioresponses()
    async def test_master_balances_use_master_endpoint(self, mock_api):
        # Master balances must come from /api/v1/master/me/getBalance/ (note "Locked": null).
        master_balances = {"data": {"Available": {"INR": "100.5", "BTC": "0"}, "Locked": None}}
        mock_api.get(
            web_utils.private_rest_url(CONSTANTS.MASTER_BALANCE_PATH_URL),
            body=json.dumps(master_balances),
            repeat=True,
        )

        bal = await self.exchange.get_balances(use_master=True)
        self.assertEqual(Decimal("100.5"), bal["INR"]["total"])
        self.assertEqual(Decimal("0"), bal["INR"]["locked"])

    @aioresponses()
    async def test_regular_balances_use_v2_endpoint(self, mock_api):
        balances = {"data": {"Available": {"INR": "100.5"}, "Locked": {"INR": "5"}}}
        mock_api.get(
            web_utils.private_rest_url(CONSTANTS.BALANCE_V2_PATH_URL),
            body=json.dumps(balances),
            repeat=True,
        )

        bal = await self.exchange.get_balances(use_master=False)
        self.assertEqual(Decimal("105.5"), bal["INR"]["total"])

    def test_missing_master_credentials_raises(self):
        exchange = CsxExchange(
            csx_api_key="primary",
            csx_api_secret=_VALID_SECRET,
            trading_pairs=["BTC-INR"],
            trading_required=False,
            domain=CONSTANTS.DEFAULT_DOMAIN,
        )
        with self.assertRaises(ValueError):
            exchange.transfer_to_master(asset="INR", amount=Decimal("20"), from_account="sub-456")

    # ── External transfers (crypto withdrawal / deposit) ───────────────────────

    def _withdraw_url(self):
        return web_utils.private_rest_url(CONSTANTS.WITHDRAWAL_PATH_URL)

    @aioresponses()
    async def test_withdrawal_accepted_completes_with_request_id(self, mock_api):
        # CSX takes a RAW address (no whitelist) and returns the request id inside the message
        # string; with no status endpoint, an accepted request is COMPLETED.
        mock_api.post(self._withdraw_url(), body=json.dumps(
            {"message": "Withdrawal request processed successfully. Request ID: 08875d18-0ecb-418c-b6d0-d3b6cd737516"}
        ))
        transfer = WalletTransfer(
            client_transfer_id="wd1",
            transfer_type=TransferType.WITHDRAWAL,
            asset="USDT",
            amount=Decimal("5"),
            creation_timestamp=1700000000.0,
            address="0xabc0000000000000000000000000000000000000",
            network="eth",
        )
        update = await self.exchange._place_withdrawal(transfer)
        self.assertEqual(TransferState.COMPLETED, update.new_state)
        self.assertEqual("08875d18-0ecb-418c-b6d0-d3b6cd737516", update.exchange_transfer_id)

    @aioresponses()
    async def test_withdrawal_rejected_message_raises(self, mock_api):
        mock_api.post(self._withdraw_url(), body=json.dumps({"message": "Insufficient balance"}))
        transfer = WalletTransfer(
            client_transfer_id="wd2", transfer_type=TransferType.WITHDRAWAL, asset="USDT",
            amount=Decimal("5"), creation_timestamp=1700000000.0, address="0xabc", network="eth",
        )
        with self.assertRaises(TransferOutcomeUnknownError):
            await self.exchange._place_withdrawal(transfer)

    @aioresponses()
    async def test_withdrawal_could_not_be_processed_is_unknown_not_completed(self, mock_api):
        # Contains "processed" but is not the success message.
        mock_api.post(self._withdraw_url(), body=json.dumps({"message": "Withdrawal could not be processed"}))
        transfer = WalletTransfer(
            client_transfer_id="wd-np", transfer_type=TransferType.WITHDRAWAL, asset="USDT",
            amount=Decimal("5"), creation_timestamp=1700000000.0, address="0xabc", network="eth",
        )
        await self.exchange._create_transfer(transfer)
        self.assertEqual(TransferState.UNKNOWN, self.exchange.get_transfer("wd-np").state)
        self.assertEqual(0, len(self.completed_logger.event_log))

    # ── INR bank payout ────────────────────────────────────────────────────────

    def _inr_withdraw_url(self):
        return web_utils.private_rest_url(CONSTANTS.INR_WITHDRAWAL_PATH_URL)

    async def test_inr_withdrawal_refuses_bad_amounts_before_sending(self):
        with aioresponses() as mock_api:
            for amount in (Decimal("0"), Decimal("-5"), Decimal("NaN"), Decimal("Infinity"), "abc", None):
                with self.subTest(amount=amount), self.assertRaises(ValueError):
                    await self.exchange.withdraw_inr_to_bank(amount=amount, account_number="1234567890")
            with self.assertRaises(ValueError):
                await self.exchange.withdraw_inr_to_bank(amount=Decimal("100"), account_number="  ")
            self.assertEqual({}, mock_api.requests)  # nothing reached CSX

    @aioresponses()
    async def test_inr_withdrawal_sends_a_plain_decimal_amount(self, mock_api):
        mock_api.post(self._inr_withdraw_url(), body=json.dumps({"data": {"requestId": "r-1"}}))

        result = await self.exchange.withdraw_inr_to_bank(amount=Decimal("1E+3"), account_number=" 1234567890 ")

        self.assertEqual("r-1", result["data"]["requestId"])
        (_, calls), = mock_api.requests.items()
        sent = calls[0].kwargs["data"]
        sent = json.loads(sent) if isinstance(sent, str) else sent
        self.assertEqual({"amount": "1000", "accountNumber": "1234567890"}, sent)

    @aioresponses()
    async def test_parentless_account_self_transfer_is_refused_before_sending(self, mock_api):
        # When the configured account IS the master it has no parentID, so both omitted sides
        # resolve to its own brokerID. That self-transfer must never be submitted.
        mock_api.get(self._profile_url(), body=json.dumps({"data": {"brokerID": "only-me"}}))

        transfer = WalletTransfer(
            client_transfer_id="t-self", transfer_type=TransferType.SUB_TO_MASTER, asset="INR",
            amount=Decimal("20"), creation_timestamp=1700000000.0,
        )
        await self.exchange._create_transfer(transfer)  # transferFunds is NOT mocked

        tracked = self.exchange.get_transfer("t-self")
        self.assertEqual(TransferState.FAILED, tracked.state)
        self.assertIn("to itself", tracked.error_message)
        self.assertFalse(transfer.request_sent)

    @aioresponses()
    async def test_timeout_after_the_transfer_was_sent_is_unknown(self, mock_api):
        # CSX's 20s MASTER_REQUEST_TIMEOUT can fire after CSX already moved the funds.
        mock_api.post(self._transfer_url(), exception=asyncio.TimeoutError())
        unknown_logger = EventLogger()
        self.exchange.add_listener(MarketEvent.WalletTransferUnknown, unknown_logger)

        transfer = WalletTransfer(
            client_transfer_id="t-timeout", transfer_type=TransferType.MASTER_TO_SUB, asset="INR",
            amount=Decimal("20"), creation_timestamp=1700000000.0, source="master-123", destination="sub-456",
        )
        await self.exchange._create_transfer(transfer)

        self.assertEqual(TransferState.UNKNOWN, self.exchange.get_transfer("t-timeout").state)
        self.assertEqual(1, len(unknown_logger.event_log))
        self.assertEqual(0, len(self.failed_logger.event_log))  # must not invite a retry

    @aioresponses()
    async def test_withdrawal_without_a_message_is_unknown(self, mock_api):
        mock_api.post(self._withdraw_url(), body=json.dumps({}))
        transfer = WalletTransfer(
            client_transfer_id="wd-empty", transfer_type=TransferType.WITHDRAWAL, asset="USDT",
            amount=Decimal("5"), creation_timestamp=1700000000.0, address="0xabc", network="eth",
        )
        await self.exchange._create_transfer(transfer)
        self.assertEqual(TransferState.UNKNOWN, self.exchange.get_transfer("wd-empty").state)

    async def test_withdrawal_amount_a_float_would_round_is_refused_before_sending(self):
        transfer = WalletTransfer(
            client_transfer_id="wd-precise", transfer_type=TransferType.WITHDRAWAL, asset="USDT",
            amount=Decimal("1.00000000000000000001"), creation_timestamp=1700000000.0,
            address="0xabc", network="eth",
        )
        with self.assertRaises(ValueError):
            await self.exchange._place_withdrawal(transfer)
        self.assertFalse(transfer.request_sent)

    async def test_stop_network_closes_the_master_proxy_session_too(self):
        # Behind a proxy, master-key calls get their own aiohttp session; it must not leak on shutdown.
        exchange = CsxExchange(
            csx_api_key="primary",
            csx_api_secret=_VALID_SECRET,
            csx_master_api_key="master",
            csx_master_api_secret=_VALID_SECRET,
            trading_pairs=["BTC-INR"],
            trading_required=False,
            domain=CONSTANTS.DEFAULT_DOMAIN,
            csx_proxy_url="http://user:pass@127.0.0.1:3128",
        )
        primary_factory = exchange._web_assistants_factory
        master_factory = exchange._master_web_factory  # created lazily, as a transfer would
        primary_factory.close = AsyncMock()
        master_factory.close = AsyncMock()

        await exchange.stop_network()

        primary_factory.close.assert_awaited_once()
        master_factory.close.assert_awaited_once()
        self.assertIsNone(exchange._master_web_assistants_factory)

    def test_withdrawal_requires_address_and_network(self):
        # Missing address -> ValueError up front (before scheduling); raw address, no whitelist.
        with self.assertRaises(ValueError):
            self.exchange.withdraw_to_address(asset="USDT", amount=Decimal("5"), network="eth")

    def test_csx_does_not_require_whitelisted_address(self):
        self.assertFalse(self.exchange.requires_whitelisted_address)

    @aioresponses()
    async def test_get_deposit_address_from_profile(self, mock_api):
        mock_api.get(self._profile_url(), body=json.dumps(
            {"data": {"brokerID": "b1", "walletAddress": [
                {"instrument": "btc", "address": "bc1qexample"},
                {"instrument": "usdt", "address": "0xdeposit"}]}}))
        result = await self.exchange.get_deposit_address(asset="USDT")
        self.assertEqual("0xdeposit", result["address"])

    @aioresponses()
    async def test_get_deposit_address_missing_asset_raises(self, mock_api):
        mock_api.get(self._profile_url(), body=json.dumps(
            {"data": {"walletAddress": [{"instrument": "btc", "address": "bc1qexample"}]}}))
        with self.assertRaises(ValueError):
            await self.exchange.get_deposit_address(asset="ETH")

    @aioresponses()
    async def test_placeholder_deposit_address_is_rejected(self, mock_api):
        # Verified live: CSX returns only {"instrument": "btc", "address": "NOTAVAILABLE123"} —
        # a placeholder. It must never be handed back as if it were a fundable address.
        mock_api.get(self._profile_url(), body=json.dumps(
            {"data": {"brokerID": "b1", "walletAddress": [
                {"instrument": "btc", "address": "NOTAVAILABLE123"}]}}))
        with self.assertRaises(ValueError) as ctx:
            await self.exchange.get_deposit_address(asset="BTC")
        self.assertIn("placeholder", str(ctx.exception).lower())

    def test_placeholder_address_detection(self):
        for value in ("NOTAVAILABLE123", "notavailable", "", None, "  "):
            self.assertTrue(self.exchange._is_placeholder_address(value), value)
        for value in ("bc1qexample", "0xdeadbeef", "TJZozM6TW5kP5mx3S2cxNQX3knj2SQzgWW"):
            self.assertFalse(self.exchange._is_placeholder_address(value), value)
