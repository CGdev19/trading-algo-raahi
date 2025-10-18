import logging
import os, sys
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from typing import Dict, Any, Optional, List
import requests
import hashlib, pyotp
from dotenv import load_dotenv
from brokers.base import BrokerBase
from kiteconnect import KiteConnect, KiteTicker
import pandas as pd
from threading import Thread

from logger import logger


load_dotenv()


# --- Zerodha Broker ---
class ZerodhaBroker(BrokerBase):
    """A broker class for Zerodha's Kite Connect API.

    This class handles authentication, order placement, and WebSocket
    data streaming for Zerodha.

    Attributes:
        without_totp (bool): If True, uses a manual request token flow for
            authentication. Otherwise, uses a TOTP-based flow.
        kite (KiteConnect): An instance of the Kite Connect API client.
        auth_response_data (Dict[str, Any]): The response from the
            authentication endpoint.
        kite_ws (KiteTicker): An instance of the Kite Ticker for WebSocket data.
        tick_counter (int): A counter for received ticks.
        symbols (List[str]): A list of symbols to subscribe to via WebSocket.
    """

    def __init__(self, without_totp: bool):
        """Initializes the ZerodhaBroker.

        Args:
            without_totp: If True, authentication will be done manually
                by providing a request token.
        """
        super().__init__()
        self.without_totp = without_totp
        self.kite, self.auth_response_data = self.authenticate()
        # self.kite.set_access_token(self.auth_response_data["access_token"])
        self.kite_ws = KiteTicker(
            api_key=os.getenv("BROKER_API_KEY"),
            access_token=self.auth_response_data["access_token"],
        )
        self.tick_counter = 0
        self.symbols = []

    def authenticate(self) -> Tuple[KiteConnect, Dict[str, Any]]:
        """Authenticates with the Zerodha Kite Connect API.

        This method supports both a manual request token flow and a TOTP-based
        automated flow.

        Returns:
            A tuple containing the authenticated KiteConnect instance and the
            authentication response data.

        Raises:
            Exception: If authentication fails or required environment
                variables are missing.
        """
        api_key = os.getenv("BROKER_API_KEY")
        api_secret = os.getenv("BROKER_API_SECRET")
        broker_id = os.getenv("BROKER_ID")
        totp_secret = os.getenv("BROKER_TOTP_KEY")
        password = os.getenv("BROKER_PASSWORD")

        if self.without_totp:
            kite = KiteConnect(api_key=os.getenv("BROKER_API_KEY"))
            print(
                "Please Login to Zerodha and get the request token from the URL.\n"
                f" {kite.login_url()} \nThen paste the request token here:"
            )
            request_token = input("Request Token: ")
            resp = kite.generate_session(request_token, os.environ["BROKER_API_SECRET"])
            return kite, resp

        if not all([api_key, api_secret, broker_id, totp_secret]):
            raise Exception("Missing one or more required environment variables.")

        session = requests.Session()

        # Step 1: Login
        login_url = "https://kite.zerodha.com/api/login"
        login_payload = {
            "user_id": broker_id,
            "password": password,
        }
        login_resp = session.post(login_url, data=login_payload)
        login_data = login_resp.json()
        if not login_data.get("data"):
            raise Exception(f"Login failed: {login_data}")
        request_id = login_data["data"]["request_id"]

        # Step 2: TwoFA
        twofa_url = "https://kite.zerodha.com/api/twofa"
        twofa_payload = {
            "user_id": broker_id,
            "request_id": request_id,
            "twofa_value": pyotp.TOTP(totp_secret).now(),
            # "twofa_type": "totp",
        }
        twofa_resp = session.post(twofa_url, data=twofa_payload)
        twofa_data = twofa_resp.json()
        if not twofa_data.get("data"):
            raise Exception(f"2FA failed: {twofa_data}")

        kite = KiteConnect(api_key=os.getenv("BROKER_API_KEY"))
        # Step 3: Get request_token from redirect
        connect_url = f"https://kite.trade/connect/login?api_key={api_key}"
        connect_resp = session.get(connect_url, allow_redirects=True)
        if "request_token=" not in connect_resp.url:
            raise Exception("Failed to get request_token from redirect URL.")
        request_token = connect_resp.url.split("request_token=")[1].split("&")[0]

        resp = kite.generate_session(request_token, os.environ["BROKER_API_SECRET"])

        return kite, resp
    
    def get_orders(self) -> List[Dict[str, Any]]:
        """Retrieves the list of orders for the current day.

        Returns:
            A list of order dictionaries.
        """
        return self.kite.orders()

    def get_quote(self, symbol: str, exchange: str) -> Dict[str, Any]:
        """Retrieves a quote for a given symbol.

        Args:
            symbol: The trading symbol.
            exchange: The exchange of the symbol.

        Returns:
            A dictionary containing the quote data.
        """
        if ":" not in symbol:
            symbol = exchange + ":" + symbol
        return self.kite.quote(symbol)

    def place_gtt_order(
        self,
        symbol: str,
        quantity: int,
        price: float,
        transaction_type: str,
        order_type: str,
        exchange: str,
        product: str,
        tag: str = "Unknown",
    ) -> int:
        """Places a Good Till Triggered (GTT) order.

        Args:
            symbol: The trading symbol.
            quantity: The order quantity.
            price: The trigger price.
            transaction_type: The transaction type ("BUY" or "SELL").
            order_type: The order type ("LIMIT" or "MARKET").
            exchange: The exchange.
            product: The product type.
            tag: An optional tag for the order.

        Returns:
            The trigger ID of the GTT order.

        Raises:
            ValueError: If the order or transaction type is invalid.
        """
        if order_type not in ["LIMIT", "MARKET"]:
            raise ValueError(f"Invalid order type: {order_type}")

        if transaction_type not in ["BUY", "SELL"]:
            raise ValueError(f"Invalid transaction type: {transaction_type}")

        order_obj = {
            "exchange": exchange,
            "tradingsymbol": symbol,
            "transaction_type": transaction_type,
            "quantity": quantity,
            "order_type": order_type,
            "product": product,
            "price": price,
            "tag": tag,
        }
        last_price = self.get_quote(symbol, exchange)[
            exchange + ":" + symbol
        ]["last_price"]
        order_id = self.kite.place_gtt(
            trigger_type=self.kite.GTT_TYPE_SINGLE,
            tradingsymbol=symbol,
            exchange=exchange,
            trigger_values=[price],
            last_price=last_price,
            orders=order_obj,
        )
        return order_id["trigger_id"]

    def place_order(
        self,
        symbol: str,
        quantity: int,
        price: float,
        transaction_type: str,
        order_type: str,
        variety: str,
        exchange: str,
        product: str,
        tag: str = "Unknown",
    ) -> int:
        """Places a regular order.

        Args:
            symbol: The trading symbol.
            quantity: The order quantity.
            price: The order price (for LIMIT orders).
            transaction_type: The transaction type ("BUY" or "SELL").
            order_type: The order type ("LIMIT" or "MARKET").
            variety: The order variety.
            exchange: The exchange.
            product: The product type.
            tag: An optional tag for the order.

        Returns:
            The order ID if successful, -1 otherwise.

        Raises:
            ValueError: If the order, transaction, or variety type is invalid.
        """
        if order_type == "LIMIT":
            order_type = self.kite.ORDER_TYPE_LIMIT
        elif order_type == "MARKET":
            order_type = self.kite.ORDER_TYPE_MARKET
        else:
            raise ValueError(f"Invalid order type: {order_type}")

        if transaction_type == "BUY":
            transaction_type = self.kite.TRANSACTION_TYPE_BUY
        elif transaction_type == "SELL":
            transaction_type = self.kite.TRANSACTION_TYPE_SELL
        else:
            raise ValueError(f"Invalid transaction type: {transaction_type}")

        if variety == "REGULAR":
            variety = self.kite.VARIETY_REGULAR
        else:
            raise ValueError(f"Invalid variety: {variety}")

        logger.info(
            f"Placing order for {symbol} with quantity {quantity} at {price} "
            f"with order type {order_type} and transaction type {transaction_type}, "
            f"variety {variety}, exchange {exchange}, product {product}, tag {tag}"
        )
        order_attempt = 0
        try:
            while order_attempt < 5:
                order_id = self.kite.place_order(
                    variety=variety,
                    exchange=exchange,
                    tradingsymbol=symbol,
                    transaction_type=transaction_type,
                    quantity=quantity,
                    product=product,
                    order_type=order_type,
                    price=price if order_type == "LIMIT" else None,
                    tag=tag,
                )
                logger.info(f"Order placed: {order_id}")
                return order_id
            logger.error("Order placement failed after 5 attempts")
            return -1
        except Exception as e:
            logger.error(f"Order placement failed: {e}")
            return -1

    def get_quote(self, symbol: str) -> Dict[str, Any]:
        """Retrieves a quote for a given symbol.

        Args:
            symbol: The trading symbol.

        Returns:
            A dictionary containing the quote data.
        """
        return self.kite.quote(symbol)

    def get_positions(self) -> Dict[str, Any]:
        """Retrieves the current positions.

        Returns:
            A dictionary containing the position data.
        """
        return self.kite.positions()

    def symbols_to_subscribe(self, symbols: List[str]):
        """Sets the symbols to be subscribed to via WebSocket.

        Args:
            symbols: A list of symbol strings.
        """
        self.symbols = symbols

    ## Websocket Calllbacks
    def on_ticks(self, ws: KiteTicker, ticks: List[Dict[str, Any]]):  # noqa
        """Callback for handling incoming ticks from the WebSocket.

        Args:
            ws: The WebSocket instance.
            ticks: A list of tick data dictionaries.
        """
        # Callback to receive ticks.
        logger.info("Ticks: {}".format(ticks))
        # self.tick_counter += 1

    def on_connect(self, ws: KiteTicker, response: Dict[str, Any]):  # noqa
        """Callback for when the WebSocket connection is established.

        Args:
            ws: The WebSocket instance.
            response: The connection response.
        """
        # Callback on successful connect.
        # Subscribe to a list of instrument_tokens (RELIANCE and ACC here).
        logger.info("Connected")
        # Set RELIANCE to tick in `full` mode.
        ws.subscribe(self.symbols)
        ws.set_mode(ws.MODE_FULL, self.symbols)

    def on_order_update(self, ws: KiteTicker, data: Dict[str, Any]):
        """Callback for handling order updates from the WebSocket.

        Args:
            ws: The WebSocket instance.
            data: The order update data.
        """
        logger.info("Order update : {}".format(data))

    def on_close(self, ws: KiteTicker, code: int, reason: str):
        """Callback for when the WebSocket connection is closed.

        Args:
            ws: The WebSocket instance.
            code: The closure code.
            reason: The reason for closure.
        """
        logger.info(
            "Connection closed: {code} - {reason}".format(code=code, reason=reason)
        )

    # Callback when connection closed with error.
    def on_error(self, ws: KiteTicker, code: int, reason: str):
        """Callback for handling WebSocket errors.

        Args:
            ws: The WebSocket instance.
            code: The error code.
            reason: The reason for the error.
        """
        logger.info(
            "Connection error: {code} - {reason}".format(code=code, reason=reason)
        )

    # Callback when reconnect is on progress
    def on_reconnect(self, ws: KiteTicker, attempts_count: int):
        """Callback for when the WebSocket is reconnecting.

        Args:
            ws: The WebSocket instance.
            attempts_count: The number of reconnection attempts.
        """
        logger.info("Reconnecting: {}".format(attempts_count))

    # Callback when all reconnect failed (exhausted max retries)
    def on_noreconnect(self, ws: KiteTicker):
        """Callback for when the WebSocket fails to reconnect.

        Args:
            ws: The WebSocket instance.
        """
        logger.info("Reconnect failed.")

    def download_instruments(self):
        """Downloads the list of all available instruments."""
        instruments = self.kite.instruments()
        self.instruments_df = pd.DataFrame(instruments)

    def get_instruments(self) -> pd.DataFrame:
        """Returns the DataFrame of available instruments.

        Returns:
            A pandas DataFrame containing instrument data.
        """
        return self.instruments_df

    def connect_websocket(self):
        """Connects to the WebSocket for live data streaming."""
        self.kite_ws.on_ticks = self.on_ticks
        self.kite_ws.on_connect = self.on_connect
        self.kite_ws.on_order_update = self.on_order_update
        self.kite_ws.on_close = self.on_close
        self.kite_ws.on_error = self.on_error
        self.kite_ws.on_reconnect = self.on_reconnect
        self.kite_ws.on_noreconnect = self.on_noreconnect
        self.kite_ws.connect(threaded=True)
        
