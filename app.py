"""
Stoker - A cloud-based Stock Trading application using Flask and AWS
Single-file Flask backend with real-time market streaming, AWS DynamoDB persistence
(with automatic local SQLite fallback), portfolio/wallet management, and Zerodha Kite-style APIs.
"""

from __future__ import annotations

import json
import math
import os
import queue
import random
import sqlite3
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, Dict, List, Optional

import boto3
import requests
from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError
from flask import (
    Flask,
    Response,
    jsonify,
    render_template,
    request,
    session,
    stream_with_context,
)
from werkzeug.security import check_password_hash, generate_password_hash

# ---------------------------------------------------------------------------
# Flask Application Configuration
# ---------------------------------------------------------------------------
app = Flask(__name__, template_folder="templates")
app.secret_key = os.environ.get("STOKER_SECRET_KEY", "stoker-cloud-aws-flask-secret-2026")
app.config["JSON_SORT_KEYS"] = False

AWS_REGION = os.environ.get("AWS_REGION", "us-east-1")
DYNAMO_PREFIX = os.environ.get("STOKER_DYNAMO_PREFIX", "stoker")
LOCAL_DB_PATH = os.environ.get("STOKER_DB_PATH", os.path.join(os.path.dirname(__file__), "stoker_cloud.db"))
SIGNUP_BONUS_USD = 100.00


# ---------------------------------------------------------------------------
# Comprehensive Global & Indian Stock Universe (65+ Popular Stocks & ETFs)
# ---------------------------------------------------------------------------
STOCK_CATALOG: List[Dict[str, Any]] = [
    # Mega-Cap Tech & AI
    {"symbol": "AAPL", "name": "Apple Inc.", "sector": "Technology", "exchange": "NASDAQ", "base": 228.50, "vol": 0.015, "pe": 34.2, "cap": "3.48T"},
    {"symbol": "MSFT", "name": "Microsoft Corporation", "sector": "Technology", "exchange": "NASDAQ", "base": 442.80, "vol": 0.014, "pe": 36.8, "cap": "3.29T"},
    {"symbol": "NVDA", "name": "NVIDIA Corporation", "sector": "Semiconductors", "exchange": "NASDAQ", "base": 138.40, "vol": 0.028, "pe": 54.6, "cap": "3.39T"},
    {"symbol": "GOOGL", "name": "Alphabet Inc.", "sector": "Technology", "exchange": "NASDAQ", "base": 182.65, "vol": 0.017, "pe": 24.1, "cap": "2.25T"},
    {"symbol": "AMZN", "name": "Amazon.com Inc.", "sector": "E-Commerce & Cloud", "exchange": "NASDAQ", "base": 212.30, "vol": 0.019, "pe": 43.5, "cap": "2.23T"},
    {"symbol": "META", "name": "Meta Platforms Inc.", "sector": "Social & AI", "exchange": "NASDAQ", "base": 594.20, "vol": 0.021, "pe": 28.4, "cap": "1.50T"},
    {"symbol": "TSLA", "name": "Tesla Inc.", "sector": "EV & Clean Energy", "exchange": "NASDAQ", "base": 348.90, "vol": 0.034, "pe": 88.2, "cap": "1.11T"},
    {"symbol": "AVGO", "name": "Broadcom Inc.", "sector": "Semiconductors", "exchange": "NASDAQ", "base": 184.75, "vol": 0.024, "pe": 41.3, "cap": "862B"},
    {"symbol": "TSM", "name": "Taiwan Semiconductor", "sector": "Semiconductors", "exchange": "NYSE", "base": 196.40, "vol": 0.022, "pe": 29.7, "cap": "1.02T"},
    {"symbol": "ASML", "name": "ASML Holding N.V.", "sector": "Semiconductors", "exchange": "NASDAQ", "base": 718.50, "vol": 0.023, "pe": 37.9, "cap": "284B"},
    {"symbol": "AMD", "name": "Advanced Micro Devices", "sector": "Semiconductors", "exchange": "NASDAQ", "base": 141.20, "vol": 0.029, "pe": 48.1, "cap": "229B"},
    {"symbol": "INTC", "name": "Intel Corporation", "sector": "Semiconductors", "exchange": "NASDAQ", "base": 24.85, "vol": 0.027, "pe": 21.4, "cap": "107B"},
    {"symbol": "QCOM", "name": "Qualcomm Incorporated", "sector": "Semiconductors", "exchange": "NASDAQ", "base": 164.30, "vol": 0.021, "pe": 19.6, "cap": "182B"},
    {"symbol": "ARM", "name": "Arm Holdings plc", "sector": "Semiconductors", "exchange": "NASDAQ", "base": 146.90, "vol": 0.032, "pe": 92.0, "cap": "154B"},
    {"symbol": "MU", "name": "Micron Technology", "sector": "Semiconductors", "exchange": "NASDAQ", "base": 102.45, "vol": 0.026, "pe": 23.8, "cap": "114B"},
    # Enterprise Software & Cloud
    {"symbol": "ORCL", "name": "Oracle Corporation", "sector": "Cloud & Software", "exchange": "NYSE", "base": 179.60, "vol": 0.018, "pe": 38.4, "cap": "498B"},
    {"symbol": "CRM", "name": "Salesforce Inc.", "sector": "Cloud & Software", "exchange": "NYSE", "base": 334.10, "vol": 0.019, "pe": 46.2, "cap": "320B"},
    {"symbol": "ADBE", "name": "Adobe Inc.", "sector": "Cloud & Software", "exchange": "NASDAQ", "base": 496.25, "vol": 0.020, "pe": 39.1, "cap": "219B"},
    {"symbol": "NOW", "name": "ServiceNow Inc.", "sector": "Cloud & Software", "exchange": "NYSE", "base": 994.80, "vol": 0.021, "pe": 78.5, "cap": "204B"},
    {"symbol": "PLTR", "name": "Palantir Technologies", "sector": "AI & Data", "exchange": "NYSE", "base": 64.75, "vol": 0.036, "pe": 142.0, "cap": "147B"},
    {"symbol": "SNOW", "name": "Snowflake Inc.", "sector": "Cloud & Software", "exchange": "NYSE", "base": 162.40, "vol": 0.030, "pe": 65.0, "cap": "54B"},
    {"symbol": "IBM", "name": "IBM Corporation", "sector": "Technology", "exchange": "NYSE", "base": 218.90, "vol": 0.014, "pe": 24.5, "cap": "202B"},
    {"symbol": "CSCO", "name": "Cisco Systems Inc.", "sector": "Networking", "exchange": "NASDAQ", "base": 58.40, "vol": 0.013, "pe": 21.8, "cap": "234B"},
    {"symbol": "CRWD", "name": "CrowdStrike Holdings", "sector": "Cybersecurity", "exchange": "NASDAQ", "base": 348.20, "vol": 0.027, "pe": 84.3, "cap": "85B"},
    {"symbol": "PANW", "name": "Palo Alto Networks", "sector": "Cybersecurity", "exchange": "NASDAQ", "base": 384.60, "vol": 0.022, "pe": 52.1, "cap": "126B"},
    # Consumer Internet, Streaming & Mobility
    {"symbol": "NFLX", "name": "Netflix Inc.", "sector": "Entertainment", "exchange": "NASDAQ", "base": 884.50, "vol": 0.022, "pe": 45.7, "cap": "378B"},
    {"symbol": "UBER", "name": "Uber Technologies Inc.", "sector": "Mobility", "exchange": "NYSE", "base": 71.80, "vol": 0.024, "pe": 32.4, "cap": "151B"},
    {"symbol": "ABNB", "name": "Airbnb Inc.", "sector": "Travel & Tech", "exchange": "NASDAQ", "base": 134.90, "vol": 0.023, "pe": 31.2, "cap": "86B"},
    {"symbol": "SHOP", "name": "Shopify Inc.", "sector": "E-Commerce", "exchange": "NYSE", "base": 108.60, "vol": 0.031, "pe": 76.4, "cap": "140B"},
    {"symbol": "SPOT", "name": "Spotify Technology", "sector": "Entertainment", "exchange": "NYSE", "base": 462.30, "vol": 0.026, "pe": 68.9, "cap": "92B"},
    {"symbol": "DIS", "name": "Walt Disney Co.", "sector": "Entertainment", "exchange": "NYSE", "base": 112.40, "vol": 0.017, "pe": 24.9, "cap": "204B"},
    {"symbol": "SONY", "name": "Sony Group Corp.", "sector": "Consumer Tech", "exchange": "NYSE", "base": 20.85, "vol": 0.018, "pe": 18.7, "cap": "126B"},
    # Banking, Fintech & Payments
    {"symbol": "JPM", "name": "JPMorgan Chase & Co.", "sector": "Finance", "exchange": "NYSE", "base": 242.60, "vol": 0.014, "pe": 13.4, "cap": "684B"},
    {"symbol": "BAC", "name": "Bank of America Corp.", "sector": "Finance", "exchange": "NYSE", "base": 45.90, "vol": 0.016, "pe": 14.1, "cap": "353B"},
    {"symbol": "GS", "name": "Goldman Sachs Group", "sector": "Finance", "exchange": "NYSE", "base": 588.40, "vol": 0.017, "pe": 17.6, "cap": "185B"},
    {"symbol": "V", "name": "Visa Inc.", "sector": "Fintech", "exchange": "NYSE", "base": 312.70, "vol": 0.012, "pe": 31.8, "cap": "612B"},
    {"symbol": "MA", "name": "Mastercard Inc.", "sector": "Fintech", "exchange": "NYSE", "base": 524.80, "vol": 0.013, "pe": 38.2, "cap": "482B"},
    {"symbol": "PYPL", "name": "PayPal Holdings Inc.", "sector": "Fintech", "exchange": "NASDAQ", "base": 86.45, "vol": 0.025, "pe": 19.5, "cap": "87B"},
    {"symbol": "SQ", "name": "Block Inc.", "sector": "Fintech", "exchange": "NYSE", "base": 89.30, "vol": 0.030, "pe": 34.8, "cap": "55B"},
    {"symbol": "COIN", "name": "Coinbase Global Inc.", "sector": "Crypto & Fintech", "exchange": "NASDAQ", "base": 298.40, "vol": 0.044, "pe": 47.2, "cap": "74B"},
    {"symbol": "BRK.B", "name": "Berkshire Hathaway B", "sector": "Conglomerate", "exchange": "NYSE", "base": 468.20, "vol": 0.010, "pe": 22.1, "cap": "1.01T"},
    # Healthcare & Pharma
    {"symbol": "LLY", "name": "Eli Lilly and Co.", "sector": "Healthcare", "exchange": "NYSE", "base": 798.50, "vol": 0.020, "pe": 82.4, "cap": "758B"},
    {"symbol": "UNH", "name": "UnitedHealth Group", "sector": "Healthcare", "exchange": "NYSE", "base": 592.40, "vol": 0.015, "pe": 25.3, "cap": "546B"},
    {"symbol": "JNJ", "name": "Johnson & Johnson", "sector": "Healthcare", "exchange": "NYSE", "base": 154.60, "vol": 0.010, "pe": 16.8, "cap": "372B"},
    {"symbol": "PFE", "name": "Pfizer Inc.", "sector": "Healthcare", "exchange": "NYSE", "base": 26.15, "vol": 0.016, "pe": 13.9, "cap": "148B"},
    {"symbol": "MRK", "name": "Merck & Co. Inc.", "sector": "Healthcare", "exchange": "NYSE", "base": 102.30, "vol": 0.014, "pe": 17.2, "cap": "258B"},
    {"symbol": "ABBV", "name": "AbbVie Inc.", "sector": "Healthcare", "exchange": "NYSE", "base": 178.90, "vol": 0.014, "pe": 27.4, "cap": "316B"},
    # Retail, Consumer & Food
    {"symbol": "WMT", "name": "Walmart Inc.", "sector": "Retail", "exchange": "NYSE", "base": 91.45, "vol": 0.012, "pe": 37.5, "cap": "735B"},
    {"symbol": "COST", "name": "Costco Wholesale", "sector": "Retail", "exchange": "NASDAQ", "base": 946.20, "vol": 0.013, "pe": 55.8, "cap": "419B"},
    {"symbol": "HD", "name": "Home Depot Inc.", "sector": "Retail", "exchange": "NYSE", "base": 412.80, "vol": 0.014, "pe": 27.2, "cap": "410B"},
    {"symbol": "NKE", "name": "Nike Inc.", "sector": "Consumer", "exchange": "NYSE", "base": 78.65, "vol": 0.020, "pe": 22.9, "cap": "117B"},
    {"symbol": "MCD", "name": "McDonald's Corp.", "sector": "Consumer", "exchange": "NYSE", "base": 294.30, "vol": 0.011, "pe": 25.4, "cap": "211B"},
    {"symbol": "SBUX", "name": "Starbucks Corp.", "sector": "Consumer", "exchange": "NASDAQ", "base": 98.40, "vol": 0.018, "pe": 28.1, "cap": "112B"},
    {"symbol": "KO", "name": "Coca-Cola Company", "sector": "Consumer", "exchange": "NYSE", "base": 64.20, "vol": 0.009, "pe": 25.8, "cap": "277B"},
    {"symbol": "PEP", "name": "PepsiCo Inc.", "sector": "Consumer", "exchange": "NASDAQ", "base": 162.10, "vol": 0.010, "pe": 23.4, "cap": "223B"},
    # Energy, Aerospace & Industrials
    {"symbol": "XOM", "name": "Exxon Mobil Corp.", "sector": "Energy", "exchange": "NYSE", "base": 118.70, "vol": 0.015, "pe": 14.8, "cap": "522B"},
    {"symbol": "CVX", "name": "Chevron Corporation", "sector": "Energy", "exchange": "NYSE", "base": 156.90, "vol": 0.015, "pe": 16.2, "cap": "284B"},
    {"symbol": "BA", "name": "Boeing Company", "sector": "Aerospace", "exchange": "NYSE", "base": 158.40, "vol": 0.024, "pe": 0.0, "cap": "118B"},
    {"symbol": "CAT", "name": "Caterpillar Inc.", "sector": "Industrials", "exchange": "NYSE", "base": 392.10, "vol": 0.016, "pe": 17.9, "cap": "190B"},
    {"symbol": "LMT", "name": "Lockheed Martin", "sector": "Aerospace", "exchange": "NYSE", "base": 532.40, "vol": 0.012, "pe": 19.4, "cap": "126B"},
    # Indian Blue-Chips (NSE converted to USD equivalent or quoted in USD ADR/NSE)
    {"symbol": "RELIANCE.NS", "name": "Reliance Industries", "sector": "Energy & Telecom", "exchange": "NSE", "base": 15.42, "vol": 0.016, "pe": 26.8, "cap": "210B"},
    {"symbol": "TCS.NS", "name": "Tata Consultancy Services", "sector": "IT Services", "exchange": "NSE", "base": 49.85, "vol": 0.014, "pe": 31.2, "cap": "180B"},
    {"symbol": "INFY.NS", "name": "Infosys Limited", "sector": "IT Services", "exchange": "NSE", "base": 22.90, "vol": 0.017, "pe": 28.4, "cap": "95B"},
    {"symbol": "HDFCBANK.NS", "name": "HDFC Bank Limited", "sector": "Finance", "exchange": "NSE", "base": 21.15, "vol": 0.014, "pe": 19.7, "cap": "161B"},
    {"symbol": "ICICIBANK.NS", "name": "ICICI Bank Limited", "sector": "Finance", "exchange": "NSE", "base": 15.68, "vol": 0.015, "pe": 18.9, "cap": "110B"},
    {"symbol": "TATAMOTORS.NS", "name": "Tata Motors Limited", "sector": "EV & Auto", "exchange": "NSE", "base": 9.84, "vol": 0.023, "pe": 11.4, "cap": "36B"},
    {"symbol": "WIPRO.NS", "name": "Wipro Limited", "sector": "IT Services", "exchange": "NSE", "base": 3.56, "vol": 0.018, "pe": 24.6, "cap": "37B"},
    {"symbol": "SBIN.NS", "name": "State Bank of India", "sector": "Finance", "exchange": "NSE", "base": 9.92, "vol": 0.019, "pe": 11.2, "cap": "89B"},
    {"symbol": "ITC.NS", "name": "ITC Limited", "sector": "Consumer", "exchange": "NSE", "base": 5.74, "vol": 0.012, "pe": 27.9, "cap": "72B"},
    # Major ETFs & Index Benchmarks
    {"symbol": "SPY", "name": "SPDR S&P 500 ETF Trust", "sector": "Index ETF", "exchange": "NYSE", "base": 598.40, "vol": 0.009, "pe": 26.5, "cap": "620B"},
    {"symbol": "QQQ", "name": "Invesco QQQ Trust", "sector": "Index ETF", "exchange": "NASDAQ", "base": 514.20, "vol": 0.012, "pe": 33.1, "cap": "312B"},
]


# ---------------------------------------------------------------------------
# AWS DynamoDB + Local SQLite Cloud Storage Layer
# ---------------------------------------------------------------------------
class CloudPersistence:
    """
    Unified persistence layer prioritizing AWS DynamoDB (via boto3) when
    credentials/tables are available, with seamless local SQLite fallback
    so Stoker runs immediately in any environment.
    """

    def __init__(self) -> None:
        self.mode = "sqlite_fallback"
        self.aws_region = AWS_REGION
        self.aws_error: Optional[str] = None
        self.dynamodb = None
        self.users_table = None
        self.orders_table = None
        self.tx_table = None
        self._lock = threading.Lock()
        self._init_storage()

    def _init_storage(self) -> None:
        # Always initialize local SQLite schema as safety net
        self._init_sqlite()
        try:
            session_aws = boto3.Session(region_name=self.aws_region)
            creds = session_aws.get_credentials()
            if creds is None:
                self.aws_error = "No AWS credentials detected; running in Local Cloud Sandbox (SQLite)."
                return

            client = session_aws.client("dynamodb")
            # Quick non-blocking check if AWS endpoint is reachable and authorized
            existing = client.list_tables(Limit=10).get("TableNames", [])
            self.dynamodb = session_aws.resource("dynamodb")

            users_name = f"{DYNAMO_PREFIX}_users"
            orders_name = f"{DYNAMO_PREFIX}_orders"
            tx_name = f"{DYNAMO_PREFIX}_transactions"

            self._ensure_dynamo_table(client, existing, users_name, "email")
            self._ensure_dynamo_table(client, existing, orders_name, "order_id")
            self._ensure_dynamo_table(client, existing, tx_name, "tx_id")

            self.users_table = self.dynamodb.Table(users_name)
            self.orders_table = self.dynamodb.Table(orders_name)
            self.tx_table = self.dynamodb.Table(tx_name)
            self.mode = "aws_dynamodb"
            self.aws_error = None
        except (NoCredentialsError, ClientError, BotoCoreError, Exception) as exc:
            self.mode = "sqlite_fallback"
            self.aws_error = f"AWS DynamoDB unavailable ({type(exc).__name__}); using Local Cloud Sandbox."

    def _ensure_dynamo_table(self, client: Any, existing: List[str], name: str, pk: str) -> None:
        if name in existing:
            return
        client.create_table(
            TableName=name,
            KeySchema=[{"AttributeName": pk, "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": pk, "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
        )
        waiter = client.get_waiter("table_exists")
        waiter.wait(TableName=name)

    def _init_sqlite(self) -> None:
        with sqlite3.connect(LOCAL_DB_PATH) as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS users (
                    email TEXT PRIMARY KEY,
                    username TEXT NOT NULL,
                    password_hash TEXT NOT NULL,
                    main_wallet REAL NOT NULL DEFAULT 0.0,
                    bonus_wallet REAL NOT NULL DEFAULT 100.0,
                    holdings_json TEXT NOT NULL DEFAULT '{}',
                    watchlist_json TEXT NOT NULL DEFAULT '[]',
                    created_at TEXT NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS orders (
                    order_id TEXT PRIMARY KEY,
                    email TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    side TEXT NOT NULL,
                    order_type TEXT NOT NULL,
                    quantity INTEGER NOT NULL,
                    price REAL NOT NULL,
                    total_amount REAL NOT NULL,
                    wallet_used TEXT NOT NULL,
                    realized_pnl REAL NOT NULL DEFAULT 0.0,
                    status TEXT NOT NULL,
                    created_at TEXT NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS transactions (
                    tx_id TEXT PRIMARY KEY,
                    email TEXT NOT NULL,
                    tx_type TEXT NOT NULL,
                    wallet TEXT NOT NULL,
                    amount REAL NOT NULL,
                    description TEXT NOT NULL,
                    created_at TEXT NOT NULL
                )
                """
            )
            conn.commit()

    @staticmethod
    def _to_dynamo(obj: Any) -> Any:
        return json.loads(json.dumps(obj), parse_float=Decimal)

    @staticmethod
    def _from_dynamo(obj: Any) -> Any:
        if isinstance(obj, list):
            return [CloudPersistence._from_dynamo(x) for x in obj]
        if isinstance(obj, dict):
            return {k: CloudPersistence._from_dynamo(v) for k, v in obj.items()}
        if isinstance(obj, Decimal):
            return int(obj) if obj % 1 == 0 else float(obj)
        return obj

    def get_user(self, email: str) -> Optional[Dict[str, Any]]:
        email_key = email.strip().lower()
        if self.mode == "aws_dynamodb" and self.users_table is not None:
            try:
                resp = self.users_table.get_item(Key={"email": email_key})
                item = resp.get("Item")
                return self._from_dynamo(item) if item else None
            except Exception:
                pass

        with self._lock, sqlite3.connect(LOCAL_DB_PATH) as conn:
            conn.row_factory = sqlite3.Row
            row = conn.execute("SELECT * FROM users WHERE email = ?", (email_key,)).fetchone()
            if not row:
                return None
            return {
                "email": row["email"],
                "username": row["username"],
                "password_hash": row["password_hash"],
                "main_wallet": float(row["main_wallet"]),
                "bonus_wallet": float(row["bonus_wallet"]),
                "holdings": json.loads(row["holdings_json"]),
                "watchlist": json.loads(row["watchlist_json"]),
                "created_at": row["created_at"],
            }

    def save_user(self, user: Dict[str, Any]) -> None:
        email_key = user["email"].strip().lower()
        user["email"] = email_key
        if self.mode == "aws_dynamodb" and self.users_table is not None:
            try:
                self.users_table.put_item(Item=self._to_dynamo(user))
                return
            except Exception:
                pass

        with self._lock, sqlite3.connect(LOCAL_DB_PATH) as conn:
            conn.execute(
                """
                INSERT INTO users (email, username, password_hash, main_wallet, bonus_wallet, holdings_json, watchlist_json, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(email) DO UPDATE SET
                    username = excluded.username,
                    password_hash = excluded.password_hash,
                    main_wallet = excluded.main_wallet,
                    bonus_wallet = excluded.bonus_wallet,
                    holdings_json = excluded.holdings_json,
                    watchlist_json = excluded.watchlist_json
                """,
                (
                    email_key,
                    user["username"],
                    user["password_hash"],
                    float(user["main_wallet"]),
                    float(user["bonus_wallet"]),
                    json.dumps(user.get("holdings", {})),
                    json.dumps(user.get("watchlist", [])),
                    user["created_at"],
                ),
            )
            conn.commit()

    def add_order(self, order: Dict[str, Any]) -> None:
        if self.mode == "aws_dynamodb" and self.orders_table is not None:
            try:
                self.orders_table.put_item(Item=self._to_dynamo(order))
                return
            except Exception:
                pass

        with self._lock, sqlite3.connect(LOCAL_DB_PATH) as conn:
            conn.execute(
                """
                INSERT INTO orders (order_id, email, symbol, side, order_type, quantity, price, total_amount, wallet_used, realized_pnl, status, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    order["order_id"],
                    order["email"],
                    order["symbol"],
                    order["side"],
                    order["order_type"],
                    int(order["quantity"]),
                    float(order["price"]),
                    float(order["total_amount"]),
                    order["wallet_used"],
                    float(order.get("realized_pnl", 0.0)),
                    order["status"],
                    order["created_at"],
                ),
            )
            conn.commit()

    def get_orders(self, email: str, limit: int = 100) -> List[Dict[str, Any]]:
        email_key = email.strip().lower()
        if self.mode == "aws_dynamodb" and self.orders_table is not None:
            try:
                from boto3.dynamodb.conditions import Attr
                resp = self.orders_table.scan(FilterExpression=Attr("email").eq(email_key))
                items = [self._from_dynamo(i) for i in resp.get("Items", [])]
                items.sort(key=lambda x: x.get("created_at", ""), reverse=True)
                return items[:limit]
            except Exception:
                pass

        with self._lock, sqlite3.connect(LOCAL_DB_PATH) as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute(
                "SELECT * FROM orders WHERE email = ? ORDER BY created_at DESC LIMIT ?",
                (email_key, limit),
            ).fetchall()
            return [dict(r) for r in rows]

    def add_transaction(self, tx: Dict[str, Any]) -> None:
        if self.mode == "aws_dynamodb" and self.tx_table is not None:
            try:
                self.tx_table.put_item(Item=self._to_dynamo(tx))
                return
            except Exception:
                pass

        with self._lock, sqlite3.connect(LOCAL_DB_PATH) as conn:
            conn.execute(
                """
                INSERT INTO transactions (tx_id, email, tx_type, wallet, amount, description, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    tx["tx_id"],
                    tx["email"],
                    tx["tx_type"],
                    tx["wallet"],
                    float(tx["amount"]),
                    tx["description"],
                    tx["created_at"],
                ),
            )
            conn.commit()

    def get_transactions(self, email: str, limit: int = 100) -> List[Dict[str, Any]]:
        email_key = email.strip().lower()
        if self.mode == "aws_dynamodb" and self.tx_table is not None:
            try:
                from boto3.dynamodb.conditions import Attr
                resp = self.tx_table.scan(FilterExpression=Attr("email").eq(email_key))
                items = [self._from_dynamo(i) for i in resp.get("Items", [])]
                items.sort(key=lambda x: x.get("created_at", ""), reverse=True)
                return items[:limit]
            except Exception:
                pass

        with self._lock, sqlite3.connect(LOCAL_DB_PATH) as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute(
                "SELECT * FROM transactions WHERE email = ? ORDER BY created_at DESC LIMIT ?",
                (email_key, limit),
            ).fetchall()
            return [dict(r) for r in rows]


storage = CloudPersistence()


# ---------------------------------------------------------------------------
# Continuous Real-Time Market Data Fetching Unit
# ---------------------------------------------------------------------------
class RealTimeMarketEngine:
    """
    Continuous real-time market data unit.
    - Attempts live Yahoo Finance feed synchronization on startup and periodically.
    - Drives sub-2-second continuous tick updates with realistic intraday drift,
      bid/ask spread, high/low bounds, and broadcasts updates to connected SSE clients.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.stocks: Dict[str, Dict[str, Any]] = {}
        self.indices: Dict[str, Dict[str, Any]] = {
            "NIFTY 50": {"name": "NIFTY 50", "price": 24385.40, "prev_close": 24260.15, "change": 125.25, "change_pct": 0.52},
            "SENSEX": {"name": "SENSEX", "price": 80412.65, "prev_close": 80010.20, "change": 402.45, "change_pct": 0.50},
            "NASDAQ": {"name": "NASDAQ 100", "price": 21492.80, "prev_close": 21318.50, "change": 174.30, "change_pct": 0.82},
            "S&P 500": {"name": "S&P 500", "price": 6048.15, "prev_close": 6019.40, "change": 28.75, "change_pct": 0.48},
        }
        self.live_source = "REAL-TIME STREAM ENGINE"
        self.last_sync_ts = time.time()
        self._history_cache: Dict[str, Dict[str, Any]] = {}
        self._subscribers: List[queue.Queue] = []

        # Seed initial state
        rng = random.Random(2026)
        for item in STOCK_CATALOG:
            base = float(item["base"])
            prev_close = round(base * (1 + rng.uniform(-0.018, 0.018)), 2)
            open_px = round(prev_close * (1 + rng.uniform(-0.008, 0.008)), 2)
            high_px = round(max(base, open_px) * (1 + rng.uniform(0.002, 0.014)), 2)
            low_px = round(min(base, open_px) * (1 - rng.uniform(0.002, 0.014)), 2)
            change = round(base - prev_close, 2)
            change_pct = round((change / prev_close) * 100, 2) if prev_close else 0.0
            self.stocks[item["symbol"]] = {
                "symbol": item["symbol"],
                "name": item["name"],
                "sector": item["sector"],
                "exchange": item["exchange"],
                "price": base,
                "prev_close": prev_close,
                "open": open_px,
                "high": high_px,
                "low": low_px,
                "change": change,
                "change_pct": change_pct,
                "volume": rng.randint(1_200_000, 48_000_000),
                "market_cap": item["cap"],
                "pe": item["pe"],
                "vol": item["vol"],
                "week52_high": round(base * rng.uniform(1.12, 1.38), 2),
                "week52_low": round(base * rng.uniform(0.62, 0.85), 2),
                "bid": round(base * 0.9996, 2),
                "ask": round(base * 1.0004, 2),
                "direction": "up" if change >= 0 else "down",
            }

        self._started = False

    def start(self) -> None:
        if self._started:
            return
        self._started = True
        threading.Thread(target=self._tick_loop, daemon=True, name="stoker-rt-ticker").start()
        threading.Thread(target=self._external_sync_loop, daemon=True, name="stoker-yf-sync").start()

    def _external_sync_loop(self) -> None:
        """Periodically try pulling live prices from Yahoo Finance API when online."""
        while True:
            try:
                sample_syms = list(self.stocks.keys())[:25]
                url = "https://query1.finance.yahoo.com/v7/finance/quote"
                resp = requests.get(
                    url,
                    params={"symbols": ",".join(sample_syms)},
                    headers={"User-Agent": "Mozilla/5.0"},
                    timeout=3.5,
                )
                if resp.status_code == 200:
                    data = resp.json().get("quoteResponse", {}).get("result", [])
                    updated = 0
                    with self._lock:
                        for q in data:
                            sym = q.get("symbol")
                            px = q.get("regularMarketPrice")
                            prev = q.get("regularMarketPreviousClose")
                            if sym in self.stocks and isinstance(px, (int, float)) and px > 0:
                                st = self.stocks[sym]
                                st["price"] = round(float(px), 2)
                                if isinstance(prev, (int, float)) and prev > 0:
                                    st["prev_close"] = round(float(prev), 2)
                                st["high"] = round(float(q.get("regularMarketDayHigh") or max(st["high"], st["price"])), 2)
                                st["low"] = round(float(q.get("regularMarketDayLow") or min(st["low"], st["price"])), 2)
                                st["volume"] = int(q.get("regularMarketVolume") or st["volume"])
                                st["change"] = round(st["price"] - st["prev_close"], 2)
                                st["change_pct"] = round((st["change"] / st["prev_close"]) * 100, 2) if st["prev_close"] else 0.0
                                st["bid"] = round(st["price"] * 0.9996, 2)
                                st["ask"] = round(st["price"] * 1.0004, 2)
                                updated += 1
                    if updated > 0:
                        self.live_source = "LIVE YAHOO FINANCE + STREAM"
            except Exception:
                # Gracefully continue with continuous internal real-time simulation
                pass
            time.sleep(45)

    def _tick_loop(self) -> None:
        while True:
            time.sleep(1.6)
            tick_updates: Dict[str, Any] = {}
            with self._lock:
                # Update subset or all symbols cleanly with realistic micro-ticks
                for sym, st in self.stocks.items():
                    # ~65% of symbols tick each cycle for authentic market tape feel
                    if random.random() > 0.65:
                        continue
                    old_px = st["price"]
                    step_sigma = st["vol"] * 0.11
                    drift = (st["prev_close"] - old_px) * 0.002  # subtle mean reversion
                    delta_pct = drift / max(old_px, 1.0) + random.gauss(0, step_sigma)
                    new_px = max(0.50, round(old_px * (1 + delta_pct), 2))

                    st["price"] = new_px
                    st["high"] = max(st["high"], new_px)
                    st["low"] = min(st["low"], new_px)
                    st["change"] = round(new_px - st["prev_close"], 2)
                    st["change_pct"] = round((st["change"] / st["prev_close"]) * 100, 2) if st["prev_close"] else 0.0
                    st["volume"] += random.randint(450, 18500)
                    st["bid"] = round(new_px * 0.9996, 2)
                    st["ask"] = round(new_px * 1.0004, 2)
                    st["direction"] = "up" if new_px >= old_px else "down"

                    tick_updates[sym] = {
                        "price": st["price"],
                        "change": st["change"],
                        "change_pct": st["change_pct"],
                        "high": st["high"],
                        "low": st["low"],
                        "volume": st["volume"],
                        "bid": st["bid"],
                        "ask": st["ask"],
                        "direction": st["direction"],
                    }

                # Update indices slightly
                for idx_name, idx in self.indices.items():
                    old_idx = idx["price"]
                    new_idx = round(old_idx * (1 + random.gauss(0, 0.0006)), 2)
                    idx["price"] = new_idx
                    idx["change"] = round(new_idx - idx["prev_close"], 2)
                    idx["change_pct"] = round((idx["change"] / idx["prev_close"]) * 100, 2)

                self.last_sync_ts = time.time()
                payload = {
                    "ts": datetime.now(timezone.utc).isoformat(),
                    "source": self.live_source,
                    "indices": self.indices,
                    "ticks": tick_updates,
                }

            # Broadcast to SSE subscribers
            dead: List[queue.Queue] = []
            for q in list(self._subscribers):
                try:
                    q.put_nowait(payload)
                except queue.Full:
                    dead.append(q)
            if dead:
                with self._lock:
                    for q in dead:
                        if q in self._subscribers:
                            self._subscribers.remove(q)

    def subscribe(self) -> queue.Queue:
        q: queue.Queue = queue.Queue(maxsize=25)
        with self._lock:
            self._subscribers.append(q)
        return q

    def unsubscribe(self, q: queue.Queue) -> None:
        with self._lock:
            if q in self._subscribers:
                self._subscribers.remove(q)

    def get_snapshot(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "ts": datetime.now(timezone.utc).isoformat(),
                "source": self.live_source,
                "indices": dict(self.indices),
                "stocks": [dict(v) for v in self.stocks.values()],
            }

    def get_stock(self, symbol: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            st = self.stocks.get(symbol.upper())
            return dict(st) if st else None

    def get_history(self, symbol: str, duration: str) -> Dict[str, Any]:
        """
        Returns historical price series for 1W, 1M, 1Y, or 5Y.
        Attempts live Yahoo Finance chart fetch first; falls back to calibrated
        historical trajectory anchored precisely to the live price.
        """
        sym = symbol.upper()
        duration = duration.upper()
        if duration not in ("1W", "1M", "1Y", "5Y"):
            duration = "1M"

        stock = self.get_stock(sym)
        if not stock:
            return {"symbol": sym, "duration": duration, "points": [], "error": "Unknown symbol"}

        cache_key = f"{sym}:{duration}"
        now = time.time()
        cached = self._history_cache.get(cache_key)
        if cached and (now - cached["ts"] < 120):
            # Update final point to latest live price
            pts = list(cached["points"])
            if pts:
                last = dict(pts[-1])
                last["price"] = stock["price"]
                pts[-1] = last
            return self._summarize_history(sym, duration, pts, cached["source"])

        # Try Yahoo Finance chart endpoint
        yf_map = {
            "1W": ("5d", "1h"),
            "1M": ("1mo", "1d"),
            "1Y": ("1y", "1wk"),
            "5Y": ("5y", "1mo"),
        }
        rng_param, interval_param = yf_map[duration]
        try:
            url = f"https://query1.finance.yahoo.com/v8/finance/chart/{sym}"
            resp = requests.get(
                url,
                params={"range": rng_param, "interval": interval_param},
                headers={"User-Agent": "Mozilla/5.0"},
                timeout=2.5,
            )
            if resp.status_code == 200:
                chart = resp.json().get("chart", {}).get("result", [])
                if chart:
                    res = chart[0]
                    timestamps = res.get("timestamp") or []
                    closes = (res.get("indicators", {}).get("quote") or [{}])[0].get("close") or []
                    pts = []
                    for ts_val, c_val in zip(timestamps, closes):
                        if c_val is not None and isinstance(c_val, (int, float)):
                            dt = datetime.fromtimestamp(ts_val, tz=timezone.utc)
                            fmt = "%b %d %H:%M" if duration == "1W" else ("%b %d" if duration in ("1M", "1Y") else "%b %Y")
                            pts.append({"label": dt.strftime(fmt), "price": round(float(c_val), 2)})
                    if len(pts) >= 5:
                        pts[-1]["price"] = stock["price"]
                        self._history_cache[cache_key] = {"ts": now, "points": pts, "source": "Yahoo Finance"}
                        return self._summarize_history(sym, duration, pts, "Yahoo Finance")
        except Exception:
            pass

        # Deterministic, realistic market cycle trajectory anchored to current live price
        pts = self._generate_calibrated_history(sym, stock, duration)
        self._history_cache[cache_key] = {"ts": now, "points": pts, "source": "Stoker Market Engine"}
        return self._summarize_history(sym, duration, pts, "Stoker Market Engine")

    def _generate_calibrated_history(self, sym: str, stock: Dict[str, Any], duration: str) -> List[Dict[str, Any]]:
        current_price = stock["price"]
        vol = stock["vol"]
        seed_val = sum(ord(ch) * (i + 1) for i, ch in enumerate(sym)) + {"1W": 7, "1M": 30, "1Y": 365, "5Y": 1825}[duration]
        rng = random.Random(seed_val)

        cfg = {
            "1W": {"n": 35, "step_hours": 4.8, "step_vol": vol * 0.45, "trend": rng.uniform(-0.04, 0.06), "fmt": "%a %H:%M"},
            "1M": {"n": 30, "step_hours": 24, "step_vol": vol * 0.85, "trend": rng.uniform(-0.09, 0.14), "fmt": "%b %d"},
            "1Y": {"n": 52, "step_hours": 24 * 7, "step_vol": vol * 1.65, "trend": rng.uniform(-0.18, 0.42), "fmt": "%b %d"},
            "5Y": {"n": 60, "step_hours": 24 * 30, "step_vol": vol * 2.8, "trend": rng.uniform(-0.25, 1.35), "fmt": "%b %Y"},
        }[duration]

        n = cfg["n"]
        # Generate backward or forward then scale smoothly to hit current_price at index -1
        raw = [100.0]
        # Add realistic wave + shock cycles (growth & downfall segments)
        wave_freq = rng.uniform(1.8, 3.6)
        wave_phase = rng.uniform(0, math.pi * 2)
        for i in range(1, n):
            cycle = math.sin((i / n) * math.pi * wave_freq + wave_phase) * (cfg["step_vol"] * 0.45)
            shock = rng.gauss(cfg["trend"] / n, cfg["step_vol"])
            raw.append(max(5.0, raw[-1] * (1 + shock + cycle)))

        scale = current_price / raw[-1]
        now_dt = datetime.now(timezone.utc)
        pts: List[Dict[str, Any]] = []
        for i in range(n):
            dt = now_dt - timedelta(hours=cfg["step_hours"] * (n - 1 - i))
            px = round(raw[i] * scale, 2)
            pts.append({"label": dt.strftime(cfg["fmt"]), "price": px})
        pts[-1]["price"] = round(current_price, 2)
        return pts

    @staticmethod
    def _summarize_history(sym: str, duration: str, pts: List[Dict[str, Any]], source: str) -> Dict[str, Any]:
        prices = [p["price"] for p in pts]
        start_px = prices[0] if prices else 0.0
        end_px = prices[-1] if prices else 0.0
        diff = round(end_px - start_px, 2)
        pct = round((diff / start_px) * 100, 2) if start_px else 0.0
        return {
            "symbol": sym,
            "duration": duration,
            "source": source,
            "start_price": start_px,
            "end_price": end_px,
            "high": max(prices) if prices else 0.0,
            "low": min(prices) if prices else 0.0,
            "change": diff,
            "change_pct": pct,
            "trend": "growth" if diff >= 0 else "downfall",
            "points": pts,
        }


market = RealTimeMarketEngine()
market.start()


# ---------------------------------------------------------------------------
# Helper Functions for Auth & Portfolio Serialization
# ---------------------------------------------------------------------------
def build_user_payload(user: Dict[str, Any]) -> Dict[str, Any]:
    holdings_map: Dict[str, Dict[str, Any]] = user.get("holdings", {})
    enriched_holdings: List[Dict[str, Any]] = []
    invested_total = 0.0
    current_total = 0.0
    day_pnl_total = 0.0

    for sym, h in holdings_map.items():
        qty = int(h.get("quantity", 0))
        if qty <= 0:
            continue
        avg_price = float(h.get("avg_price", 0.0))
        st = market.get_stock(sym)
        ltp = float(st["price"]) if st else avg_price
        prev_close = float(st["prev_close"]) if st else ltp
        invested = round(qty * avg_price, 2)
        curr_val = round(qty * ltp, 2)
        pnl = round(curr_val - invested, 2)
        pnl_pct = round((pnl / invested) * 100, 2) if invested > 0 else 0.0
        day_pnl = round((ltp - prev_close) * qty, 2)

        invested_total += invested
        current_total += curr_val
        day_pnl_total += day_pnl

        enriched_holdings.append({
            "symbol": sym,
            "name": st["name"] if st else sym,
            "sector": st["sector"] if st else "Equity",
            "quantity": qty,
            "avg_price": round(avg_price, 2),
            "ltp": round(ltp, 2),
            "invested": invested,
            "current_value": curr_val,
            "pnl": pnl,
            "pnl_pct": pnl_pct,
            "day_pnl": day_pnl,
        })

    overall_pnl = round(current_total - invested_total, 2)
    overall_pnl_pct = round((overall_pnl / invested_total) * 100, 2) if invested_total > 0 else 0.0

    return {
        "username": user["username"],
        "email": user["email"],
        "main_wallet": round(float(user.get("main_wallet", 0.0)), 2),
        "bonus_wallet": round(float(user.get("bonus_wallet", 0.0)), 2),
        "total_funds": round(float(user.get("main_wallet", 0.0)) + float(user.get("bonus_wallet", 0.0)), 2),
        "invested_total": round(invested_total, 2),
        "current_total": round(current_total, 2),
        "overall_pnl": overall_pnl,
        "overall_pnl_pct": overall_pnl_pct,
        "day_pnl": round(day_pnl_total, 2),
        "holdings": enriched_holdings,
        "orders": storage.get_orders(user["email"], limit=80),
        "transactions": storage.get_transactions(user["email"], limit=80),
        "watchlist": user.get("watchlist", ["AAPL", "NVDA", "MSFT", "TSLA", "GOOGL", "AMZN", "META", "RELIANCE.NS"]),
    }


def require_auth_user() -> Optional[Dict[str, Any]]:
    email = session.get("user_email")
    if not email:
        return None
    return storage.get_user(email)


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------
@app.route("/")
def index() -> str:
    return render_template("index.html")


@app.route("/api/status", methods=["GET"])
def api_status() -> Response:
    return jsonify({
        "app": "Stoker-A cloud based Stock Trading application using flask and AWS",
        "storage_mode": storage.mode,
        "aws_region": storage.aws_region,
        "aws_note": storage.aws_error or f"Connected to AWS DynamoDB ({storage.aws_region})",
        "market_source": market.live_source,
        "stock_count": len(STOCK_CATALOG),
    })


@app.route("/api/signup", methods=["POST"])
def api_signup() -> Any:
    data = request.get_json(silent=True) or {}
    username = str(data.get("username", "")).strip()
    email = str(data.get("email", "")).strip().lower()
    password = str(data.get("password", ""))

    if len(username) < 2:
        return jsonify({"error": "Username must be at least 2 characters."}), 400
    if "@" not in email or "." not in email:
        return jsonify({"error": "Please enter a valid email address."}), 400
    if len(password) < 6:
        return jsonify({"error": "Password must be at least 6 characters."}), 400

    if storage.get_user(email):
        return jsonify({"error": "An account with this email already exists. Please log in."}), 409

    now_iso = datetime.now(timezone.utc).isoformat()
    new_user = {
        "email": email,
        "username": username,
        "password_hash": generate_password_hash(password),
        "main_wallet": 0.00,
        "bonus_wallet": SIGNUP_BONUS_USD,
        "holdings": {},
        "watchlist": ["AAPL", "NVDA", "MSFT", "TSLA", "GOOGL", "AMZN", "META", "RELIANCE.NS"],
        "created_at": now_iso,
    }
    storage.save_user(new_user)
    storage.add_transaction({
        "tx_id": f"TX-{uuid.uuid4().hex[:10].upper()}",
        "email": email,
        "tx_type": "SIGNUP_BONUS",
        "wallet": "BONUS",
        "amount": SIGNUP_BONUS_USD,
        "description": "Welcome $100.00 Signup Demo Bonus credited to Bonus Wallet",
        "created_at": now_iso,
    })

    session["user_email"] = email
    return jsonify({
        "message": "Account created! $100.00 demo bonus credited to your Bonus Wallet.",
        "user": build_user_payload(new_user),
    }), 201


@app.route("/api/login", methods=["POST"])
def api_login() -> Any:
    data = request.get_json(silent=True) or {}
    email = str(data.get("email", "")).strip().lower()
    password = str(data.get("password", ""))

    if not email or not password:
        return jsonify({"error": "Email and password are required."}), 400

    user = storage.get_user(email)
    if not user or not check_password_hash(user["password_hash"], password):
        return jsonify({"error": "Invalid email or password."}), 401

    session["user_email"] = email
    return jsonify({
        "message": f"Welcome back, {user['username']}!",
        "user": build_user_payload(user),
    })


@app.route("/api/logout", methods=["POST"])
def api_logout() -> Response:
    session.pop("user_email", None)
    return jsonify({"message": "Logged out successfully."})


@app.route("/api/me", methods=["GET"])
def api_me() -> Any:
    user = require_auth_user()
    if not user:
        return jsonify({"authenticated": False, "user": None})
    return jsonify({"authenticated": True, "user": build_user_payload(user)})


@app.route("/api/stocks", methods=["GET"])
def api_stocks() -> Response:
    query = str(request.args.get("q", "")).strip().lower()
    sector = str(request.args.get("sector", "")).strip().lower()
    snap = market.get_snapshot()
    stocks = snap["stocks"]
    if query:
        stocks = [
            s for s in stocks
            if query in s["symbol"].lower() or query in s["name"].lower() or query in s["sector"].lower()
        ]
    if sector and sector != "all":
        stocks = [s for s in stocks if sector in s["sector"].lower()]
    return jsonify({
        "ts": snap["ts"],
        "source": snap["source"],
        "indices": snap["indices"],
        "stocks": stocks,
    })


@app.route("/api/stock/<symbol>/history", methods=["GET"])
def api_stock_history(symbol: str) -> Response:
    duration = request.args.get("duration", "1M")
    return jsonify(market.get_history(symbol, duration))


@app.route("/api/stream", methods=["GET"])
def api_stream() -> Response:
    """Server-Sent Events endpoint for continuous real-time market tick streaming."""
    q = market.subscribe()

    def event_stream():
        try:
            # Send initial handshake immediately
            yield f"data: {json.dumps({'type': 'connected', 'ts': datetime.now(timezone.utc).isoformat()})}\n\n"
            while True:
                try:
                    payload = q.get(timeout=10)
                    yield f"data: {json.dumps({'type': 'tick', **payload})}\n\n"
                except queue.Empty:
                    yield f": heartbeat\n\n"
        finally:
            market.unsubscribe(q)

    return Response(
        stream_with_context(event_stream()),
        mimetype="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@app.route("/api/wallet/add", methods=["POST"])
def api_wallet_add() -> Any:
    user = require_auth_user()
    if not user:
        return jsonify({"error": "Authentication required."}), 401

    data = request.get_json(silent=True) or {}
    try:
        amount = round(float(data.get("amount", 0)), 2)
    except (TypeError, ValueError):
        return jsonify({"error": "Invalid deposit amount."}), 400

    method = str(data.get("method", "Instant Cloud Transfer")).strip() or "Instant Cloud Transfer"
    if amount <= 0 or amount > 1_000_000:
        return jsonify({"error": "Deposit amount must be between $0.01 and $1,000,000.00."}), 400

    user["main_wallet"] = round(float(user.get("main_wallet", 0.0)) + amount, 2)
    storage.save_user(user)
    storage.add_transaction({
        "tx_id": f"TX-{uuid.uuid4().hex[:10].upper()}",
        "email": user["email"],
        "tx_type": "DEPOSIT",
        "wallet": "MAIN",
        "amount": amount,
        "description": f"Added funds to Main Wallet via {method}",
        "created_at": datetime.now(timezone.utc).isoformat(),
    })

    return jsonify({
        "message": f"${amount:,.2f} added to Main Wallet!",
        "user": build_user_payload(user),
    })


@app.route("/api/watchlist", methods=["POST"])
def api_watchlist() -> Any:
    user = require_auth_user()
    if not user:
        return jsonify({"error": "Authentication required."}), 401

    data = request.get_json(silent=True) or {}
    symbol = str(data.get("symbol", "")).strip().upper()
    action = str(data.get("action", "toggle")).lower()
    if not market.get_stock(symbol):
        return jsonify({"error": "Stock symbol not found."}), 404

    wl: List[str] = list(user.get("watchlist", []))
    if action == "add" and symbol not in wl:
        wl.append(symbol)
    elif action == "remove" and symbol in wl:
        wl.remove(symbol)
    elif action == "toggle":
        if symbol in wl:
            wl.remove(symbol)
        else:
            wl.append(symbol)

    user["watchlist"] = wl
    storage.save_user(user)
    return jsonify({"watchlist": wl})


@app.route("/api/trade", methods=["POST"])
def api_trade() -> Any:
    user = require_auth_user()
    if not user:
        return jsonify({"error": "Please log in to place trades."}), 401

    data = request.get_json(silent=True) or {}
    symbol = str(data.get("symbol", "")).strip().upper()
    side = str(data.get("side", "")).strip().upper()
    order_type = str(data.get("order_type", "MARKET")).strip().upper()
    wallet_choice = str(data.get("wallet_source", "AUTO")).strip().upper()

    try:
        quantity = int(data.get("quantity", 0))
    except (TypeError, ValueError):
        return jsonify({"error": "Quantity must be a whole number."}), 400

    if side not in ("BUY", "SELL"):
        return jsonify({"error": "Order side must be BUY or SELL."}), 400
    if quantity <= 0 or quantity > 1_000_000:
        return jsonify({"error": "Quantity must be between 1 and 1,000,000 shares."}), 400

    stock = market.get_stock(symbol)
    if not stock:
        return jsonify({"error": f"Stock '{symbol}' not found."}), 404

    exec_price = float(stock["price"])
    total_amount = round(quantity * exec_price, 2)
    holdings: Dict[str, Dict[str, Any]] = dict(user.get("holdings", {}))
    now_iso = datetime.now(timezone.utc).isoformat()

    if side == "BUY":
        main_bal = float(user.get("main_wallet", 0.0))
        bonus_bal = float(user.get("bonus_wallet", 0.0))
        wallet_used_label = ""

        if wallet_choice == "MAIN":
            if main_bal < total_amount:
                return jsonify({"error": f"Insufficient Main Wallet balance (${main_bal:,.2f} available, ${total_amount:,.2f} required). Add money to Main Wallet or select Bonus/Auto."}), 400
            user["main_wallet"] = round(main_bal - total_amount, 2)
            wallet_used_label = "MAIN"
        elif wallet_choice == "BONUS":
            if bonus_bal < total_amount:
                return jsonify({"error": f"Insufficient Bonus Wallet balance (${bonus_bal:,.2f} available, ${total_amount:,.2f} required)."}), 400
            user["bonus_wallet"] = round(bonus_bal - total_amount, 2)
            wallet_used_label = "BONUS"
        else:
            # AUTO: Use Bonus Wallet first, then Main Wallet
            if (main_bal + bonus_bal) < total_amount:
                return jsonify({
                    "error": f"Insufficient combined balance (${main_bal + bonus_bal:,.2f} available, ${total_amount:,.2f} needed). Please add funds to Main Wallet."
                }), 400
            from_bonus = min(bonus_bal, total_amount)
            from_main = round(total_amount - from_bonus, 2)
            user["bonus_wallet"] = round(bonus_bal - from_bonus, 2)
            user["main_wallet"] = round(main_bal - from_main, 2)
            if from_bonus > 0 and from_main > 0:
                wallet_used_label = f"BONUS (${from_bonus:,.2f}) + MAIN (${from_main:,.2f})"
            elif from_bonus > 0:
                wallet_used_label = "BONUS"
            else:
                wallet_used_label = "MAIN"

        existing = holdings.get(symbol, {"quantity": 0, "avg_price": 0.0})
        old_qty = int(existing.get("quantity", 0))
        old_avg = float(existing.get("avg_price", 0.0))
        new_qty = old_qty + quantity
        new_avg = round(((old_qty * old_avg) + total_amount) / new_qty, 4)
        holdings[symbol] = {"quantity": new_qty, "avg_price": new_avg}
        user["holdings"] = holdings

        storage.save_user(user)
        order_id = f"ORD-{uuid.uuid4().hex[:8].upper()}"
        storage.add_order({
            "order_id": order_id,
            "email": user["email"],
            "symbol": symbol,
            "side": "BUY",
            "order_type": order_type,
            "quantity": quantity,
            "price": exec_price,
            "total_amount": total_amount,
            "wallet_used": wallet_used_label,
            "realized_pnl": 0.0,
            "status": "EXECUTED",
            "created_at": now_iso,
        })
        storage.add_transaction({
            "tx_id": f"TX-{uuid.uuid4().hex[:10].upper()}",
            "email": user["email"],
            "tx_type": "BUY_ORDER",
            "wallet": wallet_used_label,
            "amount": -total_amount,
            "description": f"Bought {quantity} {symbol} @ ${exec_price:,.2f} (Total ${total_amount:,.2f})",
            "created_at": now_iso,
        })

        return jsonify({
            "message": f"Bought {quantity} shares of {symbol} at ${exec_price:,.2f} (Total: ${total_amount:,.2f})",
            "order_id": order_id,
            "amount": total_amount,
            "user": build_user_payload(user),
        })

    # SELL
    existing = holdings.get(symbol)
    owned_qty = int(existing.get("quantity", 0)) if existing else 0
    if owned_qty < quantity:
        return jsonify({
            "error": f"Insufficient holdings: you own {owned_qty} shares of {symbol}, cannot sell {quantity}."
        }), 400

    avg_cost = float(existing.get("avg_price", exec_price))
    realized_pnl = round((exec_price - avg_cost) * quantity, 2)
    remaining_qty = owned_qty - quantity
    if remaining_qty == 0:
        holdings.pop(symbol, None)
    else:
        holdings[symbol] = {"quantity": remaining_qty, "avg_price": avg_cost}

    user["holdings"] = holdings
    user["main_wallet"] = round(float(user.get("main_wallet", 0.0)) + total_amount, 2)
    storage.save_user(user)

    order_id = f"ORD-{uuid.uuid4().hex[:8].upper()}"
    storage.add_order({
        "order_id": order_id,
        "email": user["email"],
        "symbol": symbol,
        "side": "SELL",
        "order_type": order_type,
        "quantity": quantity,
        "price": exec_price,
        "total_amount": total_amount,
        "wallet_used": "MAIN (Credited)",
        "realized_pnl": realized_pnl,
        "status": "EXECUTED",
        "created_at": now_iso,
    })
    storage.add_transaction({
        "tx_id": f"TX-{uuid.uuid4().hex[:10].upper()}",
        "email": user["email"],
        "tx_type": "SELL_PROCEEDS",
        "wallet": "MAIN",
        "amount": total_amount,
        "description": f"Sold {quantity} {symbol} @ ${exec_price:,.2f} — Received ${total_amount:,.2f} in Main Wallet",
        "created_at": now_iso,
    })

    return jsonify({
        "message": f"Sold {quantity} shares of {symbol} @ ${exec_price:,.2f}. Received ${total_amount:,.2f} in Main Wallet!",
        "order_id": order_id,
        "amount_received": total_amount,
        "realized_pnl": realized_pnl,
        "user": build_user_payload(user),
    })


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    app.run(host="0.0.0.0", port=port, debug=False, threaded=True)
