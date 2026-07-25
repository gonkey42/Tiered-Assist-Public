from __future__ import annotations

from datetime import timedelta

DOMAIN = "tiered_assist"

CONF_DOWNSTREAM_AGENT_ID = "downstream_agent_id"
CONF_BROKER_BASE_URL = "broker_base_url"
CONF_BROKER_TOKEN = "broker_token"

DATA_KEYS = (
    CONF_DOWNSTREAM_AGENT_ID,
    CONF_BROKER_BASE_URL,
    CONF_BROKER_TOKEN,
)

WRAPPER_AGENT_ID = f"conversation.{DOMAIN}"

RESULT_RECEIPT_STORE_KEY = f"{DOMAIN}.result_receipts"
RESULT_RECEIPT_LIMIT = 100
RESULT_RECEIPT_MAX_AGE = timedelta(hours=24)
CALLBACK_MAX_BYTES = 16_384
