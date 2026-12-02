# MailGen API

A small Flask API for creating temporary email addresses and retrieving messages and OTPs through Telegram's `@fakemailbot`.

## Use the public API

The hosted service is available at:

```text
https://mailgen-65ww.onrender.com
```

Shared public API key:

```text
pdB8pTvpWIa2zKC1GAnWMWHuMN4P0-aX6cGCUycKUDk
```

Send the key in the `X-API-Key` header for all routes except `GET /health`. This key is intentionally shared: anyone can use it, and the service owner may change or disable it.

> **Privacy:** This hosted API uses a shared backend. Mailboxes and messages may be visible to other users of the service. Use it only for disposable development and testing. Do not use it for personal accounts, password resets, private messages, or sensitive information. Availability and request capacity are not guaranteed.

### Quick example: create an address

```python
import requests

BASE_URL = "https://mailgen-65ww.onrender.com"
API_KEY = "pdB8pTvpWIa2zKC1GAnWMWHuMN4P0-aX6cGCUycKUDk"

response = requests.post(
    f"{BASE_URL}/generate",
    headers={"X-API-Key": API_KEY},
    json={"username": "demo_user_42", "domain": "1"},
    timeout=60,
)
response.raise_for_status()
print(response.json())
```

`domain` can be `"1"` for `@hi2.in` or `"2"` for `@telegmail.com`. The API may return an error if the username is invalid, already taken, or the upstream bot is rate-limiting requests.

### Get an OTP

```python
response = requests.get(
    f"{BASE_URL}/otp",
    headers={"X-API-Key": API_KEY},
    params={"address": "demo_user_42@hi2.in", "sender": "example service"},
    timeout=90,
)
print(response.json())
```

The `sender` value is a text filter for the sender. `method` is optional: `1` tries the HTML method, `2` parses Telegram text, and `3` checks full/cached content. It defaults to `1`; with the default `on_failure=next`, the API tries the next method when needed.

## API reference

All routes return JSON. Protected routes require `X-API-Key`.

| Method and route | Auth | Purpose and parameters |
| --- | --- | --- |
| `GET /health` | No | Service and Telegram connection status. |
| `POST /generate` | Yes | Create an address. JSON body: `username`, `domain` (`"1"` or `"2"`). Optional: `on_taken` (`retry`, `error`, or `random`), `max_retry`, `format_gmail_if_taken` (boolean). |
| `GET /otp` | Yes | Find an OTP. Required query parameters: `address`, `sender`. Optional: `method` (`1`–`3`), `on_failure`. |
| `GET /mailboxes` | Yes | List addresses registered on the shared backend. |
| `GET /inbox` | Yes | Read recent messages. Optional `days` (default `7`). |
| `GET /mailbox` | Yes | Read messages for one address. Required `address`; optional `days` (default `30`). |
| `GET /poll` | Yes | Read recently observed messages. Optional `since` (ISO 8601 timestamp) and `address`. |
| `GET /sessions` | Yes | Session connection and worker status. |
| `GET /metrics` | Yes | Worker metrics. |
| `GET /queue` | Yes | Queue status. |

Example with `curl`:

```bash
curl -X POST "https://mailgen-65ww.onrender.com/generate" \
  -H "X-API-Key: pdB8pTvpWIa2zKC1GAnWMWHuMN4P0-aX6cGCUycKUDk" \
  -H "Content-Type: application/json" \
  -d '{"username":"demo_user_42","domain":"1"}'
```

Common errors include a missing or invalid API key (HTTP `401`), `MISSING_PARAMS`, `BAD_REQUEST`, `EMAIL_GENERATION_FAILED`, `EMAIL_TAKEN`, `RATE_LIMIT`, `OTP_NOT_FOUND`, `QUEUE_FULL`, and `TIMEOUT`. Error responses include an `error` field and may include a `message` with more detail.

## Run your own instance

Self-hosting requires a Telegram account and Telegram API credentials. Configure a private `config.json` in the project directory; **do not publish this file**. Example structure:

```json
{
  "sessions": [
    {
      "name": "primary",
      "enabled": true,
      "phone": "+10000000000",
      "api_id": 123456,
      "api_hash": "replace-with-your-api-hash"
    }
  ],
  "proxy": null,
  "api_key": "replace-with-a-private-key"
}
```

Replace the sample values with your own credentials. On first Telegram login, the server may ask for a verification code. Keep `config.json` and the generated `session/` files private. If `api_key` is omitted, the server generates one and saves it to `config.json`. You can also set `MAILGEN_API_KEY` in the environment to provide the API key.

Install Python 3.10 or newer and run:

```bash
python -m pip install -r requirements.txt
python host.py serve
```

The local server listens on `http://127.0.0.1:8765` by default. The included `Procfile` starts the service on the port supplied by the hosting platform. Keep Telegram credentials, session files, and API keys in private runtime configuration when deploying; a fresh or non-persistent host may require Telegram login again.

## Project files

- `host.py` — Flask API and Telegram session workers.
- `requirements.txt` — Python dependencies.
- `Procfile` — web service start command for compatible hosts.
- `stress_test.py` — optional load/stress-test client for an instance you control.

Use the stress test only against your own deployment, since it sends many requests to the upstream bot.
