"""Register and verify the FraudAnalytics Debezium connector."""

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


CONNECTOR_NAME = "fraud-transactions-connector"
CONNECT_URL = "http://localhost:8083"
CONFIG_PATH = Path(__file__).with_name("debezium_connector.json")
PROJECT_ROOT = CONFIG_PATH.parents[2]
MAX_CHECKS = 12
CHECK_INTERVAL_SECONDS = 5


def load_dotenv_value(name: str) -> str | None:
    dotenv_path = PROJECT_ROOT / ".env"
    if not dotenv_path.exists():
        return os.environ.get(name)
    for raw_line in dotenv_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        if key.strip() == name:
            return value.strip().strip('"').strip("'")
    return os.environ.get(name)


def load_config() -> tuple[dict, str]:
    config = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
    password = load_dotenv_value("CDC_DB_PASSWORD") or load_dotenv_value("CDC_PASSWORD")
    if not password:
        raise RuntimeError("Variable de mot de passe CDC introuvable")
    config["config"]["database.password"] = password
    return config, password


def request_json(method: str, url: str, payload: dict | None = None) -> tuple[int, dict]:
    data = None if payload is None else json.dumps(payload).encode("utf-8")
    request = Request(
        url,
        data=data,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urlopen(request, timeout=120) as response:
            body = response.read().decode("utf-8")
            return response.status, json.loads(body) if body else {}
    except HTTPError as error:
        raise RuntimeError(f"Kafka Connect HTTP {error.code} sur {method} {url}") from error
    except URLError as error:
        raise RuntimeError(f"Kafka Connect indisponible sur {url}") from error


def verify_running(password: str) -> None:
    for _ in range(MAX_CHECKS):
        _, status = request_json(
            "GET", f"{CONNECT_URL}/connectors/{CONNECTOR_NAME}/status"
        )
        connector_state = status.get("connector", {}).get("state")
        tasks = status.get("tasks", [])
        task_states = [task.get("state") for task in tasks]
        if connector_state == "RUNNING" and task_states and all(
            state == "RUNNING" for state in task_states
        ):
            print(f"connector={CONNECTOR_NAME} state=RUNNING")
            print("tasks=" + ",".join(task_states))
            return
        if connector_state == "FAILED" or any(state == "FAILED" for state in task_states):
            trace = status.get("connector", {}).get("trace", "")
            for task in tasks:
                trace += task.get("trace", "")
            if password:
                trace = trace.replace(password, "<redacted>")
            raise RuntimeError(
                f"Connecteur en échec: connector={connector_state}, "
                f"tasks={task_states}, trace={trace[:1000]}"
            )
        time.sleep(CHECK_INTERVAL_SECONDS)
    raise RuntimeError("Connecteur non RUNNING après le nombre maximal de vérifications")


def main() -> None:
    config, password = load_config()
    status_code, _ = request_json(
        "PUT",
        f"{CONNECT_URL}/connectors/{CONNECTOR_NAME}/config",
        config["config"],
    )
    if status_code not in (200, 201):
        raise RuntimeError(f"Enregistrement HTTP inattendu: {status_code}")
    print(f"connector={CONNECTOR_NAME} registration_http={status_code}")
    verify_running(password)


if __name__ == "__main__":
    main()
