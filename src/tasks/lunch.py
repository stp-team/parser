import asyncio
import json
import logging
import re
import time

from datetime import datetime, timedelta

from okc_py import OKC
from okc_py.config import Settings

from src.core.config import settings
from src.core.redis import get_redis


logger = logging.getLogger(__name__)

EMPLOYEE_IDS = (108447, 104458)

LUNCH_REQUEST_KEY = "okc:lunch:requests"
LUNCH_RESPONSE_PREFIX = "okc:lunch:response:"

LUNCH_RESPONSE_TTL = 90

DATE_FORMAT = "%d.%m.%Y %H:%M"


def convert_lunch_time(value: str) -> datetime:
    return (
        datetime.strptime(value, DATE_FORMAT)
        - timedelta(hours=1)
    )


async def get_employee_lunch(
    okc: OKC,
    employee_id: int,
) -> list[dict]:

    if employee_id not in EMPLOYEE_IDS:
        raise PermissionError("employee_not_allowed")

    response = await okc.api.lines.post(
        "/api/user-info/get-user-data",
        json={
            "employeeId": employee_id,
            "tz": 0,
        },
    )

    data = await response.json()

    if not isinstance(data, dict):
        raise ValueError("invalid_user_data")

    lunches = data.get("lunch")

    if not isinstance(lunches, list):
        raise ValueError("invalid_lunch_data")

    result = []

    for lunch in lunches:
        start = convert_lunch_time(
            lunch["LUNCH_S"]
        )

        end = convert_lunch_time(
            lunch["LUNCH_E"]
        )

        if end < start:
            raise ValueError("invalid_lunch_interval")

        result.append({
            "start": start.strftime(DATE_FORMAT),
            "end": end.strftime(DATE_FORMAT),
        })

    result.sort(
        key=lambda item: datetime.strptime(
            item["start"],
            DATE_FORMAT,
        )
    )

    return result


async def get_lunches() -> dict:

    okc = OKC(
        username=settings.OKC_USERNAME,
        password=settings.OKC_PASSWORD,
        settings=Settings(
            BASE_URL=settings.OKC_BASE_URL,
            REQUEST_TIMEOUT=10,
            MAX_RETRIES=0,
        ),
    )

    result = {}

    try:
        await okc.connect()

        for employee_id in EMPLOYEE_IDS:
            try:
                lunches = await get_employee_lunch(
                    okc,
                    employee_id,
                )

                result[str(employee_id)] = {
                    "status": "ok",
                    "lunch": lunches,
                }

            except Exception as exc:
                logger.warning(
                    "[Lunch] Ошибка получения обеда: %s",
                    type(exc).__name__,
                )

                result[str(employee_id)] = {
                    "status": "error",
                    "lunch": [],
                }

        return result

    finally:
        await okc.close()


async def run_lunch_worker():

    logger.info("[Lunch] Обработчик запущен")

    while True:
        try:
            redis = await get_redis()

            item = await redis.blpop(
                LUNCH_REQUEST_KEY,
                timeout=2,
            )

            if item is None:
                continue

            try:
                request = json.loads(item[1])

                request_id = request["request_id"]
                expires_at = float(request["expires_at"])

                if not re.fullmatch(
                    r"[a-f0-9]{32}",
                    request_id,
                ):
                    continue

                if time.time() >= expires_at:
                    continue

            except (
                ValueError,
                TypeError,
                KeyError,
            ):
                continue

            try:
                result = await asyncio.wait_for(
                    get_lunches(),
                    timeout=30,
                )

                payload = {
                    "status": "ok",
                    "employees": result,
                    "timezone": "Europe/Samara",
                }

            except Exception as exc:
                logger.warning(
                    "[Lunch] Ошибка запроса: %s",
                    type(exc).__name__,
                )

                payload = {
                    "status": "error",
                }

            await redis.set(
                f"{LUNCH_RESPONSE_PREFIX}{request_id}",
                json.dumps(
                    payload,
                    ensure_ascii=False,
                ),
                ex=LUNCH_RESPONSE_TTL,
            )

        except asyncio.CancelledError:
            raise

        except Exception as exc:
            logger.warning(
                "[Lunch] Ошибка обработчика: %s",
                type(exc).__name__,
            )

            await asyncio.sleep(5)