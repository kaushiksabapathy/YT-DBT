import requests
import time
import random

from datetime import datetime, timezone
from email.utils import parsedate_to_datetime


class YouTubeAPIClient:

    BASE_URL = "https://www.googleapis.com/youtube/v3"

    RETRYABLE_STATUS = {408, 429, 500, 502, 503, 504}

    RETRYABLE_REASONS = {
        "rateLimitExceeded",
        "userRateLimitExceeded"
    }

    def __init__(self, api_key, max_retries=3):
        self.api_key = api_key
        self.max_retries = max_retries
        self.session = requests.Session()

    def retry_delay(self, response, attempt):

        if response is not None:
            retry_after = response.headers.get("Retry-After")

            if retry_after:
                try:
                    return max(0, float(retry_after))
                except ValueError:
                    try:
                        retry_time = parsedate_to_datetime(
                            retry_after
                        )
                        return max(
                            0,
                            (retry_time -
                             datetime.now(timezone.utc)
                            ).total_seconds()
                        )
                    except (ValueError, TypeError):
                        pass

        return min(60, 2 ** attempt) + random.uniform(0, 1)

    def get(self, endpoint, params):

        params = {
            **params,
            "key": self.api_key
        }

        for attempt in range(self.max_retries + 1):

            response = None

            try:
                response = self.session.get(
                    f"{self.BASE_URL}/{endpoint}",
                    params=params,
                    timeout=(10, 60)
                )

            except (
                requests.exceptions.Timeout,
                requests.exceptions.ConnectionError
            ):
                retryable = True
                status = "Connection failure"

            else:
                status = response.status_code

                if status == 200:
                    return response.json()

                try:
                    errors = response.json().get(
                        "error", {}
                    ).get("errors", [])

                    reasons = {
                        error.get("reason")
                        for error in errors
                    }

                except ValueError:
                    reasons = set()

                if reasons.intersection({
                    "quotaExceeded",
                    "dailyLimitExceeded"
                }):
                    raise RuntimeError(
                        "YouTube API quota exhausted"
                    )

                retryable = (
                    status in self.RETRYABLE_STATUS
                    or bool(
                        reasons.intersection(
                            self.RETRYABLE_REASONS
                        )
                    )
                )

            if not retryable:
                raise RuntimeError(
                    f"API {endpoint} failed: {status}"
                )

            if attempt == self.max_retries:
                raise RuntimeError(
                    f"API {endpoint}: retries exhausted"
                )

            delay = self.retry_delay(response, attempt)

            print(
                f"Retry {attempt + 1}/{self.max_retries} "
                f"for {endpoint}, status={status}, "
                f"waiting {delay:.1f}s"
            )

            time.sleep(delay)

    def paginate(self, endpoint, params):

        params = params.copy()

        while True:

            data = self.get(endpoint, params)

            yield from data.get("items", [])

            next_token = data.get("nextPageToken")

            if not next_token:
                break

            params["pageToken"] = next_token

    def close(self):
        self.session.close()