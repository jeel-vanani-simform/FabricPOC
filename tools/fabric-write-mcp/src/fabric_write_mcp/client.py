"""Thin Fabric REST API client with structured errors and LRO polling."""

from __future__ import annotations

import time
from typing import Any, Optional

import httpx

from . import auth

BASE_URL = "https://api.fabric.microsoft.com/v1"
OPERATIONS_PATH = "/operations"


class FabricApiError(RuntimeError):
    """Raised when a Fabric API call returns a 4xx/5xx response."""

    def __init__(self, status_code: int, error_code: Optional[str], message: str, raw_body: Any):
        self.status_code = status_code
        self.error_code = error_code
        self.message = message
        self.raw_body = raw_body
        super().__init__(f"Fabric API error {status_code} ({error_code}): {message}")


class FabricOperationFailedError(RuntimeError):
    """Raised when a Fabric long-running operation completes with status 'Failed'."""

    def __init__(self, error_code: Optional[str], message: str, raw_body: Any):
        self.error_code = error_code
        self.message = message
        self.raw_body = raw_body
        super().__init__(f"Fabric operation failed ({error_code}): {message}")


class FabricLroTimeoutError(RuntimeError):
    """Raised when client-side polling gives up before the operation reaches a terminal state."""

    def __init__(self, operation_url: str, elapsed_seconds: float):
        self.operation_url = operation_url
        self.elapsed_seconds = elapsed_seconds
        super().__init__(
            f"Fabric operation still running after {elapsed_seconds:.0f}s - it may "
            f"complete on its own. Check status with fabric_write_get_operation_status"
            f"('{operation_url}')."
        )


def _parse_error_body(body: Any) -> tuple[Optional[str], str]:
    if isinstance(body, dict):
        # Some Fabric endpoints nest under "error", others put fields at top level.
        err = body.get("error", body)
        if isinstance(err, dict):
            code = err.get("errorCode") or err.get("code")
            message = err.get("message") or str(body)
            more = err.get("moreDetails")
            if more:
                message = f"{message} | moreDetails: {more}"
            return code, message
    return None, str(body)


class FabricClient:
    def __init__(self, resource: str = auth.DEFAULT_RESOURCE):
        self._resource = resource
        self._http = httpx.Client(base_url=BASE_URL, timeout=30.0)

    def close(self) -> None:
        self._http.close()

    def _headers(self) -> dict:
        token = auth.get_fabric_token(self._resource)
        return {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}

    def _raise_for_status(self, resp: httpx.Response) -> None:
        if resp.is_success:
            return
        try:
            body = resp.json()
        except ValueError:
            body = resp.text
        code, message = _parse_error_body(body)
        raise FabricApiError(resp.status_code, code, message, body)

    def get(self, path: str, params: Optional[dict] = None) -> httpx.Response:
        resp = self._http.get(path, headers=self._headers(), params=params)
        self._raise_for_status(resp)
        return resp

    def get_absolute(self, url: str) -> httpx.Response:
        resp = self._http.get(url, headers=self._headers())
        self._raise_for_status(resp)
        return resp

    def patch(self, path: str, json_body: dict) -> httpx.Response:
        resp = self._http.patch(path, headers=self._headers(), json=json_body)
        self._raise_for_status(resp)
        return resp

    def post(self, path: str, json_body: dict, params: Optional[dict] = None) -> httpx.Response:
        resp = self._http.post(path, headers=self._headers(), json=json_body, params=params)
        self._raise_for_status(resp)
        return resp

    def delete(self, path: str) -> httpx.Response:
        resp = self._http.delete(path, headers=self._headers())
        self._raise_for_status(resp)
        return resp

    def get_operation_status(self, operation_url_or_id: str) -> dict:
        if operation_url_or_id.startswith("http"):
            resp = self.get_absolute(operation_url_or_id)
        else:
            resp = self.get(f"{OPERATIONS_PATH}/{operation_url_or_id}")
        return resp.json()

    def poll_lro(
        self,
        response: httpx.Response,
        poll_interval: float = 3.0,
        timeout_seconds: float = 300.0,
    ) -> dict:
        """Handle Fabric's synchronous-200 / async-202+Location LRO pattern."""
        if response.status_code == 200:
            return response.json()

        if response.status_code != 202:
            # Shouldn't happen given _raise_for_status already ran, but fail loud
            # rather than silently returning nothing.
            raise FabricApiError(
                response.status_code, None, "Unexpected status for an LRO-eligible call", response.text
            )

        location = response.headers.get("Location")
        if not location:
            raise FabricApiError(
                response.status_code, None, "202 response missing Location header", response.text
            )

        start = time.monotonic()
        while True:
            op_resp = self.get_absolute(location)
            body = op_resp.json()
            status = body.get("status")

            if status == "Succeeded":
                return body

            if status == "Failed":
                error = body.get("error", {})
                code, message = _parse_error_body({"error": error}) if error else (None, "Operation failed with no error details")
                raise FabricOperationFailedError(code, message, body)

            elapsed = time.monotonic() - start
            if elapsed > timeout_seconds:
                raise FabricLroTimeoutError(location, elapsed)

            retry_after = op_resp.headers.get("Retry-After")
            sleep_for = float(retry_after) if retry_after else poll_interval
            time.sleep(sleep_for)
