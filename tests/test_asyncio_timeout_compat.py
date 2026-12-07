import asyncio
import sys

import pytest

import aitos  # noqa: F401


@pytest.mark.asyncio
@pytest.mark.skipif(
    sys.version_info >= (3, 11),
    reason="the compatibility timeout shim is only installed on Python 3.10",
)
async def test_python310_timeout_compat_exposes_expired_state():
    timeout = asyncio.timeout(0.01)
    assert timeout.expired() is False

    with pytest.raises(TimeoutError):
        async with timeout:
            await asyncio.sleep(0.05)

    assert timeout.expired() is True
