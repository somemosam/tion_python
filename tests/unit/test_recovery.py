import asyncio
from unittest.mock import AsyncMock, patch, Mock

import pytest
import pytest_asyncio
from tion_btle.tion import Tion, TionException, retry


@pytest.mark.asyncio
async def test_timeout_retry():
    attempt = AsyncMock(side_effect=[TimeoutError(), True])
    @retry(1)
    async def connect():
        return await attempt()

    assert await connect()
    assert attempt.await_count == 2


@pytest_asyncio.fixture
async def device():
    with patch("tion_btle.tion.BleakClient"):
        yield Tion("00:11:22:33:44:55")


@pytest.mark.asyncio
async def test_failed_connection_cleanup(device):
    device._connect = AsyncMock(side_effect=TimeoutError())
    device._disconnect = AsyncMock()
    with pytest.raises(TimeoutError):
        await device.get()
    assert device._Tion__connections_count == 0
    device._disconnect.assert_awaited_once()


@pytest.mark.asyncio
async def test_serialized_poll_and_nested_write(device, monkeypatch):
    active = 0

    async def exchange():
        nonlocal active
        active += 1
        assert active == 1
        await asyncio.sleep(0)
        active -= 1
        return bytearray()

    monkeypatch.setattr(Tion, "command_getStatus", b"status")
    device._connect = AsyncMock()
    device._disconnect = AsyncMock()
    device._try_write = AsyncMock()
    device._get_data_from_breezer = exchange
    device._generate_model_specific_json = Mock(return_value={})
    await asyncio.wait_for(asyncio.gather(device.get(), device.set({})), 1)


@pytest.mark.asyncio
async def test_partial_packets_do_not_extend_deadline(device):
    device._response_timeout = 0.02
    device._collect_message = Mock(return_value=False)
    async def feed():
        while True:
            device._delegation.handleNotification(1, bytearray([1]))
            await asyncio.sleep(0.005)
    producer = asyncio.create_task(feed())
    try:
        with pytest.raises(TionException):
            await asyncio.wait_for(device._get_data_from_breezer(), 0.25)
    finally:
        producer.cancel()
        await asyncio.gather(producer, return_exceptions=True)
