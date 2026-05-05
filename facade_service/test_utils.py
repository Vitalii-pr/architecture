import asyncio
from unittest.mock import MagicMock, patch

import pytest
from kubernetes.client import (
    V1Endpoints,
    V1EndpointSubset,
    V1EndpointAddress,
    CoreV1EndpointPort,
)

import utils


def make_endpoints(addresses: list[str], port: int) -> V1Endpoints:
    return V1Endpoints(
        subsets=[
            V1EndpointSubset(
                addresses=[V1EndpointAddress(ip=a) for a in addresses],
                ports=[CoreV1EndpointPort(port=port, name="http", protocol="TCP")],
            )
        ]
    )


@pytest.fixture(autouse=True)
def reset_cache():
    utils._endpoints_cache.clear()
    yield
    utils._endpoints_cache.clear()


def test_discover_parses_addresses_and_ports():
    api = MagicMock()
    api.read_namespaced_endpoints.return_value = make_endpoints(
        ["10.0.0.1", "10.0.0.2"], 8080
    )
    with patch.object(utils, "_get_api", return_value=api):
        urls = asyncio.run(utils.discover("logging-service"))
    assert urls == [
        "http://10.0.0.1:8080",
        "http://10.0.0.2:8080",
    ]
    api.read_namespaced_endpoints.assert_called_once_with(
        "logging-service", "counter-system"
    )


def test_discover_returns_cached_within_ttl():
    api = MagicMock()
    api.read_namespaced_endpoints.return_value = make_endpoints(["10.0.0.1"], 8080)
    with patch.object(utils, "_get_api", return_value=api):
        first = asyncio.run(utils.discover("logging-service"))
        second = asyncio.run(utils.discover("logging-service"))
    assert first == second == ["http://10.0.0.1:8080"]
    assert api.read_namespaced_endpoints.call_count == 1


def test_discover_empty_when_no_subsets():
    api = MagicMock()
    api.read_namespaced_endpoints.return_value = V1Endpoints(subsets=None)
    with patch.object(utils, "_get_api", return_value=api):
        urls = asyncio.run(utils.discover("logging-service"))
    assert urls == []
