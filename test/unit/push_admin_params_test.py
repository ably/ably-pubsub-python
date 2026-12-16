import pytest

from test.uts.helpers.client import rest_client
from test.uts.helpers.mock_http import MockHttpClient


def capturing_client(captured_requests, status, body=None):
    def on_request(request):
        captured_requests.append(request)
        request.respond_with(status, body)

    return rest_client(MockHttpClient(
        on_connection_attempt=lambda conn: conn.respond_with_success(),
        on_request=on_request,
    ))


@pytest.mark.parametrize('resource, method, status, body', [
    ('device_registrations', 'list', 200, []),
    ('device_registrations', 'remove_where', 204, None),
    ('channel_subscriptions', 'list', 200, []),
    ('channel_subscriptions', 'list_channels', 200, []),
    ('channel_subscriptions', 'remove_where', 204, None),
])
async def test_push_admin_snake_case_filters_are_sent_as_camel_case(resource, method, status, body):
    captured_requests = []
    client = capturing_client(captured_requests, status, body)

    await getattr(getattr(client.push.admin, resource), method)(client_id='client-abc', device_id='device-001')

    assert dict(captured_requests[0].url.query_params) == {'clientId': 'client-abc', 'deviceId': 'device-001'}


@pytest.mark.parametrize('resource, method', [
    ('device_registrations', 'list'),
    ('channel_subscriptions', 'list'),
    ('channel_subscriptions', 'list_channels'),
])
async def test_push_admin_list_passes_large_limit_and_omits_none(resource, method):
    captured_requests = []
    client = capturing_client(captured_requests, 200, [])

    await getattr(getattr(client.push.admin, resource), method)(limit=5000, client_id=None)

    assert dict(captured_requests[0].url.query_params) == {'limit': '5000'}


async def test_device_registrations_remove_where_keeps_none_filter():
    captured_requests = []
    client = capturing_client(captured_requests, 204)

    await client.push.admin.device_registrations.remove_where(client_id=None)

    # Dropping the filter would turn this into an unfiltered DELETE
    assert dict(captured_requests[0].url.query_params) == {'clientId': 'None'}
