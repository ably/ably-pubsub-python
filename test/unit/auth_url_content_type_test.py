import pytest

from ably.pubsub.util.exceptions import AblyException
from test.uts.helpers.client import rest_client
from test.uts.helpers.mock_http import MockHttpClient


async def test_auth_url_unacceptable_content_type_message_is_a_string():
    def on_request(request):
        request.respond_with(200, '<html></html>', {'content-type': 'text/html'})

    mock_http = MockHttpClient(
        on_connection_attempt=lambda conn: conn.respond_with_success(),
        on_request=on_request,
    )
    client = rest_client(mock_http, auth_url='https://auth.example.com/token')

    with pytest.raises(AblyException) as excinfo:
        await client.auth.request_token()

    assert excinfo.value.status_code == 401
    assert excinfo.value.code == 40170
    assert excinfo.value.message == (
        'auth_url responded with unacceptable content-type text/html, '
        'should be either text/plain, application/jwt or application/json'
    )
