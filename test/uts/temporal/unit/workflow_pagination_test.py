"""Derived from uts/temporal/unit/workflow_pagination.md in ably/specification.

Spec points: TMPA5, TMPC4f, TMPG2a, TMPG2b, TMPG2c, TMPG2d, TMPG4a, TMPG4b

The paginated result's methods take their snake_case names: ``has_next()``, ``is_last()``, and the
``status_code``, ``error_code``, ``error_message`` and ``headers`` attributes.
"""

from ably.pubsub.server.temporal.workflow import TemporalAblyHttpClient
from test.uts.temporal.helpers.workflow_harness import capture_error, run_workflow


def paged_responder(input):
    if input.get('params') == {'page': '2'}:
        return {'items': [{'id': 'item-2'}], 'links': {'first': {'page': '1'}, 'current': {'page': '2'}}}
    return {'items': [{'id': 'item-1'}],
            'links': {'first': {'page': '1'}, 'current': {'page': '1'}, 'next': {'page': '2'}}}


def no_links_responder(input):
    return {'items': [{'id': 'only'}], 'links': {}}


# UTS: temporal/unit/TMPG2c/next-page-0
async def test_tmpg2c_next_page(temporal_client):
    async def body():
        first = await TemporalAblyHttpClient().channels.get('chat').history({'limit': 1})
        before = {'items': first.items, 'has_next': first.has_next(), 'is_last': first.is_last()}
        second = await first.next()
        after = {'items': second.items, 'has_next': second.has_next(), 'is_last': second.is_last()}
        third = await second.next()
        return {'before': before, 'after': after, 'third': third}

    run = await run_workflow(temporal_client, body, {'ably.channel.history': paged_responder})

    assert run.result['before'] == {'items': [{'id': 'item-1'}], 'has_next': True, 'is_last': False}
    assert run.result['after'] == {'items': [{'id': 'item-2'}], 'has_next': False, 'is_last': True}
    assert run.result['third'] is None
    assert len(run.calls) == 2
    assert run.calls[0].input == {'channel': 'chat', 'params': {'limit': 1}}
    assert run.calls[1].input == {'channel': 'chat', 'params': {'page': '2'}}
    assert [activity.summary for activity in run.scheduled] == ['history chat', 'history chat (next page)']


# UTS: temporal/unit/TMPG2c/related-page-input-1
async def test_tmpg2c_related_page_input(temporal_client):
    async def body():
        page = await TemporalAblyHttpClient().channels.get('chat').get_message_versions('serial-1')
        await page.next()
        devices = await TemporalAblyHttpClient().push.admin.device_registrations.list({'clientId': 'c'})
        await devices.next()

    run = await run_workflow(temporal_client, body, {
        'ably.channel.getMessageVersions': paged_responder,
        'ably.push.admin.deviceRegistrations.list': paged_responder,
    })

    assert run.failure is None
    assert run.calls[1].input == {'channel': 'chat', 'serialOrMessage': 'serial-1', 'params': {'page': '2'}}
    assert run.calls[3].input == {'params': {'page': '2'}}
    assert run.scheduled[3].summary == 'push.admin.deviceRegistrations.list (next page)'


# UTS: temporal/unit/TMPG2d/first-current-0
async def test_tmpg2d_first_current(temporal_client):
    async def body():
        presence = TemporalAblyHttpClient().channels.get('chat').presence
        page = await presence.get()
        await page.first()
        await page.current()
        bare = await TemporalAblyHttpClient().channels.get('nolinks').presence.get()
        return [await capture_error(bare.first), await capture_error(bare.current)]

    run = await run_workflow(temporal_client, body, {
        'ably.channel.presence.get':
            lambda input: no_links_responder(input) if input['channel'] == 'nolinks' else paged_responder(input),
    })

    assert len(run.calls) == 4
    assert run.calls[1].input['params'] == {'page': '1'}
    assert run.calls[2].input['params'] == {'page': '1'}
    assert run.scheduled[1].summary == 'presence.get chat (first page)'
    assert run.scheduled[2].summary == 'presence.get chat (current page)'
    for error in run.result:
        assert error['is_application_failure'] is True
        assert error['type'] == 'AblyError'
        assert error['details']['code'] == 40400
        assert error['details']['statusCode'] == 404


# UTS: temporal/unit/TMPG4b/request-next-page-0
async def test_tmpg4b_request_next_page(temporal_client):
    def request_responder(input):
        if input.get('params') == {'page': '2'}:
            return {'items': [{'n': 2}], 'links': {}, 'statusCode': 200, 'success': True}
        return {'items': [{'n': 1}], 'links': {'next': {'page': '2'}}, 'statusCode': 201, 'success': True,
                'headers': {'link': '<./x?page=2>; rel="next"'}}

    async def body():
        first = await TemporalAblyHttpClient().request(
            'post', '/things', 3, {'q': '1'}, {'a': 1}, {'X-Custom': 'y'})
        second = await first.next()
        return {'status_code': second.status_code, 'items': second.items, 'error_code': second.error_code,
                'error_message': second.error_message, 'headers': second.headers}

    run = await run_workflow(temporal_client, body, {'ably.request': request_responder})

    assert run.calls[1].input == {
        'method': 'get', 'path': '/things', 'version': 3, 'params': {'page': '2'}, 'headers': {'X-Custom': 'y'},
    }
    assert run.result == {'status_code': 200, 'items': [{'n': 2}], 'error_code': None, 'error_message': None,
                          'headers': {}}
    assert run.scheduled[1].summary == 'request POST /things (next page)'
