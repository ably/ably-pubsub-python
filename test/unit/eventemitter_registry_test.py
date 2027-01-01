import asyncio

import pytest

from ably.pubsub.util.eventemitter import EventEmitter


def test_off_named_event_keeps_other_event_registration():
    emitter = EventEmitter()
    received = []

    def listener(value):
        received.append(value)

    emitter.on('alpha', listener)
    emitter.on('beta', listener)
    emitter.off('alpha', listener)

    emitter._emit('alpha', 'a')
    emitter._emit('beta', 'b')

    assert received == ['b']


def test_off_second_event_keeps_first_event_registration():
    emitter = EventEmitter()
    received = []

    def listener(value):
        received.append(value)

    emitter.once('alpha', listener)
    emitter.on('beta', listener)
    emitter.off('beta', listener)

    emitter._emit('alpha', 'a')
    emitter._emit('beta', 'b')

    assert received == ['a']


def test_off_can_be_repeated_after_reregistering():
    emitter = EventEmitter()
    received = []

    def listener(value):
        received.append(value)

    emitter.on('alpha', listener)
    emitter.off('alpha', listener)
    emitter.on('alpha', listener)
    emitter.off('alpha', listener)

    emitter._emit('alpha', 'a')

    assert received == []


def test_off_removes_every_registration_of_the_same_event_and_listener():
    emitter = EventEmitter()
    received = []

    def listener(value):
        received.append(value)

    emitter.on('alpha', listener)
    emitter.on('alpha', listener)
    emitter.off('alpha', listener)

    emitter._emit('alpha', 'a')

    assert received == []


def test_off_after_once_has_fired_does_not_raise():
    emitter = EventEmitter()
    received = []

    def listener(value):
        received.append(value)

    emitter.once('alpha', listener)
    emitter._emit('alpha', 'a')
    emitter.off('alpha', listener)

    assert received == ['a']


def test_catch_all_listener_is_separate_from_event_named_all():
    emitter = EventEmitter()
    named = []
    catch_all = []

    def named_listener(value):
        named.append(value)

    def catch_all_listener(*args):
        catch_all.append(args)

    emitter.on('all', named_listener)
    emitter.on(catch_all_listener)
    emitter.off('all', named_listener)

    emitter._emit('all', 'x')

    assert named == []
    assert catch_all == [('x',)]


def test_off_catch_all_listener_and_off_without_arguments():
    emitter = EventEmitter()
    received = []

    def listener(*args):
        received.append(args)

    emitter.on(listener)
    emitter.off(listener)
    emitter._emit('alpha', 'a')
    assert received == []

    emitter.on(listener)
    emitter.on('alpha', listener)
    emitter.off()
    emitter._emit('alpha', 'a')
    assert received == []

    emitter.on('alpha', listener)
    emitter._emit('alpha', 'a')
    assert received == [('a',), ]


def test_once_does_not_leak_registry_entries():
    emitter = EventEmitter()
    received = []

    def listener(value):
        received.append(value)

    for _ in range(1000):
        emitter.once('alpha', listener)
        emitter._emit('alpha', 1)

    assert len(received) == 1000
    registry = emitter._EventEmitter__wrapped_listeners
    assert sum(len(v) for v in registry.values()) == 0
    assert len(registry) == 0


def test_once_all_events_does_not_leak_registry_entries():
    emitter = EventEmitter()

    def listener(*args):
        pass

    for _ in range(10):
        emitter.once(listener)
        emitter._emit('alpha', 1)

    assert len(emitter._EventEmitter__wrapped_listeners) == 0


def test_off_listener_without_event_removes_named_registrations():
    emitter = EventEmitter()
    received = []

    def listener(value):
        received.append(value)

    emitter.on('alpha', listener)
    emitter.on('beta', listener)
    emitter.on(listener)
    emitter.off(listener)

    emitter._emit('alpha', 'a')
    emitter._emit('beta', 'b')

    assert received == []
    assert len(emitter._EventEmitter__wrapped_listeners) == 0


def test_off_listener_without_event_keeps_other_listeners():
    emitter = EventEmitter()
    received = []

    def listener(value):
        received.append(('l', value))

    def other(value):
        received.append(('o', value))

    emitter.on('alpha', listener)
    emitter.on('alpha', other)
    emitter.off(listener)
    emitter._emit('alpha', 1)

    assert received == [('o', 1)]


@pytest.mark.asyncio
async def test_once_async_listener_runs_once_for_emits_in_same_tick():
    emitter = EventEmitter()
    calls = []

    async def listener(value):
        calls.append(value)

    emitter.once('x', listener)
    emitter._emit('x', 1)
    emitter._emit('x', 2)
    await asyncio.sleep(0.01)

    assert calls == [1]
    assert len(emitter._EventEmitter__wrapped_listeners) == 0


def test_once_listener_runs_once_when_reemitted_reentrantly():
    emitter = EventEmitter()
    calls = []
    state = {'nested': False}

    def reemit(value):
        if not state['nested']:
            state['nested'] = True
            emitter._emit('x', 'nested')

    def listener(value):
        calls.append(value)

    emitter.on('x', reemit)
    emitter.once('x', listener)
    emitter._emit('x', 'outer')

    assert calls == ['nested']


def _removed_during_emit(remove):
    emitter = EventEmitter()
    calls = []

    def second(value):
        calls.append(value)

    emitter.on('x', lambda value: remove(emitter, second))
    emitter.once('x', second)
    emitter._emit('x', 1)
    emitter._emit('x', 2)
    return calls


def test_once_removed_by_off_event_listener_during_emit_does_not_fire():
    assert _removed_during_emit(lambda e, b: e.off('x', b)) == []


def test_once_removed_by_off_listener_during_emit_does_not_fire():
    assert _removed_during_emit(lambda e, b: e.off(b)) == []


def test_once_removed_by_off_all_during_emit_does_not_fire():
    assert _removed_during_emit(lambda e, b: e.off()) == []


def test_once_catch_all_removed_during_emit_does_not_fire():
    emitter = EventEmitter()
    calls = []

    def second(*args):
        calls.append(args)

    emitter.on('x', lambda value: emitter.off(second))
    emitter.once(second)
    emitter._emit('x', 1)
    assert calls == []
