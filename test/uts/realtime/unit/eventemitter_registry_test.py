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
