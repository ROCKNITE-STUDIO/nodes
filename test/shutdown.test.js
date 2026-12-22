'use strict';
const assert = require('node:assert/strict');
const { test } = require('node:test');
const { statusFor, countdown, duration } = require('../src/shutdown');
const { newLobbyManager } = require('../src/lobby');

test('distinguish the job of this unit from other queued jobs', async () => {
    const execute = async () => ({stdout:'  44 one.service stop running\n 45 two.service restart running\n'});
    assert.equal(await statusFor('SIGTERM','two.service',execute),'restarting');
    assert.equal(await statusFor('SIGTERM','one.service',execute),'stopping');
    assert.equal(await statusFor('SIGINT','two.service',execute),'stopping');
    assert.equal(await statusFor('SIGTERM','missing.service',execute),'stopping');
    assert.equal(await statusFor('SIGTERM',undefined,execute),'stopping');
    assert.equal(duration(undefined),10);
    assert.equal(duration('0'),0);
    assert.equal(duration('121'),10);
    assert.equal(duration('12'),12);
});

test('one node_status per second across private, public and host-routed rooms', async () => {
    const m = newLobbyManager({maxPlayers:8});
    const messages = [[],[],[],[]];
    const sink = i => text => messages[i].push(JSON.parse(text));
    const id = m.createPublic('game','crack','h','Host',sink(0),8).outcome.lobby_id;
    m.configure(id,'h','host','Test');
    m.joinSpecific(id,'game','a','A',sink(1));
    m.joinSpecific(id,'game','b','B',sink(2));
    m.createPrivate('game','crack','c','C',sink(3),8);
    await countdown(m,'one','restarting',2);
    for (const list of messages) {
        assert.deepEqual(list,[2,1].map(seconds_remaining=>({
            v:1,op:'node_status',payload:{node_id:'one',status:'restarting',seconds_remaining},
        })));
    }
});
