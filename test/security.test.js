'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { newLobbyManager } = require('../src/lobby');
test('code and public ID must not bypass class restrictions', () => {
    const m = newLobbyManager({maxPlayers: 64});
    const owner = () => {};
    const other = () => {};
    const privateLobby = m.createPrivate('game', 'official', 'owner', 'Owner', owner, 5);
    assert.ok(privateLobby.code);
    assert.equal(m.joinByCode(privateLobby.code, 'game', 'guest', 'Guest', other, c => c === 'crack').error, 'not_found');
    const publicLobby = m.createPublic('game', 'official', 'owner2', 'Owner', owner, 5);
    assert.equal(m.joinSpecific(publicLobby.outcome.lobby_id, 'game', 'guest', 'Guest', other, c => c === 'community').error, 'not_found');
    assert.equal(m.joinSpecific(publicLobby.outcome.lobby_id, 'game', 'guest', 'Guest', other, c => c === 'official').error, null);
});
test('lobby ownership is tied to the actual connection', () => {
    const m = newLobbyManager({maxPlayers:64});
    const owner = () => {};
    assert.equal(m.join('game','community','uid','Name',owner).error,null);
    assert.equal(m.ownsConnection('uid',owner),true);
    assert.equal(m.ownsConnection('uid',() => {}),false);
});
