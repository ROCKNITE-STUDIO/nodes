'use strict';

// `create_lobby` en mode public : le lobby est listé (visible dans le rapport
// d'état donc par MAIN), garde la capacité demandée et se rejoint par
// `room_id`, sans code. Le lobby `game::class` créé par un join aléatoire
// reste distinct.

const assert = require('node:assert/strict');
const { test } = require('node:test');

const { newLobbyManager } = require('../src/lobby');

const noop = () => {};

test('lobby public créé avec max_players : listé et rejoignable par room_id', () => {
    const m = newLobbyManager({ maxPlayers: 64 });
    const created = m.createPublic('mineracer', 'community', 'u1', 'hôte', noop, 6);
    assert.equal(created.error, null);
    assert.equal(created.code, null);
    assert.equal(created.max_players, 6);

    const lobbyId = created.outcome.lobby_id;
    assert.ok(lobbyId.startsWith('public::'));
    assert.notEqual(lobbyId, 'mineracer::community');

    const snapshot = m.snapshot();
    assert.equal(snapshot.length, 1);
    assert.equal(snapshot[0].private, false);
    assert.equal(snapshot[0].max_players, 6);

    const joined = m.joinSpecific(lobbyId, 'mineracer', 'u2', 'invité', noop);
    assert.equal(joined.error, null);
    assert.equal(joined.outcome.players.length, 2);

    // Le lobby par défaut du jeu reste distinct et n'a pas été remplacé.
    const def = m.join('mineracer', 'community', 'u3', 'autre', noop);
    assert.equal(def.error, null);
    assert.equal(def.outcome.lobby_id, 'mineracer::community');
});

test('capacité créée par un joueur : bornée puis jamais augmentée par l’admin', () => {
    const m = newLobbyManager({ maxPlayers: 8 });
    const created = m.createPublic('mineracer', 'official', 'u1', 'a', noop, 64);
    assert.equal(created.max_players, 8);

    m.setLimits({ max_players: 0, max_players_per_lobby: 4, max_lobbies: 0 });
    assert.equal(m.snapshot()[0].max_players, 4);

    m.setLimits({ max_players: 0, max_players_per_lobby: 16, max_lobbies: 0 });
    assert.equal(m.snapshot()[0].max_players, 4);
});
