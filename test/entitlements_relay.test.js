'use strict';

// Preuves d'entitlements : le node ne vérifie PAS la signature (rôle des
// clients, avec la clé publique de MAIN), il transporte la preuve du joueur
// vers les pairs. Ces tests couvrent le filtrage et le relais :
// - `sanitizeEntitlements` refuse toute preuve qui n'est pas celle de CE
//   joueur pour CE jeu (uid/jeu couverts par la signature) ou trop grosse ;
// - le lobby attache la preuve à l'entrée du joueur et la sert dans
//   `lobby_info.players[]` / `player_joined.player` ;
// - le rapport d'état vers MAIN ne la contient jamais.

const assert = require('node:assert/strict');
const { test } = require('node:test');

const { newLobbyManager } = require('../src/lobby');
const { sanitizeEntitlements } = require('../src/server');

const noop = () => {};

function proof(overrides = {}) {
    return {
        version: 1,
        key_id: 'main-v1',
        player_uid: 'u1',
        game_id: 'mineracer',
        items: ['dlc-desert'],
        issued_at: 1730000000,
        expires_at: 1730014400,
        signature: 'base64',
        ...overrides,
    };
}

test('preuve acceptée seulement pour le joueur et le jeu de la connexion', () => {
    assert.deepEqual(sanitizeEntitlements(proof(), 'u1', 'mineracer'), proof());

    // Preuve d'un autre joueur ou d'un autre jeu : jamais relayée.
    assert.equal(sanitizeEntitlements(proof(), 'u2', 'mineracer'), null);
    assert.equal(sanitizeEntitlements(proof(), 'u1', 'autre-jeu'), null);
});

test('preuve absente ou mal formée refusée', () => {
    assert.equal(sanitizeEntitlements(undefined, 'u1', 'mineracer'), null);
    assert.equal(sanitizeEntitlements(null, 'u1', 'mineracer'), null);
    assert.equal(sanitizeEntitlements('texte', 'u1', 'mineracer'), null);
    assert.equal(sanitizeEntitlements([proof()], 'u1', 'mineracer'), null);
    assert.equal(sanitizeEntitlements(proof({ player_uid: undefined }), 'u1', 'mineracer'), null);
});

test('preuve trop grosse refusée (payload borné)', () => {
    const big = proof({ items: ['x'.repeat(9000)] });
    assert.equal(sanitizeEntitlements(big, 'u1', 'mineracer'), null);
});

test('preuve attachée au joueur et servie aux pairs, jamais dans le snapshot MAIN', () => {
    const m = newLobbyManager({ maxPlayers: 8 });
    const joined = m.join('mineracer', 'community', 'u1', 'hôte', noop);
    assert.equal(joined.error, null);

    const p = proof();
    assert.equal(m.setEntitlements('u1', p), true);
    assert.equal(m.setEntitlements('inconnu', p), false);

    // Le joueur le voit dans sa propre liste (comme les pairs).
    const info = m.info('mineracer', 'community');
    assert.deepEqual(info.players[0].entitlements, p);

    // Un second joueur qui rejoint reçoit la preuve du premier.
    const second = m.join('mineracer', 'community', 'u2', 'invité', noop);
    const host = second.outcome.players.find((x) => x.player_uid === 'u1');
    assert.deepEqual(host.entitlements, p);
    assert.equal(
        second.outcome.players.find((x) => x.player_uid === 'u2').entitlements,
        undefined
    );

    // Rapport d'état (heartbeat MAIN) : uid + pseudo uniquement.
    const snap = m.snapshot();
    assert.equal(snap[0].player_list.find((x) => x.player_uid === 'u1').entitlements, undefined);
});

test('preuve effacée quand le joueur en fournit une nouvelle (ou aucune)', () => {
    const m = newLobbyManager({ maxPlayers: 8 });
    m.join('mineracer', 'community', 'u1', 'a', noop);
    m.setEntitlements('u1', proof());
    m.setEntitlements('u1', null);
    assert.equal(m.info('mineracer', 'community').players[0].entitlements, undefined);
});
