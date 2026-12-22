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

test('invitation validée par MAIN, présence de l’hôte et classe requises', () => {
    const m = newLobbyManager({ maxPlayers: 64 });
    const room = m.createPrivate('game', 'community', 'host', 'hôte', noop, 3).outcome.lobby_id;
    const join = (sender, allowed) => m.joinInvited(room, sender, 'game', 'friend', 'ami', noop, () => allowed);
    assert.equal(m.joinSpecific(room, 'game', 'friend', 'ami', noop).error, 'not_found');
    assert.equal(join('other', true).error, 'not_found');
    assert.equal(join('host', false).error, 'not_found');
    assert.equal(join('host', true).outcome.lobby_id, room);
});

for (const type of ['official','modded','community','crack','cheater','maintenance']) {
    test('host routing, visibility, ban and migration / ' + type, () => {
        const m = newLobbyManager({ maxPlayers: 8 });
        const events = { h: [], a: [], b: [] };
        const tx = uid => message => events[uid].push(JSON.parse(message));
        const h = tx('h'), a = tx('a'), b = tx('b');
        const id = m.createPublic('g',type,'h','H',h,8).outcome.lobby_id;
        m.configure(id,'h','host','Coop');
        m.joinSpecific(id,'g','a','A',a);
        m.joinSpecific(id,'g','b','B',b);
        m.broadcastRaw(id,'a','{}',true);
        assert.equal(events.b.length,0);
        assert.equal(events.h.length,1);
        m.broadcastRaw(id,'h','{}',true);
        assert.equal(events.b.length,1);
        const change = { lobby_id:id, name:'Duo', public:false };
        assert.equal(m.manage('h',a,'update_lobby',change),'not_owner');
        assert.equal(m.manage('a',a,'update_lobby',change),'not_owner');
        assert.equal(m.manage('h',h,'update_lobby',change),null);
        const code = events.h.at(-1).payload.code;
        assert.equal(code.length,6);
        assert.equal(events.a.at(-1).payload.code,undefined);
        assert.equal(m.snapshot()[0].name,'Duo');
        assert.equal(m.snapshot()[0].private,true);
        assert.equal(m.totalPlayers(),3);
        assert.equal(m.joinSpecific(id,'g','x','X',noop).error,'not_found');
        const target = {lobby_id:id, player_uid:'a'};
        assert.equal(m.manage('h',h,'kick_player',target),null);
        assert.equal(m.joinByCode(code,'g','a','A',a).error,null);
        assert.equal(m.manage('h',h,'ban_player',target),null);
        assert.equal(m.joinByCode(code,'g','a','A',a).error,'lobby_banned');
        assert.equal(m.joinInvited(id,'h','g','a','A',a,()=>true).error,'lobby_banned');
        assert.equal(m.manage('h',h,'update_lobby',{lobby_id:id,public:true}),null);
        assert.equal(m.findByCode(code),null);
        assert.equal(m.joinSpecific(id,'g','a','A',a).error,'lobby_banned');
        m.leave('h');
        assert.equal(events.b.at(-1).payload.host_uid,'b');
        m.leave('b');
        assert.equal(m.totalPlayers(),0);
    });
}

test('P2P has no moderator and names reject controls and oversized input', () => {
    const m = newLobbyManager({ maxPlayers: 8 });
    const id = m.createPrivate('g','crack','h','H',noop,8).outcome.lobby_id;
    m.configure(id,'h','p2p','');
    assert.equal(m.manage('h',noop,'ban_player',{lobby_id:id,player_uid:'x'}),'not_host');
    assert.equal(m.validName('a'.repeat(49)),false);
    assert.equal(m.validName('foo\nbar'),false);
    assert.equal(m.validName('🎮'.repeat(48)),true);
});
