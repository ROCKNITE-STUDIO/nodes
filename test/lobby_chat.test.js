'use strict';
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { newLobbyManager } = require('../src/lobby');

test('chat is node-authored, bounded, and independent from room membership bans', () => {
    const m = newLobbyManager({ maxPlayers: 8 });
    const h = [], a = [], b = [];
    const sink = list => msg => list.push(JSON.parse(msg));
    const host = sink(h), alice = sink(a), bob = sink(b);
    const id = m.createPublic('game','crack','h','Host',host,8).outcome.lobby_id;
    m.configure(id,'h','host','Test',true,true);
    m.joinSpecific(id,'game','a','Alice',alice);
    m.joinSpecific(id,'game','b','Bob',bob);
    const req = {lobby_id:id, player_uid:'a'};
    const msg = {...req, text:'Bonjour !', from:'h'};
    assert.equal(m.chat('a',bob,msg),'chat_unavailable');
    assert.equal(m.chat('a',alice,{...msg,text:'x'.repeat(121)}),'bad_chat');
    assert.equal(m.chat('a',alice,msg),null);
    assert.deepEqual(b.pop().payload,{lobby_id:id,from:'a',username:'Alice',text:msg.text});
    assert.equal(m.chat('a',alice,msg),'chat_rate');
    assert.equal(m.manage('a',alice,'list_bans',req),'not_owner');
    assert.equal(m.manage('h',host,'ban_chat',req),null);
    assert.equal(m.chat('a',alice,msg),'chat_banned');
    assert.equal(a.pop().payload.chat_banned,true);
    assert.equal(m.findInfo('a').lobby_id,id);
    m.leave('a');
    m.joinSpecific(id,'game','a','Alice',alice);
    assert.equal(m.chat('a',alice,msg),'chat_banned');
    assert.equal(m.manage('h',host,'unban_chat',req),null);
    assert.equal(m.chat('a',alice,msg),null);
    assert.equal(m.manage('h',host,'ban_player',req),null);
    assert.equal(m.joinSpecific(id,'game','a','Alice',alice).error,'lobby_banned');
    assert.equal(m.manage('h',host,'list_bans',req),null);
    assert.equal(h.pop().payload.players[0].username,'Alice');
    assert.equal(m.manage('h',host,'unban_player',req),null);
    assert.equal(m.joinSpecific(id,'game','a','Alice',alice).error,null);
    assert.ok(!b.some(m=>m.op==='ban_list'));
});

test('voice goes directly to compatible peers, with sender identity, bounds and independent bans', () => {
    const m = newLobbyManager({ maxPlayers: 8 });
    const sink = (enabled = true) => Object.assign(() => {}, {
        caps: { voice: enabled }, audio: [], sendBinary(frame) { this.audio.push(frame); },
    });
    const host = sink(), a = sink(), b = sink(), old = sink(false);
    const id = m.createPublic('game','crack','h','Host',host,8).outcome.lobby_id;
    m.configure(id,'h','host','Test',true,true,true);
    for (const [uid, tx] of [['a',a],['b',b],['old',old]]) {
        m.joinSpecific(id,'game',uid,uid,tx);
    }
    const audio = Buffer.from([253,1]);
    m.voice(id,'a',b,audio);
    m.voice(id,'a',a,Buffer.alloc(401));
    m.voice(id,'a',a,Buffer.alloc(0));
    m.voice(id,'old',old,audio);
    assert.equal(b.audio.length,0);
    m.voice(id,'a',a,audio);
    assert.deepEqual(b.audio[0], Buffer.from([6,1,97,253,1]));
    assert.equal(host.audio.length,1);
    assert.equal(a.audio.length,0);
    assert.equal(old.audio.length,0);
    const target = {lobby_id:id,player_uid:'a'};
    assert.equal(m.manage('b',b,'ban_voice',target),'not_owner');
    assert.equal(m.manage('h',host,'ban_voice',target),null);
    m.voice(id,'a',a,audio);
    assert.equal(b.audio.length,1);
    m.voice(id,'b',b,audio);
    assert.equal(a.audio.length,1);
    assert.equal(m.chat('a',a,{lobby_id:id,text:'Bonjour'}),null);
    assert.equal(m.manage('h',host,'unban_voice',target),null);
    for (let i=0; i<30; ++i) m.voice(id,'a',a,audio);
    assert.ok(b.audio.length >= 2 && b.audio.length < 10);
});
