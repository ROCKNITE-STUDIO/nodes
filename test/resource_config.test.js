'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { execFileSync } = require('node:child_process');

test('resource monitoring uses explicit opt-in and respects config priority', t => {
    const cwd = fs.mkdtempSync(path.join(os.tmpdir(), 'node-resources-'));
    t.after(() => fs.rmSync(cwd, { recursive: true, force: true }));
    const script = `
        require(${JSON.stringify(require.resolve('../src/config'))});
        const m = require(${JSON.stringify(require.resolve('../src/metrics'))}).newMetrics();
        if (process.env.UNRELATED) process.exit(2);
        console.log(Boolean(m.snapshot().resources));
    `;
    const enabled = (env = {}) => execFileSync(process.execPath, ['-e', script],
        { cwd, env, encoding: 'utf8' }).trim() === 'true';
    assert.equal(enabled(), false);
    fs.writeFileSync(path.join(cwd, '.env'), 'NODE_RESOURCE_METRICS="1" # local');
    assert.equal(enabled(), true);
    fs.writeFileSync(path.join(cwd, 'service.config.env'), 'NODE_RESOURCE_METRICS=0\nUNRELATED=private');
    assert.equal(enabled(), false);
    fs.writeFileSync(path.join(cwd, 'custom'), 'NODE_RESOURCE_METRICS=true');
    assert.equal(enabled({ SERVICE_CONFIG_ENV: 'custom' }), true);
    assert.equal(enabled({ SERVICE_CONFIG_ENV: 'custom', NODE_RESOURCE_METRICS: '0' }), false);
});
