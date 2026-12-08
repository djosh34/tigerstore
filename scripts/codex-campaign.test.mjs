// Tests of scripts/codex-campaign.mjs that need no network:
//   node --test scripts/codex-campaign.test.mjs
import assert from 'node:assert/strict';
import { execFileSync, spawn } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';

import {
  campaignCounts,
  checkOverlap,
  counts,
  isFull,
  kindOf,
  lock,
  missing,
  parseReport,
  parseSpec,
  pickIssue,
  plan,
  searchPhrase,
  seedRanges,
  signature,
  vmPlan,
} from './codex-campaign.mjs';

test('the copy of campaignKind matches internal/sim', () => {
  // kindOf checks the cycle's SHA-256 against internal/sim's.
  assert.equal(kindOf('TestCampaign', 1), 'fresh');
  // TestCampaignLongSeeds and TestCampaignKindShares: seed 1052 is the
  // first long seed, seed 390 the first aged one, and 1 to 2,404 hold
  // 2,400 fresh, 3 aged and 1 long.
  assert.equal(kindOf('TestCampaign', 1052), 'long');
  assert.equal(kindOf('TestCampaign', 390), 'aged');
  assert.equal(kindOf('TestCampaign', 3546), 'long');
  assert.deepEqual(counts({ test: 'TestCampaign', first: 1, seeds: 2404 }), { fresh: 2400, aged: 12, long: 1 });
  assert.equal(kindOf('TestSeeds', 1052), 'fresh');
  assert.equal(kindOf('TestKubernetesLoadLong', 3), 'long');
});

test('specs by range and by counts', () => {
  assert.deepEqual(parseSpec('TestSeeds:1:400'), { test: 'TestSeeds', first: 1, seeds: 400 });
  assert.deepEqual(parseSpec('TestCampaign:1:long=1'), { test: 'TestCampaign', first: 1, seeds: 1052 });
  const c = parseSpec('TestCampaign:1:fresh=2400,aged=12,long=1');
  assert.deepEqual(counts(c), { fresh: 2400, aged: 12, long: 1 });
  assert.throws(() => parseSpec('TestSeeds:1:fresh=3'));
  assert.throws(() => parseSpec('seeds:1:3'));
  assert.throws(() => parseSpec('TestSeeds:1:0'));
});

test('the plan covers every seed once, long seeds alone', () => {
  const specs = [parseSpec('TestCampaign:1:4808'), parseSpec('TestSeeds:100:50')];
  for (const vms of [1, 2, 5, 11, 100]) {
    const seen = new Map();
    for (const vm of plan(specs, vms)) {
      assert.ok(vm.jobs.length > 0);
      for (const job of vm.jobs) {
        assert.ok(job.processes.length <= 4);
        if (job.long) assert.equal(job.processes.length, 1);
        for (const q of job.processes) {
          for (const [first, n, twice] of q) {
            assert.ok(twice <= n);
            for (let s = first; s < first + n; s++) {
              const key = `${job.test}/${s}`;
              assert.ok(!seen.has(key), `${key} twice in ${vms} VMs`);
              seen.set(key, true);
              assert.equal(kindOf(job.test, s) === 'long', Boolean(job.long), key);
            }
          }
        }
      }
    }
    assert.equal(seen.size, 4808 + 50, `${vms} VMs`);
  }
  // With VMs to spare, the long seeds get VMs of their own.
  const vms = plan([parseSpec('TestCampaign:1:4808')], 11);
  assert.deepEqual(vms.filter((vm) => vm.jobs.some((j) => j.long)).map((vm) => vm.jobs.length), [1, 1]);
  assert.throws(() => plan(specs, 101));
});

test('a queue runs 1% of its seeds twice, spread over its spans', () => {
  const [vm] = plan([parseSpec('TestCampaign:1000:1200')], 1);
  const job = vm.jobs.find((j) => !j.long);
  for (const q of job.processes) {
    const total = q.reduce((a, s) => a + s[1], 0);
    assert.equal(q.reduce((a, s) => a + s[2], 0), Math.floor(total / 100));
  }
  assert.equal(JSON.parse(vmPlan(vm))[0].test, 'TestCampaign');
});

test('a report of the VM script', () => {
  const r = parseReport(fs.readFileSync(new URL('./testdata/codex-campaign-report.txt', import.meta.url), 'utf8'));
  assert.equal(r.commit, '7c53d3b6114d0d86a674bf61db6cad25f607805f');
  assert.equal(r.cut, false);
  assert.equal(r.done, true);
  assert.equal(r.exit, 1);
  assert.equal(r.elapsed, 1234);
  assert.equal(r.cpu, 4321);
  assert.deepEqual(r.reported.TestCampaign, [[1, 244], [300, 300]]);
  assert.deepEqual(r.failures.map((f) => f.seed), [48, 50, 51, 52, 99]);
  assert.match(r.failures[3].error, /^seed 48: watch 1 was never created/);
  assert.equal(r.failures[0].replay, "SIM_SEED=48 SIM_SEEDS=1 scripts/sim.sh ./internal/sim '^TestCampaign$/^48$'");
  assert.equal(r.failures[4].replay, "SIM_TWICE=1 SIM_SEED=99 SIM_SEEDS=1 scripts/sim.sh ./internal/sim '^TestCampaign$/^99$'");
  assert.deepEqual(r.known, [{ test: 'TestCampaign', seed: 412, issue: 'https://github.com/djosh34/tigerstore/issues/785' }]);
  const c = campaignCounts(r.campaign.map((x) => x.counts));
  assert.equal(c['fresh: kubernetes'], 27);
  assert.equal(c['answered calls'], 5000);
  assert.equal(c['aged images with at least 3,000 leases'], 1);
  assert.equal(c['requested quorum loss, not lost'], 0);
  // A report missing its first lines, or only part of its first, was cut.
  const text = fs.readFileSync(new URL('./testdata/codex-campaign-report.txt', import.meta.url), 'utf8');
  assert.equal(parseReport(text.split('\n').slice(2).join('\n')).cut, true);
  assert.equal(parseReport(text.slice(3)).cut, true);
});

test('the VM script reports a real seed log', () => {
  // Seeds 47 (passed) and 48 (failed) of an Actions run of TestCampaign,
  // with the middle of seed 48's trace taken out.
  const dir = new URL('./testdata/codex-campaign-vm', import.meta.url).pathname;
  const out = execFileSync('bash', [new URL('./codex-campaign-vm.sh', import.meta.url).pathname, 'report'], {
    encoding: 'utf8',
    env: { ...process.env, CODEX_CAMPAIGN_DIR: dir },
  });
  const r = parseReport(out);
  assert.equal(r.cut, false);
  assert.equal(r.done, true);
  assert.equal(r.elapsed, 100);
  assert.equal(r.cpu, 400);
  assert.deepEqual(r.reported.TestCampaign, [[47, 48]]);
  assert.equal(r.failures.length, 1);
  assert.equal(r.failures[0].seed, 48);
  assert.match(r.failures[0].error, /^seed 48: watch 1 was never created; its last stream was on node 0/);
  assert.equal(campaignCounts(r.campaign.map((x) => x.counts))['answered calls'], 4321);
});

test('overlapping ranges and seed ranges', () => {
  assert.throws(() => checkOverlap([parseSpec('TestCampaign:1:100'), parseSpec('TestCampaign:50:10')]));
  checkOverlap([parseSpec('TestCampaign:1:100'), parseSpec('TestCampaign:101:10'), parseSpec('TestSeeds:1:100')]);
  assert.deepEqual(seedRanges([5, 1, 2, 3, 9]), [[1, 3], [5, 5], [9, 9]]);
});

test('missing seeds', () => {
  assert.deepEqual(missing(1, 10, [[1, 3], [5, 5], [9, 20]]), [[4, 4], [6, 8]]);
  assert.deepEqual(missing(1, 10, []), [[1, 10]]);
  assert.deepEqual(missing(5, 3, [[1, 100]]), []);
});

test('failures of one cause share a signature and a search phrase', () => {
  const a = { test: 'TestCampaign', error: 'seed 99: liveness: only 34 calls completed after healing' };
  const b = { test: 'TestCampaign', error: 'seed 7: liveness: only 2 calls completed after healing' };
  assert.equal(signature(a), signature(b));
  assert.equal(searchPhrase(a.error), 'calls completed after healing');
  assert.equal(searchPhrase('seed 1: test failed'), null);
});

test('only the counts of #497 are a full campaign', () => {
  assert.equal(isFull([parseSpec('TestCampaign:1:2404')]), false);
  assert.equal(isFull([parseSpec('TestCampaign:1:fresh=10000000,aged=50000,long=4000')]), true);
});

test('a failure matches only an issue of its own cause', () => {
  const f = { test: 'TestScenarios', error: 'seed 533: liveness: client 4 call at 40495 ms, 7416 ms after healing, failed: rpc error: code = Unavailable desc = error reading from server: EOF' };
  const sig = signature(f);
  const own = { html_url: 'own', body: `Signature: \`${sig}\`` };
  const other = { html_url: 'other', body: 'TestScenarios seed 492: liveness: client 2 call at 1 ms, 2 ms after healing, failed: rpc error: code = Unavailable desc = error reading from server: sim: connection reset' };
  const otherTest = { html_url: 'otherTest', body: 'TestSeeds: ms after healing failed rpc error code' };
  // The issue that holds the signature wins over others the phrase found.
  assert.equal(pickIssue([other, own], f)?.html_url, 'own');
  // An issue without the signature is no clear match, even the only one
  // found and of the same test: filed anew (#930: seed 533 matched #799 by
  // a phrase every liveness failure shares).
  assert.equal(pickIssue([other], f), null);
  assert.equal(pickIssue([otherTest], f), null);
  assert.equal(pickIssue([other, { ...other, html_url: 'other2' }], f), null);
});

test('the report marks the replays it drops past 200', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'campaign-vm-'));
  try {
    fs.writeFileSync(path.join(dir, 'plan.json'), JSON.stringify([{ test: 'TestCampaign', processes: [[[1, 203, 0]]] }]));
    for (const [f, v] of [['started', '1000'], ['ended', '1100'], ['exit', '1'], ['cpu-start', '0'], ['cpu-end', '100']]) {
      fs.writeFileSync(path.join(dir, f), `${v}\n`);
    }
    let log = '';
    for (let seed = 1; seed <= 203; seed++) {
      log += `=== RUN   TestCampaign/${seed}\n`;
      log += `    native.go:362: TestCampaign/${seed} played out differently the second time\n`;
      log += `    native.go:363: replay: SIM_TWICE=1 SIM_SEED=${seed} SIM_SEEDS=1 scripts/sim.sh ./internal/sim '^TestCampaign$/^${seed}$'\n`;
      log += `simrun: seed TestCampaign/${seed} FAIL\n`;
    }
    fs.writeFileSync(path.join(dir, 'seeds-0-0.log'), log);
    const out = execFileSync('bash', [new URL('./codex-campaign-vm.sh', import.meta.url).pathname, 'report'], {
      encoding: 'utf8',
      env: { ...process.env, CODEX_CAMPAIGN_DIR: dir },
    });
    const r = parseReport(out);
    assert.equal(r.failures.length, 203);
    assert.match(r.failures[199].replay, /^SIM_TWICE=1 SIM_SEED=200 /);
    for (const f of r.failures.slice(200)) assert.match(f.replay, /^unknown: the report dropped its replay/);
    // As ranges, as the causes are, to fit the 64 KiB a turn keeps.
    assert.match(out, /^dropped TestCampaign 201-203$/m);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('the lock is the kernel\'s, held while its process lives', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'campaign-lock-'));
  try {
    const unlock = lock(dir);
    assert.throws(() => lock(dir), /another campaign runs on this host/);
    unlock();
    // A run that dies holding the lock leaves nothing to clear: the next
    // takes it, with the file still there. Before, two runs could both
    // remove a dead run's file and both take the lock (#930).
    const mod = new URL('./codex-campaign.mjs', import.meta.url).href;
    execFileSync(process.execPath, ['--input-type=module', '-e', `import { lock } from '${mod}'; lock(${JSON.stringify(dir)}); process.exit(0);`]);
    assert.ok(fs.existsSync(path.join(dir, 'lock')));
    lock(dir)();
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('of runs that start at once on a dead run\'s lock, one takes it', async () => {
  // Before, each read the dead pid and removed the file, and two could
  // then both create it: two holders in about a third of the rounds (#930).
  const mod = new URL('./codex-campaign.mjs', import.meta.url).href;
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'campaign-lock-'));
  const run = (at) => new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ['--input-type=module', '-e', `
      import { lock } from '${mod}';
      while (Date.now() < ${at}) {}
      try {
        lock(${JSON.stringify(dir)});
        console.log('got');
        setTimeout(() => process.exit(0), 300);
      } catch {
        process.exit(0);
      }`], { stdio: ['ignore', 'pipe', 'inherit'] });
    let out = '';
    child.stdout.on('data', (d) => { out += d; });
    child.on('error', reject);
    child.on('exit', () => resolve(out.trim() === 'got'));
  });
  try {
    for (let round = 0; round < 10; round++) {
      // A run that died: its pid, which no process has, in the file.
      fs.writeFileSync(path.join(dir, 'lock'), '2147483646');
      const at = Date.now() + 1500;
      const got = await Promise.all(Array.from({ length: 6 }, () => run(at)));
      assert.equal(got.filter(Boolean).length, 1, `round ${round}: ${got.filter(Boolean).length} runs took the lock`);
    }
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});
