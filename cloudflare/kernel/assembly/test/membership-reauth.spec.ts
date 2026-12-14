import { env, runInDurableObject } from 'cloudflare:test';
import { expect, it } from 'vitest';
import { buildReleasePlan, migrationsFromFiles } from '../../migrate';
import { controlReadKey } from '../../session/control-read-cache';
import { familyAuthTime, requiresSignIn } from '../../../control/src/reauth';
import { manifest, files } from './catalog';
import { plans, type CompositionTenant } from './worker';

it('fences old admissions on disable and restore even for application writes that omit revision', async () => {
  const bindings = env as unknown as { TENANT: DurableObjectNamespace };
  const stub = bindings.TENANT.getByName('reauth-' + crypto.randomUUID());
  await runInDurableObject(stub, async (object, state) => {
    const tenant = object as CompositionTenant;
    const plan = await buildReleasePlan(await migrationsFromFiles(files));
    plans.add(plan);
    await tenant.activate('p', manifest, plan.id);
    const sql = state.storage.sql;
    sql.exec("INSERT INTO members(id,account_id) VALUES('m','account'),('other','other')");
    const initial = await tenant.admit('account');
    const disabled = sql.exec("UPDATE members SET status='disabled' WHERE id='m'");
    expect(await tenant.admit('account')).toBeNull();
    const during = Date.now();
    await new Promise(resolve => setTimeout(resolve, 5));
    const enabled = sql.exec("UPDATE members SET status='active' WHERE id='m'");
    for (const change of [disabled, enabled]) {
      expect(change.rowsWritten).toBeGreaterThan(0);
      expect(change.rowsRead).toBeLessThan(100);
      console.log("membership transition rows", change.rowsRead, change.rowsWritten);
    }
    const restored = await tenant.admit('account');
    expect(restored?.membershipRevision).toBeGreaterThan(initial!.membershipRevision);
    expect(restored?.reauthAfter).toBeGreaterThanOrEqual(during);
    expect((await tenant.admit('other'))?.reauthAfter).toBeUndefined();
    expect(() => state.storage.transactionSync(() => {
      sql.exec("UPDATE members SET status='disabled' WHERE id='other'");
      throw new Error('rollback');
    })).toThrow('rollback');
    expect(await tenant.admit('other')).toMatchObject({ status: 'active', membershipRevision: 1 });
    expect((await tenant.admit('other'))?.reauthAfter).toBeUndefined();
    sql.exec("UPDATE members SET display_name='Restored',status='active' WHERE id='m'");
    expect((await tenant.admit('account'))?.reauthAfter).toBe(restored?.reauthAfter);
  });
});

it('isolates cached tenant lists by sign-in and rejects older families at the boundary', () => {
  const key = (authenticatedAt: number) => controlReadKey(
    { connection: { projectId: 'p', identity: { account: { id: 'same' }, authenticatedAt } } },
    { type: 'query.call', path: 'control.tenants.mine' },
  );
  expect(key(100)).not.toBe(key(101));
  const restored = { reauthAfter: 100 };
  expect(requiresSignIn(restored, familyAuthTime('family_legacy'))).toBe(true);
  expect(requiresSignIn(restored, 100)).toBe(true);
  expect(requiresSignIn(restored, 101)).toBe(false);
});
