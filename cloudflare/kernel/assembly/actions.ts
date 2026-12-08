// The Action script carries its own code and CPU limit; it talks to the assembled tenant.
import { ModuleRegistry } from "../host/src/index";
import { moduleArtifact, projectModuleFromManifest } from "../reducer/module";
import { configureActions, type ActionEnv } from "../../actions/src/worker";
import type { ControlPort } from "../../actions/src/ports";
import { ActionFiles, type FilesTenantRpc } from "../files/rpc";
import { filesConfigFromEnv } from "../files/config";
import type { SandboxPort } from "../../actions/src/ports";
import type { ModuleExports } from "../host/src/index";
import { filesBucket, filesBucketByName, resident, residentHandler, tenantStub, type FilesBucketEnv } from "./residency";
// @ts-expect-error K19 generates the Action-only entry of the same release version.
import * as generated from "gonvex:action-releases";

interface Env extends ActionEnv, FilesBucketEnv {
  CONTROL: DurableObjectNamespace;
  FILES: R2Bucket;
  SANDBOX: SandboxPort;
  [key: string]: unknown;
}
const releases = (generated as { releases: Record<string, { manifest: Record<string, unknown>; exports: ModuleExports }> }).releases;
const registries = new Map<string, ModuleRegistry>();
configureActions<Env>({
  registry: (_env, projectId) => {
    let registry = registries.get(projectId);
    if (!registry) {
      const release = releases[projectId];
      if (!release) throw new Error(`project ${JSON.stringify(projectId)} has no active TypeScript module`);
      const module = projectModuleFromManifest(projectId, release.manifest);
      registry = new ModuleRegistry(projectId);
      // X13b: the bundle evaluates on first use (or `engine.load()`), not when the contracts are read.
      registry.install(moduleArtifact(module, module.generation, () => release.exports));
      registries.set(projectId, registry);
    }
    return registry;
  },
  control: (env) => env.CONTROL.getByName("control") as unknown as ControlPort,
  storage: (env, tenantId, placement) => {
    const region = placement?.region ?? null;
    const files = new ActionFiles({
      tenant: tenantStub<FilesTenantRpc>(env, tenantId, placement),
      bucket: filesBucket(env, region),
      bucketFor: (name) => filesBucketByName(env, name, region),
      config: filesConfigFromEnv(env, region),
    });
    return { call: (operation, payload, session) => files.call({ projectId: session.projectId, tenantId: session.tenantId, accountId: session.account.id, memberId: session.member.id, system: session.member.status === "system" }, operation, payload) };
  },
  sandbox: (env) => env.SANDBOX,
});
import { ActionWorker as Worker, ActionWorkflow as Workflow } from "../../actions/src/worker";
import { ActionHost as Host } from "../../actions/src/host";
import { ActionCatalog as Catalog } from "./action-catalog";
// Data residency: every export receives namespaces restricted to GONVEX_JURISDICTION (residency.ts).
export const ActionWorker = resident(Worker);
export type ActionWorker = Worker;
export const ActionWorkflow = resident(Workflow);
export type ActionWorkflow = Workflow;
export const ActionHost = resident(Host);
export type ActionHost = Host;
export const ActionCatalog = resident(Catalog);
export type ActionCatalog = Catalog;
export default residentHandler({ fetch: () => Response.json({ ok: true, service: "gonvex-actions" }) });
