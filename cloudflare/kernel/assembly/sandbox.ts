// K20 serving implementation: unchanged Rust/DuckDB per-tenant Container, no L09 imports.
import { WorkerEntrypoint } from "cloudflare:workers";
import { sandboxFromEnv, type SandboxEnv } from "../../sandbox/src/index";
import { ActionFiles, type FilesTenantRpc } from "../files/rpc";
import { filesConfigFromEnv } from "../files/config";
import { filesSession } from "../../sandbox/src/service";
import type { ActionSession } from "../../actions/src/session";
import { filesBucket, filesBucketByName, resident, residentHandler, tenantStub, type FilesBucketEnv } from "./residency";
interface Env extends SandboxEnv, FilesBucketEnv {
  TENANT: DurableObjectNamespace;
  FILES: R2Bucket;
  [key: string]: unknown;
}
import { SandboxContainer as Container, SandboxRegistry as Registry } from "../../sandbox/src/index";
// Data residency: every export receives namespaces restricted to GONVEX_JURISDICTION (residency.ts).
export const SandboxContainer = resident(Container);
export type SandboxContainer = Container;
export const SandboxRegistry = resident(Registry);
export type SandboxRegistry = Registry;
class Sandbox extends WorkerEntrypoint<Env> {
  async call(operation: string, payload: unknown, session: ActionSession, duckdb: boolean) {
    const region = session.region ?? null;
    const files = new ActionFiles({
      tenant: tenantStub<FilesTenantRpc>(this.env, session.tenantId, session),
      bucket: filesBucket(this.env, region),
      bucketFor: (name) => filesBucketByName(this.env, name, region),
      config: filesConfigFromEnv(this.env, region),
    });
    return sandboxFromEnv(this.env, { readFile: (caller, id, limit) => files.readFile(caller, id, limit) }).call(operation, payload, session, duckdb);
  }
}
export const SandboxWorker = resident(Sandbox);
export type SandboxWorker = Sandbox;
export default residentHandler({ fetch: () => Response.json({ ok: true, service: "gonvex-sandbox" }) });
