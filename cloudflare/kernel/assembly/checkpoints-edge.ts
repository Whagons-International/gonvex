// Stateless Edge Worker route handler for immutable R2 WLP1 base checkpoints (Phase 3).
// Deliberately lightweight (no Durable Object class imports) so both the main Serving Worker
// (`src/index.ts`) and the standalone Ingress Worker (`router/ingress/routes.ts`) can mount it.
//
// Paths handled (matching `kernel/checkpoint/edge-serve.ts`):
//   GET|HEAD /sync/checkpoint/:tenantId/latest
//   GET|HEAD /sync/checkpoint/:tenantId/:epoch/:seq/manifest
//   GET|HEAD /sync/checkpoint/:tenantId/:epoch/:seq/:tbl/:page
//
// Invariants:
//   - Authenticated strictly via stateless Ed25519 `wlt1.` verification (fails closed 401/403).
//   - 0 Control DO RPCs, 0 Tenant DO wakes, 0 SQLite rows read.
//   - Returns `null` when the path is outside `/sync/checkpoint` or `CHECKPOINTS` is unbound
//     so legacy deployments have 0 behavior change.

import {
  DEFAULT_CHECKPOINT_BASE_PATH,
  serveCheckpointRequest,
  type CheckpointBucket,
} from "../checkpoint/index";
import type { EdgeAuthVerifier } from "../edge-auth/index";
import { edgeVerifierFor, type EdgeAuthEnv } from "./edge-auth";

export interface EdgeCheckpointEnv extends EdgeAuthEnv {
  /** Optional R2 bucket storing immutable WLP1 checkpoint pages and manifests. */
  CHECKPOINTS?: CheckpointBucket;
}

function pathnameOf(url: string): string {
  const schemeEnd = url.indexOf("://");
  const pathStart = schemeEnd >= 0 ? url.indexOf("/", schemeEnd + 3) : 0;
  if (pathStart < 0) return "/";
  const q = url.indexOf("?", pathStart);
  return q >= 0 ? url.slice(pathStart, q) : url.slice(pathStart);
}

/**
 * Serves `GET|HEAD /sync/checkpoint/...` directly from R2 with stateless Ed25519 auth.
 * Returns `null` for unrelated paths or when `CHECKPOINTS` is not bound.
 */
export async function handleCheckpointEdgeRequest(
  request: Request,
  env: EdgeCheckpointEnv,
  options?: { readonly basePath?: string; readonly nowSec?: number; readonly verifier?: EdgeAuthVerifier },
): Promise<Response | null> {
  const basePath = options?.basePath ?? DEFAULT_CHECKPOINT_BASE_PATH;
  const pathname = pathnameOf(request.url);
  const prefix = basePath.endsWith("/") ? basePath : `${basePath}/`;
  if (pathname !== basePath && !pathname.startsWith(prefix)) return null;

  if (!env.CHECKPOINTS) return null;

  const verifier = options?.verifier ?? (await edgeVerifierFor(env));
  if (verifier === null) {
    return new Response("edge_auth_not_configured", {
      status: 401,
      headers: {
        "WWW-Authenticate": 'Bearer realm="gonvex-checkpoint"',
        "Cache-Control": "no-store",
      },
    });
  }

  const serveOpts = options?.nowSec === undefined
    ? { bucket: env.CHECKPOINTS, verifier, basePath }
    : { bucket: env.CHECKPOINTS, verifier, basePath, nowSec: options.nowSec };
  const served = await serveCheckpointRequest(request, serveOpts);
  if (served !== null) return served;

  return new Response("not_found", { status: 404, headers: { "Cache-Control": "no-store" } });
}
