
import { DurableObject } from "cloudflare:workers";

export class FastScalpEngine extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.sql = ctx.storage.sql;
  }

  async fetch(request) {
    const result = this.sql.exec(
      "SELECT 1 AS storage_test"
    ).one();

    return Response.json({
      application: "JiaxuFX FastScalp",
      version: "V1.0",
      mode: "DIAGNOSTIC",
      durable_object: "CONNECTED",
      sqlite_storage:
        result.storage_test === 1
          ? "WORKING"
          : "FAILED",
      scanner: "OFFLINE",
      market_data: "NOT_CONNECTED",
      timestamp: new Date().toISOString()
    });
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);

    if (url.pathname === "/health") {
      const id =
        env.FASTSCALP_ENGINE.idFromName(
          "fastscalp-main"
        );

      const engine =
        env.FASTSCALP_ENGINE.get(id);

      return engine.fetch(request);
    }

    return new Response(
      "JiaxuFX FastScalp V1.0 - Cloud Engine Diagnostic",
      {
        headers: {
          "Content-Type": "text/plain"
        }
      }
    );
  }
};
