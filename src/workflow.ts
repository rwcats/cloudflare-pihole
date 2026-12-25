import { WorkflowEntrypoint, type WorkflowEvent, type WorkflowStep } from "cloudflare:workers";
import { runFreeTierDomainSyncWorkflow } from "./free-sync-runner.ts";
import { notifySyncFailure } from "./notify.ts";
import { runDomainSyncWorkflow } from "./sync-runner.ts";
import { loadConfig, type Env, type WorkflowParams } from "./types.ts";

export class DomainSyncWorkflow extends WorkflowEntrypoint<Env, WorkflowParams> {
  async run(event: WorkflowEvent<WorkflowParams>, step: WorkflowStep) {
    const config = loadConfig(this.env);
    const params: WorkflowParams = {
      trigger: event.payload?.trigger ?? "schedule",
      forcePolicySync: Boolean(event.payload?.forcePolicySync),
      forceRefreshSources: Boolean(event.payload?.forceRefreshSources),
      runId: event.payload?.runId,
      phase: event.payload?.phase,
      chainDepth: event.payload?.chainDepth,
    };

    // Chained instances report the root run's id; the root reports its own.
    const notice = {
      runId: params.runId ?? event.instanceId,
      phase: params.phase ?? "init",
      chainDepth: params.chainDepth ?? 0,
    };

    try {
      const summary = config.freeTierMode
        ? await runFreeTierDomainSyncWorkflow(this.env, event.instanceId, params, step)
        : await runDomainSyncWorkflow(this.env, event.instanceId, params, step);

      // Chained instances return status "success" when they hand off to the next
      // instance, so only the instance that actually ended the run alerts.
      if (summary.status === "failed") {
        await notifySyncFailure(this.env, {
          ...notice,
          error: summary.error ?? "sync failed without an error message",
          summary,
        });
      }
      return summary;
    } catch (err) {
      await notifySyncFailure(this.env, {
        ...notice,
        error: err instanceof Error ? err.message : String(err),
      });
      throw err;
    }
  }
}
