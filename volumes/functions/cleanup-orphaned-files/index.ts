import { createClient, type SupabaseClient } from "@supabase/supabase-js";

import { BUCKETS, cleanupBucket, type CleanupCounts } from "./cleanup.ts";
import { runAuthorizedCleanup } from "../_shared/cleanup-auth.ts";

const DRY_RUN = Deno.env.get("DRY_RUN") === "true";
const MAX_DELETIONS = Number(Deno.env.get("MAX_DELETIONS_PER_BUCKET")) || 500;
const MIN_FILE_AGE_HOURS = Number(Deno.env.get("MIN_FILE_AGE_HOURS")) || 24;

Deno.serve((request) => {
  const supabase = createClient(
    Deno.env.get("SUPABASE_URL")!,
    Deno.env.get("SUPABASE_SERVICE_ROLE_KEY")!,
  );

  return runAuthorizedCleanup(request, supabase, "cleanup-orphaned-files", DRY_RUN, async () => {
    const now = Date.now();
    const minAgeMs = MIN_FILE_AGE_HOURS * 60 * 60 * 1000;

    const summary: Record<string, CleanupCounts> = {};
    const failedBuckets: string[] = [];

    for (const bucket of Object.keys(BUCKETS)) {
      try {
        const counts = await cleanupBucket(supabase, bucket, {
          now,
          minAgeMs,
          maxDeletions: MAX_DELETIONS,
          dryRun: DRY_RUN,
        });
        summary[bucket] = counts;

        await logCleanup(supabase, {
          bucket,
          ...counts,
          dryRun: DRY_RUN,
          minAge: MIN_FILE_AGE_HOURS,
          maxDeletions: MAX_DELETIONS,
        });
      } catch (error) {
        console.error(`Cleanup failed for bucket '${bucket}':`, error);
        failedBuckets.push(bucket);
      }
    }

    return new Response(
      JSON.stringify(
        {
          status: failedBuckets.length > 0 ? "error" : "ok",
          dryRun: DRY_RUN,
          minFileAgeHours: MIN_FILE_AGE_HOURS,
          maxDeletionsPerBucket: MAX_DELETIONS,
          summary,
          failedBuckets,
        },
        null,
        2,
      ),
      {
        status: failedBuckets.length > 0 ? 500 : 200,
        headers: { "Content-Type": "application/json" },
      },
    );
  });
});

const logCleanup = async (
  supabase: SupabaseClient,
  data: CleanupCounts & {
    bucket: string;
    dryRun: boolean;
    minAge: number;
    maxDeletions: number;
  },
) => {
  const { error } = await supabase.from("cleanup_logs").insert({
    function_name: "cleanup-orphaned-files",
    bucket: data.bucket,
    scanned_count: data.scanned,
    orphaned_count: data.orphaned,
    deleted_count: data.deleted,
    dry_run: data.dryRun,
    min_file_age_hours: data.minAge,
    max_deletions: data.maxDeletions,
  });

  if (error) throw error;
};
