import type { SupabaseClient } from "@supabase/supabase-js";

// Bounded work per invocation. The next nightly job or the orphan sweep can
// process anything left over. Use exact, scoped paths only.
const BATCH_SIZE = 500;

type ExpiredZip = { id: string; zip_path: string };

export const cleanupExpiredZips = async (
  supabase: SupabaseClient,
  dryRun: boolean,
  cutoff = new Date().toISOString(),
): Promise<Response> => {
  const { data, error } = await supabase.from("document_collections")
    .select("id, zip_path")
    .eq("zip_status", "ready")
    .lt("expires_at", cutoff)
    .not("zip_path", "is", null)
    .order("id")
    .limit(BATCH_SIZE);

  if (error || !data) {
    return Response.json({ status: "error", dryRun, message: "Could not read expired ZIPs" }, { status: 500 });
  }

  const rows = data as ExpiredZip[];
  let deleted = 0;
  let reset = 0;
  let failed = 0;
  let skipped = 0;
  let eligible = 0;

  for (const row of rows) {
    if (row.zip_path !== `collections/${row.id}.zip`) {
      // An unexpected reference must not authorize a storage deletion.
      failed++;
      continue;
    }
    eligible++;
    if (dryRun) continue;

    const { data: updated, error: updateError } = await supabase.from("document_collections")
      .update({ zip_status: "idle", zip_path: null, zip_generated_at: null, zip_size: null })
      .eq("id", row.id)
      .eq("zip_status", "ready")
      .eq("zip_path", row.zip_path)
      .lt("expires_at", cutoff)
      .select("id")
      .maybeSingle();

    if (updateError) {
      failed++;
      continue;
    }
    if (!updated) {
      // Collection was already removed or changed after the original read.
      skipped++;
      continue;
    }
    reset++;

    // Clear the expired metadata first. If physical removal fails, the object
    // is unreferenced and the orphan cleanup can retry it safely later.
    const { data: removed, error: storageError } = await supabase.storage
      .from("documents").remove([row.zip_path]);
    if (storageError || !removed) {
      failed++;
      continue;
    }
    deleted += removed.length;
  }

  return Response.json({
    status: failed === 0 ? "ok" : "error",
    dryRun, scanned: rows.length, eligible, deleted, reset, skipped, failed,
    maxBatchSize: BATCH_SIZE,
  }, { status: failed === 0 ? 200 : 500 });
};
