import type { SupabaseClient } from "@supabase/supabase-js";

export const cleanupExpiredInvites = async (
  supabase: SupabaseClient,
  dryRun: boolean,
  cutoff = new Date().toISOString(),
): Promise<Response> => {
  // Both paths use identical predicates. HEAD obtains an exact count without
  // reading invitation contents. DELETE returns an exact count, not row data.
  const table = supabase.from("user_invitations");
  const query = dryRun
    ? table.select("id", { count: "exact", head: true })
    : table.delete({ count: "exact" });

  const { count, error } = await query
    .is("accepted_at", null)
    .lt("expires_at", cutoff);

  if (error || typeof count !== "number") {
    return Response.json({ status: "error", dryRun, message: "Invitation cleanup failed" }, { status: 500 });
  }

  return Response.json({ status: "ok", dryRun, eligible: count, deleted: dryRun ? 0 : count });
};
