import { createClient } from "@supabase/supabase-js";
import { runAuthorizedCleanup } from "../_shared/cleanup-auth.ts";
import { cleanupExpiredInvites } from "./cleanup.ts";

const DRY_RUN = Deno.env.get("DRY_RUN") === "true";

Deno.serve((request) => {
  const supabase = createClient(
    Deno.env.get("SUPABASE_URL")!,
    Deno.env.get("SUPABASE_SERVICE_ROLE_KEY")!,
  );
  return runAuthorizedCleanup(request, supabase, "cleanup-invites", DRY_RUN, () =>
    cleanupExpiredInvites(supabase, DRY_RUN)
  );
});
