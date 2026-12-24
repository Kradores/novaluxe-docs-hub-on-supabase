import { createClient } from "@supabase/supabase-js";
import { runAuthorizedCleanup } from "../_shared/cleanup-auth.ts";
import { cleanupExpiredZips } from "./cleanup.ts";

const DRY_RUN = Deno.env.get("DRY_RUN") === "true";

Deno.serve((request) => {
  const supabase = createClient(
    Deno.env.get("SUPABASE_URL")!,
    Deno.env.get("SUPABASE_SERVICE_ROLE_KEY")!,
  );
  return runAuthorizedCleanup(request, supabase, "cleanup-expired-zips", DRY_RUN, () =>
    cleanupExpiredZips(supabase, DRY_RUN)
  );
});
