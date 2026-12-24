import type { SupabaseClient } from "@supabase/supabase-js";

export type CleanupFunction = "cleanup-orphaned-files" | "cleanup-expired-zips" | "cleanup-invites";

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const TOKEN = /^[0-9a-f]{64}$/;
const errorResponse = (status: number, message: string): Response =>
  Response.json({ status: "error", message }, { status });

/** The anonymous JWT only authenticates the gateway. The database must also
 * atomically consume an unexpired nonce specifically issued for this function.
 * Never accept caller-provided dry-run flags, log tokens, or retry a nonce. */
export const runAuthorizedCleanup = async (
  request: Request,
  supabase: SupabaseClient,
  functionName: CleanupFunction,
  dryRun: boolean,
  execute: () => Promise<Response>,
): Promise<Response> => {
  if (request.method !== "POST") return errorResponse(405, "Method not allowed");

  const token = request.headers.get("x-cleanup-token");
  if (!token || !TOKEN.test(token)) return errorResponse(401, "Unauthorized cleanup request");

  let requestId: string;
  try {
    const { data, error } = await supabase.rpc("consume_cleanup_token", {
      p_function_name: functionName,
      p_token: token,
    });
    if (error) return errorResponse(503, "Cleanup authorization unavailable");
    if (data === null) return errorResponse(401, "Unauthorized cleanup request");
    if (typeof data !== "string" || !UUID.test(data)) {
      return errorResponse(503, "Cleanup authorization unavailable");
    }
    requestId = data;
  } catch {
    return errorResponse(503, "Cleanup authorization unavailable");
  }

  let response: Response;
  try {
    response = await execute();
  } catch {
    console.error(`${functionName}: unexpected cleanup failure`);
    response = errorResponse(500, "Cleanup execution failed");
  }

  // Persist the actual execution outcome, not just pg_cron's enqueue success.
  // If this recording fails, do not claim success or automatically retry work.
  try {
    const { data, error } = await supabase.rpc("finish_cleanup_request", {
      p_request_id: requestId,
      p_succeeded: response.ok,
      p_dry_run: dryRun,
    });
    if (error || data !== true) {
      console.error(`${functionName}: could not record cleanup outcome`);
      return errorResponse(500, "Cleanup outcome could not be recorded");
    }
  } catch {
    console.error(`${functionName}: could not record cleanup outcome`);
    return errorResponse(500, "Cleanup outcome could not be recorded");
  }

  return response;
};
