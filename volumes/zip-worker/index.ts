import { createClient } from "@supabase/supabase-js";
import archiver from "archiver";
import { Readable } from "stream";
import fs from "node:fs";
import path from "node:path";
import { ReadableStream } from 'stream/web';
import { Transform } from "node:stream";
import { pipeline } from "node:stream/promises";
import { retry, throttleAsync, sleep } from "./utils.js";
import { BUCKET, encodeStoragePath, loadCollectionDocuments, type ZipDocument } from "./collection-documents.js";

const SUPABASE_URL = process.env.SUPABASE_URL!;
const SERVICE_ROLE_KEY = process.env.SUPABASE_SERVICE_ROLE_KEY!;
const TEMP_DIR = "/tmp/zip-worker";
const HEARTBEAT_INTERVAL = 30_000;

let shuttingDown = false;
let currentJobId: string | null = null;

type ZipJob = {
  id: string;
  collection_id: string;
  attempts: number;
};

const supabase = createClient(SUPABASE_URL, SERVICE_ROLE_KEY, {
  auth: { persistSession: false },
}).schema("public");


async function heartbeat(jobId: string) {
  await supabase
    .from("zip_jobs")
    .update({
      updated_at: new Date().toISOString(),
    })
    .eq("id", jobId);
}

async function claimJob(): Promise<ZipJob | null> {
  if (shuttingDown) return null;

  const { data, error } = await supabase
    .rpc("claim_zip_job")
    .maybeSingle<ZipJob>();

  if (error) {
    console.error("Failed to claim job:", error);
    return null;
  }

  if (!data?.id) {
    return null;
  }

  return data;
}

async function updateProgress(
  jobId: string,
  processed: number,
  total: number
) {
  const progress =
    total === 0
      ? 0
      : Math.min(
        90,
        Math.floor((processed / total) * 90)
      );

  await supabase
    .from("zip_jobs")
    .update({
      processed_bytes: processed,
      total_bytes: total,
      progress,
      updated_at: new Date().toISOString(),
    })
    .eq("id", jobId);
}

async function failJob(jobId: string, collectionId: string, error: unknown) {
  const [jobResult, collectionResult] = await Promise.all([
    supabase.from("zip_jobs").update({
      status: "failed",
      last_error: String(error),
      updated_at: new Date().toISOString(),
    }).eq("id", jobId),
    supabase.from("document_collections").update({ zip_status: "failed" }).eq("id", collectionId),
  ]);
  if (jobResult.error) console.error("Could not mark ZIP job failed", jobResult.error);
  if (collectionResult.error) console.error("Could not mark collection ZIP failed", collectionResult.error);
}

async function completeJob(jobId: string) {
  const { error } = await supabase
    .from("zip_jobs")
    .update({
      status: "ready",
      stage: "completed",
      progress: 100,
      last_error: null,
      updated_at: new Date().toISOString(),
    })
    .eq("id", jobId);
  if (error) throw error;
}

async function appendDocument(
  archive: archiver.Archiver,
  document: ZipDocument,
  onProgress: (bytes: number) => void,
  signal: AbortSignal
): Promise<void> {
  const response = await fetch(
    `${SUPABASE_URL}/storage/v1/object/${document.bucket}/${encodeStoragePath(document.path)}`,
    {
      signal,
      headers: {
        Authorization: `Bearer ${SERVICE_ROLE_KEY}`,
      },
    }
  );

  if (!response.ok) {
    throw new Error(
      `Failed downloading '${document.path}'. Status: ${response.status}`
    );
  }

  if (!response.body) {
    throw new Error(
      `Storage returned an empty stream for '${document.path}'.`
    );
  }

  const nodeStream = Readable.fromWeb(response.body as ReadableStream<Uint8Array>);

  const progressStream = new Transform({
    transform(chunk, _, callback) {
      onProgress(chunk.length);
      callback(null, chunk);
    },
  });

  archive.append(progressStream, { name: document.zipPath });
  // Backpressure keeps each download bounded; pipeline propagates source
  // and transform failures instead of leaving an incomplete entry hanging.
  await pipeline(nodeStream, progressStream, { signal });
}

async function generateZip(job: ZipJob) {
  const startedAt = Date.now();
  const collectionId = job.collection_id;

  console.log(`[${job.id}] Generating ZIP for collection ${collectionId}`);
  const { error: processingError } = await supabase
    .from("document_collections")
    .update({ zip_status: "processing" })
    .eq("id", collectionId);
  if (processingError) throw processingError;

  const documents = await loadCollectionDocuments(supabase, collectionId);

  const totalBytes = documents.reduce((s, d) => s + d.size, 0);

  //
  // Preparing
  //
  await supabase
    .from("zip_jobs")
    .update({
      stage: "preparing",
      total_bytes: totalBytes,
      processed_bytes: 0,
      progress: 0,
      updated_at: new Date().toISOString(),
    })
    .eq("id", job.id);

  //
  // Create temp zip
  //
  const tempZip = path.join(TEMP_DIR, `${collectionId}.zip`);

  await fs.promises.rm(tempZip, {
    force: true,
  });

  const output = fs.createWriteStream(tempZip);

  const archive = archiver("zip", {
    zlib: {
      level: 9,
    },
  });

  const controller = new AbortController();
  // Register completion/error handling before the archive starts producing data.
  const outputDone = pipeline(archive, output);
  void outputDone.catch(() => controller.abort());

  archive.on("warning", (err) => {
    console.warn(err);
  });

  //
  // Heartbeat
  //
  const heartbeatTimer = setInterval(async () => {
    try {
      await heartbeat(job.id);
    } catch { }
  }, HEARTBEAT_INTERVAL);

  const throttledProgress = throttleAsync(
    (processed: number) =>
      updateProgress(job.id, processed, totalBytes),
    500
  );

  let processedBytes = 0;
  let archiveCompleted = false;

  try {
    //
    // Download + append
    //
    await supabase
      .from("zip_jobs")
      .update({
        stage: "downloading",
      })
      .eq("id", job.id);

    for (const document of documents) {
      await appendDocument(
        archive,
        document,
        (bytes) => {
          processedBytes += bytes;
          throttledProgress(processedBytes);
        },
        controller.signal
      );
    }

    //
    // Compress
    //
    await supabase
      .from("zip_jobs")
      .update({
        stage: "compressing",
      })
      .eq("id", job.id);

    await Promise.all([archive.finalize(), outputDone]);
    archiveCompleted = true;
    await throttledProgress.flush();

    //
    // Upload
    //
    await supabase
      .from("zip_jobs")
      .update({
        stage: "uploading",
        progress: 90,
      })
      .eq("id", job.id);

    const zipPath = `collections/${collectionId}.zip`;

    const zipStats = await fs.promises.stat(tempZip);

    await retry(async () => {
      const stream = fs.createReadStream(tempZip);

      const response = await fetch(
        `${SUPABASE_URL}/storage/v1/object/${BUCKET}/${zipPath}`,
        {
          method: "POST",
          headers: {
            Authorization: `Bearer ${SERVICE_ROLE_KEY}`,
            "Content-Type": "application/zip",
            "x-upsert": "true",
          },
          body: Readable.toWeb(stream),
          duplex: "half",
        } as RequestInit & { duplex: "half" | "full" }
      );

      if (!response.ok) {
        throw new Error(await response.text());
      }
    });

    //
    // Update collection
    //
    const { data: updatedCollection, error: collectionError } = await supabase
      .from("document_collections")
      .update({
        zip_status: "ready",
        zip_path: zipPath,
        zip_generated_at: new Date().toISOString(),
        zip_size: zipStats.size,
        documents_count: documents.length,
      })
      .eq("id", collectionId)
      .select("id")
      .maybeSingle();
    if (collectionError) throw collectionError;
    if (!updatedCollection) throw new Error("Collection no longer exists");

    //
    // Complete job
    //
    await completeJob(job.id);

    console.log(
      `[${job.id}] Finished in ${(
        (Date.now() - startedAt) /
        1000
      ).toFixed(1)}s`
    );
  } finally {
    clearInterval(heartbeatTimer);
    if (!archiveCompleted) {
      controller.abort();
      archive.abort();
      output.destroy();
      await outputDone.catch(() => {});
    }
    await throttledProgress.flush();
    await fs.promises.rm(tempZip, {
      force: true,
    });
  }
}

async function recoverStuckJobs() {
  await supabase.rpc("recover_stuck_zip_jobs");
}

function setupGracefulShutdown() {
  const shutdown = async (signal: string) => {
    console.log(`Received ${signal}, shutting down gracefully...`);
    shuttingDown = true;

    // If a job is running, mark it as stale-safe
    if (currentJobId) {
      await supabase
        .from("zip_jobs")
        .update({
          status: "running", // keep running; recovery will handle if needed
          updated_at: new Date().toISOString(),
        })
        .eq("id", currentJobId);
    }

    // Give streams time to flush
    setTimeout(() => {
      process.exit(0);
    }, 5000);
  };

  process.on("SIGTERM", shutdown);
  process.on("SIGINT", shutdown);
}

async function main() {
  while (!shuttingDown) {
    const job = await claimJob();

    if (!job) {
      await sleep(2000);
      continue;
    }

    currentJobId = job.id;

    try {
      await generateZip(job);
    } catch (err) {
      console.error(err);
      await failJob(job.id, job.collection_id, err);
    } finally {
      currentJobId = null;
    }
  }
}

await fs.promises.mkdir(TEMP_DIR, {
  recursive: true,
});

setupGracefulShutdown();
await recoverStuckJobs();
main();