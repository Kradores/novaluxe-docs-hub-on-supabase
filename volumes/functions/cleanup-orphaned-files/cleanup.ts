import type { SupabaseClient } from "@supabase/supabase-js";

type TableRef = {
  table: string;
  column: string;
};

type ReferenceRow = { id: string; [key: string]: string };

export const BUCKETS: Record<string, TableRef[]> = {
  documents: [
    { table: "document_collections", column: "zip_path" },
    { table: "worker_documents", column: "file_path" },
    { table: "company_documents", column: "file_path" },
    { table: "machinery_documents", column: "file_path" },
  ],
  "collection-uploaded-documents": [
    { table: "collection_uploaded_documents", column: "file_path" },
  ],
  "worker-photos": [{ table: "workers", column: "photo_path" }],
};

const PAGE_SIZE = 500;

type StorageFile = {
  path: string;
  updatedAt: number;
};

type CleanupOptions = {
  now: number;
  minAgeMs: number;
  maxDeletions: number;
  dryRun: boolean;
};

export type CleanupCounts = {
  scanned: number;
  orphaned: number;
  deleted: number;
};

// Every reference table has a UUID primary key. Keyset pagination avoids
// shifting offsets when rows are deleted. Read until an empty page, because
// PostgREST can impose a lower limit than PAGE_SIZE.
const collectReferencedPaths = async (
  supabase: SupabaseClient,
  references: TableRef[],
): Promise<Set<string>> => {
  const paths = new Set<string>();

  for (const { table, column } of references) {
    let lastId: string | undefined;
    while (true) {
      const query = supabase
        .from(table)
        .select<string, ReferenceRow>(`id,${column}`)
        .not(column, "is", null)
        .order("id", { ascending: true })
        .limit(PAGE_SIZE);

      const { data, error } = await (lastId ? query.gt("id", lastId) : query);

      if (error || !data) {
        throw new Error(`Could not read references from ${table}: ${error?.message ?? "No data"}`);
      }
      if (data.length === 0) break;

      for (const row of data) {
        if (typeof row[column] !== "string") {
          throw new Error(`Invalid reference in ${table}.`);
        }
        paths.add(row[column]);
      }

      const nextId = data[data.length - 1].id;
      if (!nextId || nextId === lastId) {
        throw new Error(`Reference pagination did not advance for ${table}.`);
      }
      lastId = nextId;
    }
  }

  return paths;
};

const listAllFiles = async (
  supabase: SupabaseClient,
  bucket: string,
  prefix = "",
): Promise<StorageFile[]> => {
  const results: StorageFile[] = [];
  let offset = 0;

  while (true) {
    const { data, error } = await supabase.storage.from(bucket).list(prefix, {
      limit: PAGE_SIZE,
      offset,
      sortBy: { column: "name", order: "asc" },
    });

    if (error || !data) {
      throw new Error(`Could not list ${bucket}/${prefix}: ${error?.message ?? "No data"}`);
    }
    if (data.length === 0) break;

    for (const item of data) {
      const fullPath = prefix ? `${prefix}/${item.name}` : item.name;
      if (item.id === null) {
        results.push(...await listAllFiles(supabase, bucket, fullPath));
      } else {
        results.push({
          path: fullPath,
          updatedAt: new Date(item.updated_at).getTime(),
        });
      }
    }

    offset += data.length;
  }

  return results;
};

export const cleanupBucket = async (
  supabase: SupabaseClient,
  bucket: string,
  options: CleanupOptions,
): Promise<CleanupCounts> => {
  const references = BUCKETS[bucket];
  if (!references) throw new Error(`Unknown bucket: ${bucket}`);

  // Complete both reads successfully before any deletion. Listing first also
  // makes the reference scan closer to the point of deletion.
  const files = await listAllFiles(supabase, bucket);
  const referencedPaths = await collectReferencedPaths(supabase, references);
  const orphaned = files
    .filter((file) => !referencedPaths.has(file.path))
    .filter((file) => options.now - file.updatedAt >= options.minAgeMs)
    .slice(0, options.maxDeletions);

  let deleted = 0;
  if (!options.dryRun && orphaned.length > 0) {
    const { data, error } = await supabase.storage
      .from(bucket)
      .remove(orphaned.map((file) => file.path));

    if (error || !data) {
      throw new Error(`Could not remove files in ${bucket}: ${error?.message ?? "No data"}`);
    }
    deleted = data.length;
  }

  return { scanned: files.length, orphaned: orphaned.length, deleted };
};
