export const BUCKET = "documents";
export const UPLOADED_BUCKET = "collection-uploaded-documents";

export type ZipDocument = {
  bucket: typeof BUCKET | typeof UPLOADED_BUCKET;
  path: string;
  zipPath: string;
  size: number;
};

type ManifestClient = {
  rpc: (
    name: "get_collection_document_manifest",
    args: { p_collection_id: string },
  ) => PromiseLike<{ data: unknown; error: unknown }>;
};

const safeSegment = (value: string, fallback: string): string => {
  let name = value.normalize("NFC")
    .replace(/[\/\\?%*:|"<>\u0000-\u001f\u007f]/g, "-")
    .trim()
    .replace(/[. ]+$/g, "");
  if (!name || name === "." || name === "..") name = fallback;
  if (/^(con|prn|aux|nul|com[1-9]|lpt[1-9])(?:\.|$)/i.test(name)) name = `_${name}`;
  return name;
};

const splitExtension = (name: string): [string, string] => {
  const extension = name.match(/\.[a-z0-9]{1,16}$/i)?.[0] ?? "";
  return [extension ? name.slice(0, -extension.length) : name, extension];
};

// Reserve names case-insensitively, including on Windows extraction. Each
// distinct owner/type ID gets a distinct folder even if its name is identical
// or sanitizes to the same label. Existing unique names keep their old layout.
const createPathAllocator = () => {
  const occupied = new Map<string, Set<string>>();
  const folders = new Map<string, string>();

  const allocate = (parent: string, name: string, isFile: boolean): string => {
    const used = occupied.get(parent) ?? new Set<string>();
    occupied.set(parent, used);
    const [stem, extension] = isFile ? splitExtension(name) : [name, ""];
    const limit = isFile ? 200 : 100;

    let index = 1;
    while (true) {
      const suffix = index === 1 ? "" : ` (${index})`;
      const base = stem.slice(0, limit - suffix.length - extension.length).replace(/[. ]+$/g, "") || "document";
      // Truncation can expose a reserved name; normalize the final segment too.
      const candidate = safeSegment(`${base}${suffix}${extension}`, "document");
      const key = candidate.toLowerCase();
      if (!used.has(key)) {
        used.add(key);
        return `${parent}/${candidate}`;
      }
      index++;
    }
  };

  return {
    folder(parent: string, id: string, name: string) {
      const key = JSON.stringify([parent, id]);
      const existing = folders.get(key);
      if (existing) return existing;
      const folder = allocate(parent, safeSegment(name, "unnamed"), false);
      folders.set(key, folder);
      return folder;
    },
    file(parent: string, name: string) {
      return allocate(parent, safeSegment(name, "document"), true);
    },
  };
};

const isText = (value: unknown): value is string => typeof value === "string" && value.length > 0;

// Encode the object path segment by segment, preserving storage hierarchy.
// Reject ambiguous traversal segments rather than letting fetch normalize them.
export const encodeStoragePath = (objectPath: string) => {
  const segments = objectPath.split("/");
  if (segments.some((segment) => !segment || segment === "." || segment === "..")) {
    throw new Error("Invalid storage object path");
  }
  return segments.map(encodeURIComponent).join("/");
};

export const buildZipDocuments = (manifest: unknown): ZipDocument[] => {
  if (!Array.isArray(manifest)) throw new Error("Invalid collection document manifest");
  const allocator = createPathAllocator();
  const documents: ZipDocument[] = [];

  for (const value of manifest) {
    if (!value || typeof value !== "object") throw new Error("Invalid manifest document");
    const row = value as Record<string, unknown>;
    if (!isText(row.id) || !isText(row.file_name) || !isText(row.file_path) ||
        typeof row.file_size !== "number" || !Number.isSafeInteger(row.file_size) || row.file_size < 0) {
      throw new Error("Invalid manifest document metadata");
    }
    encodeStoragePath(row.file_path);

    let folder: string;
    let bucket: ZipDocument["bucket"] = BUCKET;
    if (row.category === "attachment") {
      bucket = UPLOADED_BUCKET;
      folder = "uploaded-documents";
    } else {
      if (!isText(row.document_type_id) || !isText(row.document_type_name)) {
        throw new Error("Invalid manifest document type");
      }
      if (row.category === "company") {
        folder = allocator.folder("company-documents", row.document_type_id, row.document_type_name);
      } else if (row.category === "worker" || row.category === "machinery") {
        if (!isText(row.entity_id) || !isText(row.entity_name)) throw new Error("Invalid manifest document owner");
        const group = allocator.folder(
          row.category === "worker" ? "workers" : "machinery",
          row.entity_id,
          row.entity_name,
        );
        folder = allocator.folder(group, row.document_type_id, row.document_type_name);
      } else {
        throw new Error("Unknown collection document category");
      }
    }
    documents.push({
      bucket,
      path: row.file_path,
      zipPath: allocator.file(folder, row.file_name),
      size: row.file_size,
    });
  }

  return documents;
};

export const loadCollectionDocuments = async (client: ManifestClient, collectionId: string): Promise<ZipDocument[]> => {
  const { data, error } = await client.rpc("get_collection_document_manifest", {
    p_collection_id: collectionId,
  });
  if (error) throw error;
  const documents = buildZipDocuments(data);
  if (!documents.length) throw new Error("Collection contains no valid documents.");
  return documents;
};
