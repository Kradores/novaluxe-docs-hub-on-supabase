import assert from "node:assert/strict";
import { test } from "node:test";

import { buildZipDocuments, encodeStoragePath, loadCollectionDocuments } from "./collection-documents.ts";
import { throttleAsync } from "./utils.ts";

const row = (overrides = {}) => ({
  category: "machinery", id: "document-1", entity_id: "machine-1", entity_name: "Excavator",
  document_type_id: "type-1", document_type_name: "Insurance",
  file_name: "insurance.pdf", file_path: "machinery/id/type/insurance.pdf", file_size: 11,
  ...overrides,
});

test("machinery-only manifest uses the documents bucket and machinery folders", () => {
  assert.deepEqual(buildZipDocuments([row()]), [{
    bucket: "documents", path: "machinery/id/type/insurance.pdf",
    zipPath: "machinery/Excavator/Insurance/insurance.pdf", size: 11,
  }]);
});

test("mixed manifest keeps legacy company/worker/attachment paths and sums all sizes", () => {
  const documents = buildZipDocuments([
    row({ category: "company", file_name: "policy.pdf", file_path: "company/policy.pdf", file_size: 12 }),
    row({ category: "worker", entity_name: "Ana", file_name: "cert.pdf", file_path: "workers/cert.pdf", file_size: 13 }),
    row(),
    row({ category: "attachment", file_name: "extra.pdf", file_path: "attachments/id/extra.pdf", file_size: 14 }),
  ]);
  assert.deepEqual(documents.map((doc) => doc.zipPath), [
    "company-documents/Insurance/policy.pdf",
    "workers/Ana/Insurance/cert.pdf",
    "machinery/Excavator/Insurance/insurance.pdf",
    "uploaded-documents/extra.pdf",
  ]);
  assert.deepEqual(documents.map((doc) => doc.bucket), ["documents", "documents", "documents", "collection-uploaded-documents"]);
  assert.equal(documents.reduce((sum, doc) => sum + doc.size, 0), 50);
});

test("attachment-only collection does not require any catalog documents", () => {
  assert.deepEqual(buildZipDocuments([row({ category: "attachment", file_name: "a.pdf", file_path: "attachments/a.pdf" })]), [{
    bucket: "collection-uploaded-documents", size: 11, path: "attachments/a.pdf", zipPath: "uploaded-documents/a.pdf",
  }]);
});

test("same machine names and sanitized collisions create distinct stable owner folders", () => {
  const documents = buildZipDocuments([
    row({ entity_name: "Crane/A" }),
    row({ entity_id: "machine-2", entity_name: "Crane-A" }),
    row({ entity_id: "machine-3", entity_name: "crane-a" }),
    row({ entity_name: "Crane/A", document_type_id: "type-2", document_type_name: "Manual", file_name: "manual.pdf" }),
  ]);
  assert.deepEqual(documents.map((doc) => doc.zipPath), [
    "machinery/Crane-A/Insurance/insurance.pdf",
    "machinery/Crane-A (2)/Insurance/insurance.pdf",
    "machinery/crane-a (3)/Insurance/insurance.pdf",
    "machinery/Crane-A/Manual/manual.pdf",
  ]);
});

test("same-name type folders and file names cannot overwrite another entry", () => {
  const documents = buildZipDocuments([
    row({ document_type_name: "Type/A", file_name: "File.pdf" }),
    row({ document_type_name: "Type/A", file_name: "file.pdf" }),
    row({ document_type_name: "Type/A", file_name: "file (2).pdf" }),
    row({ document_type_id: "type-2", document_type_name: "Type-A", file_name: "File.pdf" }),
  ]);
  const paths = documents.map((doc) => doc.zipPath);
  assert.deepEqual(paths, [
    "machinery/Excavator/Type-A/File.pdf",
    "machinery/Excavator/Type-A/file (2).pdf",
    "machinery/Excavator/Type-A/file (2) (2).pdf",
    "machinery/Excavator/Type-A (2)/File.pdf",
  ]);
  assert.equal(new Set(paths.map((path) => path.toLowerCase())).size, paths.length);
});

test("archive segments cannot traverse folders or use Windows reserved names", () => {
  const [doc] = buildZipDocuments([row({ entity_name: "..", document_type_name: "CON", file_name: "../NUL.pdf" })]);
  assert.equal(doc.zipPath, "machinery/unnamed/_CON/..-NUL.pdf");
  const [reserved] = buildZipDocuments([row({ category: "attachment", file_name: "NUL.pdf" })]);
  assert.equal(reserved.zipPath, "uploaded-documents/_NUL.pdf");
  assert.ok(doc.zipPath.split("/").every((part) => part && part !== "." && part !== ".."));
});

test("long filenames retain their extension and collision suffixes", () => {
  const name = "x".repeat(240) + ".pdf";
  const docs = buildZipDocuments([row({ file_name: name }), row({ file_name: name })]);
  for (const doc of docs) {
    const file = doc.zipPath.split("/").at(-1);
    assert.ok(file.length <= 200);
    assert.ok(file.endsWith(".pdf"));
  }
  assert.ok(docs[1].zipPath.endsWith(" (2).pdf"));
});

test("storage object paths are encoded without modifying their hierarchy", () => {
  assert.equal(encodeStoragePath("machinery/id/A B#?.pdf"), "machinery/id/A%20B%23%3F.pdf");
  for (const path of ["", "/a", "a//b", "a/../b", "a/./b"]) {
    assert.throws(() => encodeStoragePath(path), /Invalid storage object path/);
  }
});

test("malformed manifests fail closed rather than silently omit documents", () => {
  for (const manifest of [null, {}, [null], [row({ category: "bad" })], [row({ file_size: -1 })], [row({ file_path: null })], [row({ entity_id: null })], [row({ document_type_name: null })]]) {
    assert.throws(() => buildZipDocuments(manifest));
  }
});

test("worker loads the collection-ID manifest once; failure or empty data stops generation", async () => {
  const calls = [];
  const client = {
    async rpc(name, args) {
      calls.push([name, args]);
      return { data: [row()], error: null };
    },
  };
  const documents = await loadCollectionDocuments(client, "collection-id");
  assert.equal(documents.length, 1);
  assert.deepEqual(calls, [["get_collection_document_manifest", { p_collection_id: "collection-id" }]]);
  await assert.rejects(() => loadCollectionDocuments({ rpc: async () => ({ data: [], error: null }) }, "id"), /no valid documents/);
  await assert.rejects(() => loadCollectionDocuments({ rpc: async () => ({ data: null, error: new Error("database failure") }) }, "id"), /database failure/);
});

test("progress writes are serialized and final flush cannot overwrite a later ready state", async () => {
  const calls = [];
  let release;
  const first = new Promise((resolve) => { release = resolve; });
  const throttled = throttleAsync(async (value) => {
    calls.push(["start", value]);
    if (value === 1) await first;
    calls.push(["end", value]);
  }, 1000);
  throttled(1);
  await Promise.resolve();
  throttled(2);
  throttled(3);
  const flushed = throttled.flush();
  assert.deepEqual(calls, [["start", 1]]);
  release();
  await flushed;
  assert.deepEqual(calls, [["start", 1], ["end", 1], ["start", 3], ["end", 3]]);
  await throttled.flush();
  assert.equal(calls.length, 4);
});
