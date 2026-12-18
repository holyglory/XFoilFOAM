import { createClient } from "@aerodb/db/client";
import { pathToFileURL } from "node:url";
import {
  putWorkerOriginalMediaCustody,
  verifyWorkerOriginalMediaCustody,
} from "./original-media-custody-client";

// One private stdin request and one bounded JSON receipt. Credentials stay in
// the existing server-side worker configuration and are never output.
export async function originalMediaCustodyCli() {
  let text = "";
  for await (const chunk of process.stdin) {
    text += String(chunk);
    if (Buffer.byteLength(text) > 32_768)
      throw Error("Original media custody request is oversized");
  }
  const request = JSON.parse(text);
  const client = createClient({ max: 1 });
  try {
    if (
      request.operation === "put" &&
      typeof request.mediaRoot === "string" &&
      typeof request.executionId === "string" &&
      typeof request.mediaId === "string"
    )
      return await putWorkerOriginalMediaCustody(
        client.db,
        request.mediaRoot,
        request.executionId,
        request.mediaId,
      );
    if (request.operation === "verify" && request.receipt)
      return await verifyWorkerOriginalMediaCustody(client.db, request.receipt);
    throw Error("Unknown original media custody operation");
  } finally {
    await client.sql.end({ timeout: 1 });
  }
}
if (
  process.argv[1] &&
  import.meta.url === pathToFileURL(process.argv[1]).href
) {
  try {
    process.stdout.write(
      JSON.stringify(await originalMediaCustodyCli()) + "\n",
    );
  } catch {
    process.stderr.write(
      "Original media custody failed; no local media was removed.\n",
    );
    process.exitCode = 1;
  }
}
