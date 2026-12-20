import { CRC32C,type File,type Storage } from "@google-cloud/storage";
import { readFile } from "node:fs/promises";
import { Readable } from "node:stream";
import { expect } from "vitest";
import type { DB } from "@aerodb/db/client";
import { sql } from "drizzle-orm";
import { archiveProgressiveReportBatch } from "../src/progressive-report-archive-service";
import { ProgressiveReportArchiveStore } from "../src/progressive-report-archive-store";

/** Substitute only the GCS SDK boundary. The production writer, compressed
 * readback, SQL compaction, native catalogs and generation-pinned reader run. */
export function exhaustedClaimsArchiveObjects(bucket="exhausted-claims-archive-test") {
  const objects = new Map<string,{ bytes:Buffer; metadata:Record<string,any> }>();
  const reads: string[] = [];
  const streams: Readable[] = [];
  let onRead: ((key:string) => void) | undefined;
  let stall = false;
  const generation = "9007199254740993123";
  const storage = { bucket: (name:string) => {
    expect(name).toBe(bucket);
    return {
      upload: async (path:string,options: { destination:string;metadata:Record<string,unknown> }) => {
        if (objects.has(options.destination)) throw Object.assign(new Error("exists"),{code:412});
        const bytes=await readFile(path),crc=new CRC32C();
        crc.update(bytes);
        objects.set(options.destination,{ bytes,metadata:{ ...options.metadata,generation,crc32c:crc.toString(),size:String(bytes.length) } });
        return [];
      },
      file: (key:string,options?: { generation?:string }) => {
        const interceptors: File["interceptors"] = [];
        const current = () => {
          const entry=objects.get(key);
          if (!entry) throw Object.assign(new Error("missing fixture object"),{code:404});
          if (options?.generation) {
            let request: Parameters<File["interceptors"][number]["request"]>[0] = { uri:"fixture",qs:{generation:Number(options.generation)} };
            for (const interceptor of interceptors) request=interceptor.request(request);
            expect(request.qs.generation).toBe(generation);
            if (request.qs.generation!==entry.metadata.generation) throw new Error("fixture generation differs");
          }
          return entry;
        };
        return { interceptors,getMetadata:async () => [current().metadata],
          createReadStream: (settings:{validation?:string;decompress?:boolean}) => {
            expect(options?.generation).toBe(generation);
            expect(settings).toEqual({validation:"crc32c",decompress:false});
            const entry=current();
            reads.push(key);
            const stream=stall ? new Readable({read(){}}) : Readable.from([entry.bytes]);
            streams.push(stream);
            onRead?.(key);
            return stream;
          } };
      },
    };
  } } as unknown as Storage;
  return { bucket,storage,objects,reads,streams,
    onRead: (handler?: (key:string) => void) => { onRead=handler; },
    stall: (value:boolean) => { stall=value; },
    async archive(db:DB,jobs:readonly string[]) {
      const store=new ProgressiveReportArchiveStore(bucket,undefined,storage);
      for (const job of jobs) {
        const [before]=await db.execute(sql`SELECT count(*)::integer AS n FROM progressive_remote_reports WHERE sim_job_id=${job}::uuid`);
        expect(Number(before.n)).toBeGreaterThan(0);
        expect(await archiveProgressiveReportBatch(db,"remote",job,store.putFile.bind(store))).toBe(Number(before.n));
      }
      expect(await db.execute(sql`SELECT sequence FROM progressive_remote_reports WHERE
        sim_job_id IN (${sql.join(jobs.map(id => sql`${id}::uuid`),sql`,`)}) AND (archive_bundle_id IS NULL OR archived_at IS NULL)`)).toEqual([]);
    },
  };
}
