import { writeFileSync,readFileSync } from "node:fs";
import { createLiveReportAssistProcess } from "../src/live-report-assist-process.ts";
const root=new AbortController();
const blocked=process.env.LIVE_ASSIST_TEST_BLOCKED==="1";
const assist=createLiveReportAssistProcess({signal:root.signal,claim:async()=>[],release:()=>{},
  fallback:()=>({release:async()=>{}}),
  ...(blocked?{entry:new URL("./live-report-assist-peer.mjs",import.meta.url)}:{})});
await assist.acquire(blocked?"00000000-0000-4000-8000-000000000004":"00000000-0000-4000-8000-000000000001",root.signal);
const children=readFileSync(`/proc/${process.pid}/task/${process.pid}/children`,"utf8").trim();
const child=children.split(/\s+/).map(Number).find(pid=>{
  try{return readFileSync(`/proc/${pid}/cmdline`,"utf8").includes(blocked?"live-report-assist-peer.mjs":"live-report-assist-worker.ts");}catch{return false;}
});
writeFileSync(process.env.LIVE_ASSIST_TEST_EVENTS,JSON.stringify({parent:process.pid,child}));
process.send({kind:"ready"});
process.on("disconnect",()=>{});
