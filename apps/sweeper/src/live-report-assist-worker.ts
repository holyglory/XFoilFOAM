import { installProgressiveReportArchiveReader } from "@aerodb/db/progressive-report-reader";
import { installProgressiveRetentionReader } from "@aerodb/db/progressive-remote-retention";
import type { DB } from "@aerodb/db";
import { configuredDeploymentRole,makeIsolatedDatabase } from "./config";
import { sweeperAttemptArchiveReader } from "./attempt-evidence-consumer-reader";
import { ProgressiveReportArchiveStore } from "./progressive-report-archive-store";
import { scheduleLiveReportLane } from "./progressive-remote-progress";
import { LIVE_REPORT_ASSIST_SCOPE_LIMIT,LIVE_REPORT_ASSIST_UUID,type LiveReportAssistCommand,type LiveReportAssistOwner } from "./live-report-assist-process";
import { pathToFileURL } from "node:url";
import { resolve } from "node:path";

/** Message-driven only. No listener, terminal selector, settlement or scheduler. */
export async function serveLiveReportAssist(db:DB,signal:AbortSignal,
  port:Pick<NodeJS.Process,"on"|"off"|"send"|"connected">=process) {
  const owners=new Map<string,{controller:AbortController;lane:LiveReportAssistOwner}>();
  let cohort:string[] | undefined;
  let accepting=true,commands=Promise.resolve();
  let finish!:()=>void;
  const stopped=new Promise<void>(done=>{finish=()=>{accepting=false;done();};});
  const send=(value:object)=>{
    if(!accepting || !port.connected)return finish();
    port.send!(value,error=>{if(error)finish();});
  };
  const release=async(token:string)=>{
    const owner=owners.get(token);
    if(!owner)throw Error("Unknown live report assist owner");
    owners.delete(token);owner.controller.abort();await owner.lane.release();
    if(!owners.size)cohort=undefined;
    send({kind:"released",owner:token});
  };
  const message=(value:unknown)=>{
    // The last release may be awaiting a database round. A following start
    // must not join its already-aborted flight before that flight is gone.
    commands=commands.then(async()=>{
      if(!accepting)return;
      if(!value || typeof value!=="object")throw Error("Invalid assist command");
      const command=value as LiveReportAssistCommand;
      if(command.kind==="stop")return finish();
      if(!LIVE_REPORT_ASSIST_UUID.test(command.owner))throw Error("Invalid assist owner");
      if(command.kind==="release")return release(command.owner);
      if(command.kind!=="start" || !LIVE_REPORT_ASSIST_UUID.test(command.executionId) ||
        !Array.isArray(command.jobIds) || command.jobIds.length>LIVE_REPORT_ASSIST_SCOPE_LIMIT ||
        command.jobIds.some(id=>!LIVE_REPORT_ASSIST_UUID.test(id)) || new Set(command.jobIds).size!==command.jobIds.length ||
        owners.has(command.owner) || owners.size>=32 || (cohort && JSON.stringify(cohort)!==JSON.stringify(command.jobIds)))
        throw Error("Invalid bounded assist scope");
      cohort??=command.jobIds;
      const controller=new AbortController();
      const lane=scheduleLiveReportLane(db,command.executionId,controller.signal,cohort);
      owners.set(command.owner,{controller,lane});
      send({kind:"started",owner:command.owner});
    }).catch(finish);
  };
  const abort=()=>finish();
  port.on("message",message);signal.addEventListener("abort",abort,{once:true});
  if(signal.aborted)finish();else send({kind:"ready"});
  try {await stopped;}
  finally {
    port.off("message",message);signal.removeEventListener("abort",abort);
    for(const owner of owners.values())owner.controller.abort();
    await Promise.all([commands,...[...owners.values()].map(owner=>owner.lane.release())]);
  }
}

if(process.argv[1] && import.meta.url===pathToFileURL(resolve(process.argv[1])).href){
  if(configuredDeploymentRole()!=="hub" || !process.send || !process.connected)
    throw Error("Live report assist requires its connected hub owner");
  const bucket=process.env.AIRFOILFOAM_EVIDENCE_BUCKET;
  if(bucket)installProgressiveReportArchiveReader(new ProgressiveReportArchiveStore(bucket));
  installProgressiveRetentionReader(sweeperAttemptArchiveReader());
  const stop=new AbortController();
  let grace:ReturnType<typeof setTimeout> | undefined;
  const abort=()=>{
    stop.abort();
    // The parent cannot reap us after it has died. Bound our own drain too.
    grace??=setTimeout(()=>process.exit(1),5000);grace.unref?.();
  };
  for(const event of ["SIGTERM","SIGINT","disconnect"] as const)process.once(event,abort);
  const live=makeIsolatedDatabase(1);
  try {await serveLiveReportAssist(live.db,stop.signal);}
  finally {
    await live.sql.end({timeout:2});
    for(const event of ["SIGTERM","SIGINT","disconnect"] as const)process.off(event,abort);
    clearTimeout(grace);if(process.connected)process.disconnect();
  }
}
