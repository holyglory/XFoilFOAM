import { fork,type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { fileURLToPath } from "node:url";

export const LIVE_REPORT_ASSIST_SCOPE_LIMIT = 512;
export const LIVE_REPORT_ASSIST_UUID = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
export type LiveReportAssistOwner = { release(): Promise<void> };
export type LiveReportAssist = { acquire(id:string,signal:AbortSignal):Promise<LiveReportAssistOwner>;close():Promise<void> };
export type LiveReportAssistCommand =
  | { kind:"start";owner:string;executionId:string;jobIds:string[] }
  | { kind:"release";owner:string }
  | { kind:"stop" };
type Owner = {
  token:string;id:string;signal:AbortSignal;released:boolean;onAbort:()=>void;
  initialized:Promise<void>;remote:boolean;local?:LiveReportAssistOwner;release:()=>Promise<void>;
};
type Cycle = { owners:Set<Owner>;ids:string[];prepared:Promise<void>;closing?:Promise<void>;claimed:boolean;released:boolean };

/** One persistent child, exclusively driven by existing settlement owners.
 * Parent reservations cover the entire fixed active cohort, including jobs
 * with no report yet. No row, report, history or credential crosses IPC. */
export function createLiveReportAssistProcess(options: {
  signal:AbortSignal;
  claim():Promise<string[] | null>;
  release(ids:readonly string[]):void;
  fallback(id:string,signal:AbortSignal):LiveReportAssistOwner;
  entry?:URL;
}):LiveReportAssist {
  if(options.signal.aborted)return {acquire:async()=>({release:async()=>{}}),close:async()=>{}};
  let child:ChildProcess | undefined,ended=false,closing=false,failed=false;
  let cycle:Cycle | undefined,grace:ReturnType<typeof setTimeout> | undefined;
  let resolveClosed!:()=>void,resolveReady!:()=>void,rejectReady!:(error:Error)=>void;
  const closed=new Promise<void>(resolve=>{resolveClosed=resolve;});
  const ready=new Promise<void>((resolve,reject)=>{resolveReady=resolve;rejectReady=reject;});
  void ready.catch(()=>{});
  const pending=new Map<string,{resolve:()=>void;reject:(error:Error)=>void;timer:ReturnType<typeof setTimeout>}>();
  const failure=()=>new Error("Isolated live report assist unavailable");
  const releaseIds=(scope:Cycle)=>{
    if(scope.released || !scope.claimed)return;scope.released=true;options.release(scope.ids);
  };
  const reaped=()=>{
    if(ended)return;ended=true;clearTimeout(grace);clearTimeout(startup);
    // Exit/close, rather than a message or disconnect, is the fallback fence.
    // Any unknown last commit remains protected by the ordinary receipt CAS.
    if(cycle){
      releaseIds(cycle);
      if(!closing && !options.signal.aborted)for(const owner of cycle.owners)
        if(!owner.released && !owner.signal.aborted)owner.local??=options.fallback(owner.id,owner.signal);
    }
    rejectReady(failure());
    for(const request of pending.values()){clearTimeout(request.timer);request.reject(failure());}
    pending.clear();resolveClosed();
  };
  const stop=(reason:string)=>{
    if(ended)return;
    if(!failed && !closing)console.warn(JSON.stringify({component:"progressive-live-report-assist",result:"inline-fallback",reason}));
    failed=true;
    if(child){
      child.kill("SIGTERM");
      grace??=setTimeout(()=>child?.kill("SIGKILL"),5000);grace.unref?.();
    }else reaped();
  };
  const startup=setTimeout(()=>stop("startup"),30_000);startup.unref?.();
  try {
    child=fork(options.entry??new URL("./live-report-assist-worker.ts",import.meta.url),[],{
      cwd:fileURLToPath(new URL("../",import.meta.url)),execPath:"/usr/bin/python3",
      execArgv:["-B",fileURLToPath(new URL("./live-report-assist-exec.py",import.meta.url)),
        String(process.pid),process.execPath,"--import","tsx"],
      stdio:["ignore","inherit","inherit","ipc"],
    });
    child.once("close",reaped);
    child.once("error",()=>stop("process"));
    child.once("disconnect",()=>{if(!closing)stop("transport");});
    child.on("message",(value:unknown)=>{
      if(!value || typeof value!=="object")return stop("protocol");
      const message=value as {kind?:unknown;owner?:unknown};
      if(message.kind==="ready"){clearTimeout(startup);resolveReady();return;}
      if((message.kind!=="started" && message.kind!=="released") || typeof message.owner!=="string")
        return stop("protocol");
      const key=message.kind+":"+message.owner,request=pending.get(key);
      if(!request)return stop("protocol");
      pending.delete(key);clearTimeout(request.timer);request.resolve();
    });
  } catch {stop("spawn");}
  const request=async (command:Exclude<LiveReportAssistCommand,{kind:"stop"}>)=>{
    await ready;
    if(ended || failed || !child?.connected)throw failure();
    const key=(command.kind==="start"?"started":"released")+":"+command.owner;
    await new Promise<void>((resolve,reject)=>{
      const timer=setTimeout(()=>stop("drain"),30_000);timer.unref?.();
      pending.set(key,{resolve,reject,timer});
      child!.send(command,error=>{if(error)stop("transport");});
    });
  };
  const acquire=async(id:string,signal:AbortSignal):Promise<LiveReportAssistOwner>=>{
    if(signal.aborted || options.signal.aborted || closing)return {release:async()=>{}};
    if(cycle?.closing)await cycle.closing;
    if(signal.aborted || options.signal.aborted || closing)return {release:async()=>{}};
    if(!cycle){
      const scope:Cycle={owners:new Set(),ids:[],prepared:Promise.resolve(),claimed:false,released:false};
      cycle=scope;
      scope.prepared=(async()=>{
        if(ended)return;
        const ids=await options.claim();
        if(ids===null){stop("scope-overflow");await closed;return;}
        scope.ids=ids;scope.claimed=true;
        if(ended)releaseIds(scope);
      })();
    }
    const scope=cycle;
    const owner={} as Owner;
    owner.token=randomUUID();owner.id=id;owner.signal=signal;owner.released=false;owner.remote=false;
    let released:Promise<void> | undefined;
    owner.release=()=>released??=(async()=>{
      owner.released=true;signal.removeEventListener("abort",owner.onAbort);
      // Remove only after initialization, so the first acquisition cannot
      // drop its reservations while the child is still accepting the start.
      await owner.initialized;
      const drain=async()=>{
        if(owner.local)await owner.local.release();
        else if(owner.remote && !ended){try {await request({kind:"release",owner:owner.token});}catch {stop("transport");await closed;}}
      };
      scope.owners.delete(owner);
      if(!scope.owners.size){
        scope.closing=(async()=>{await drain();releaseIds(scope);if(cycle===scope)cycle=undefined;})();
        await scope.closing;
      }else await drain();
    })();
    owner.onAbort=()=>{void owner.release();};scope.owners.add(owner);
    signal.addEventListener("abort",owner.onAbort,{once:true});
    owner.initialized=(async()=>{
      try {
        await scope.prepared;
        if(!ended && !owner.released && !signal.aborted && !closing){
          owner.remote=true;await request({kind:"start",owner:owner.token,executionId:id,jobIds:scope.ids});
        }
      } catch {stop("transport");await closed;}
      if(ended && !closing && !owner.released && !signal.aborted)owner.local??=options.fallback(id,signal);
    })();
    await owner.initialized;
    return {release:owner.release};
  };
  const close=async()=>{
    closing=true;
    const draining=cycle?[...cycle.owners].map(owner=>owner.release()):[];
    stop("shutdown");await closed;await Promise.all(draining);
    options.signal.removeEventListener("abort",onAbort);
  };
  const onAbort=()=>{void close();};
  options.signal.addEventListener("abort",onAbort,{once:true});
  if(options.signal.aborted)void close();
  return {acquire,close};
}
