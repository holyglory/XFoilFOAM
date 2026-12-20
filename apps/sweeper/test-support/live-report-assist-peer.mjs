import { appendFileSync } from "node:fs";
const record=value=>appendFileSync(process.env.LIVE_ASSIST_TEST_EVENTS,JSON.stringify({pid:process.pid,...value})+"\n");
const owners=new Set();
process.send({kind:"ready"});
process.on("message",message=>{
  record(message);
  if(message.kind==="start"){
    owners.add(message.owner);
    if(message.executionId.endsWith("0003"))process.on("SIGTERM",()=>{});
    process.send({kind:"started",owner:message.owner});
    if(message.executionId.endsWith("0002"))setTimeout(()=>process.exit(17),25);
    if(message.executionId.endsWith("0004")){
      const until=Date.now()+30_000;while(Date.now()<until)JSON.parse('{"cpu":[1,2,3,4]}');
    }
  }else if(message.kind==="release"){
    owners.delete(message.owner);process.send({kind:"released",owner:message.owner});
  }
});
