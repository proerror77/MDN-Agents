import test from 'node:test';
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { chmodSync, mkdtempSync, readFileSync, realpathSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { cycle } from './evolve-process-cycle.mjs';

async function fixture(t) {
  const dir = realpathSync(mkdtempSync(join(tmpdir(), 'mdn-cycle-')));
  const file = join(dir,'cycle.json');
  const env = { EVOLVE_AGENTS_TOKEN: randomUUID(), EVOLVE_FOUNDRY_TOKEN: randomUUID() };
  const calls = [];
  const pin = { workflowId:randomUUID(),baseRevision:1,expectedGeneration:'1' };
  const proof = {receiptId:randomUUID(),receiptDigest:'d'.repeat(64)};
  const release = 'e'.repeat(64);
  const digest = 'a'.repeat(64);
  const cursor = randomUUID();
  const target = { ...pin, release, cases:['train','holdout'].map(split=>({
    split,name:split,object:{type:'Record',id:randomUUID()},revision:1,assertions:[{property:'status',equals:'triaged'}]
  })) };
  const finding = {...pin,issues:[{kind:'retried',count:1}],priority:2,variants:[{name:'short'}],attribution:{status:'verified'}};
  const responses = {
    diagnose: body => ({ ontology:'Test',release,nextCursor:body.cursor?null:cursor,
      workflows:body.cursor?[finding]:[{...finding,workflowId:cursor, priority:1}]}),
    trial: () => ({...proof, status:'replay_only',winner:'short',baselineExecutionFailed:false,
      proposal:{...pin,receiptId:proof.receiptId,variant:'short'}}),
    identity: () => ({owner:'operator'}),
    get_workflow_graph_receipt: () => ({...proof, workflowId:pin.workflowId, baseRevision:1,
      publicationGeneration:'1', owner:'org:team',actorOwner:'operator',ontology:'Test',release,
      variants:[{name:'short',candidateBodyDigest:digest}]}),
    promote_workflow_graph: body => ({...body,...proof, generation:'2', publisher:'operator', approvedBy:'independent',
      release, bodyDigest:digest}),
    followup: () => ({receiptId:proof.receiptId,status:'replay_only'}),
  };
  const server = createServer(async (req,res)=>{
    let raw = '';
    for await (const part of req) raw += part;
    const method = req.url.split('/').at(-1);
    const body = raw ? JSON.parse(raw) : undefined;
    calls.push({method,body,headers:req.headers});
    const response = await responses[method](body);
    if (response === undefined) return res.destroy();
    if (response.redirect) {
      res.writeHead(307,{location:'/unexpected'});return res.end();
    }
    res.setHeader('content-type','application/json');
    res.end(JSON.stringify(response));
  }).listen(0,'127.0.0.1');
  await once(server,'listening');
  t.after(()=>{server.close();server.closeAllConnections();rmSync(dir,{recursive:true,force:true});});
  const origin = 'http://127.0.0.1:'+server.address().port;
  const config = {agentsOrigin:origin,subject:'operator',mcpServerId:randomUUID(),ontology:'Test',targets:[target]};
  const automatic = {foundryOrigin:origin,actor:'operator',organization:'team',approvedBy:'independent',variant:'short',
    expiresAt:new Date(Date.now()+3600000).toISOString(),candidateBodyDigest:digest};
  const save = () => writeFileSync(file,JSON.stringify(config),{mode:0o600});
  const run = () => {save();return cycle(file,env);};
  const count = name => calls.filter(c=>c.method===name).length;
  const state = () => readFileSync(join(dir,'evolve-process.sqlite')).toString('latin1');
  return {file,config,automatic,target,run,count,state,env,finding,proof,calls,responses};
}

test('discovery ranks across all pages and rejects inconsistent pages before execution',async t=>{
  const f=await fixture(t);
  f.config.targets=[];
  const result=await f.run();
  assert.deepEqual(result.workflows.map(w=>w.priority),[2,1]);
  assert.equal(f.count('trial'),0);
  const read=f.responses.diagnose;
  f.config.targets=[f.target];
  f.responses.diagnose = body => read({});
  await assert.rejects(f.run(), /diagnosis|cursor/);
  f.responses.diagnose = body => body.cursor?{...read(body),release:'b'.repeat(64)}:read(body);
  await assert.rejects(f.run(), /diagnosis/);
  assert.equal(f.count('trial'),0);
});

test('default review retains a receipt without publication and follows a later generation',async t=>{
  const f=await fixture(t);
  f.target.guard_candidates=[{step:'First',property:'status',equals:'new'}];
  const first=await f.run();
  assert.equal(first.workflows[0].outcome,'replay_only');
  assert.deepEqual(f.calls.find(c=>c.method==='trial').body.guard_candidates,f.target.guard_candidates);
  f.finding.baseRevision=4;
  f.finding.expectedGeneration='2';
  f.responses.followup=()=>({receiptId:f.proof.receiptId,publicationGeneration:'2',status:'improved',pairedObjects:3,consumedRuns:3});
  const next=await f.run();
  assert.equal(next.workflows[0].outcome,'improved');
  assert.equal(f.count('trial'),1);
  assert.equal(f.count('promote_workflow_graph'),0);
  for(const value of [...Object.values(f.env),f.target.cases[0].object.id]) {
    assert(!f.state().includes(value));
    assert(!JSON.stringify(first).includes(value));
  }
});

test('explicit policy uses the organization and separate credentials and dispatches only once',async t=>{
  const f=await fixture(t);
  f.target.automatic=f.automatic;
  f.target.variants=[{name:'short',steps:[{name:'A',action:'Stamp',input:{}}]}];
  const result=await f.run();
  assert.equal(result.workflows[0].phase,'monitoring');
  assert.equal(result.workflows[0].outcome,'replay_only');
  assert.equal((await f.run()).ok,true);
  const publish=f.calls.find(c=>c.method==='promote_workflow_graph');
  assert.equal(publish.body.automatic,true);
  assert.equal(publish.headers.authorization,'Bearer '+f.env.EVOLVE_FOUNDRY_TOKEN);
  assert.equal(publish.body._organization,'team');
  assert.equal(publish.body._ontology,'Test');
  assert.equal(publish.body.approvedBy,undefined);
  assert.equal(publish.body.requestId,result.workflows[0].requestId);
  assert.equal(f.calls[0].headers.authorization,'Bearer '+f.env.EVOLVE_AGENTS_TOKEN);
  assert.equal(f.count('trial'),1);
  assert.equal(f.count('promote_workflow_graph'),1);
});

test('Chinese labels survive trial, receipt and publication without a second dispatch',async t=>{
  const f=await fixture(t);
  const name='仅处理 新线索';
  f.target.variants=[{name,steps:[{name:'A',action:'Stamp',input:{}}]}];
  const trial=f.responses.trial();
  f.responses.trial=()=>({...trial,winner:name,proposal:{...trial.proposal,variant:name}});
  const receipt=f.responses.get_workflow_graph_receipt();
  f.responses.get_workflow_graph_receipt=()=>({...receipt,variants:[{...receipt.variants[0],name}]});
  const first=(await f.run()).workflows[0];
  assert.equal(first.phase,'review');
  assert.equal(first.variant,name);
  assert.equal(first.receiptId,f.proof.receiptId);
  f.target.automatic={...f.automatic,variant:name};
  assert.equal((await f.run()).workflows[0].phase,'monitoring');
  assert.equal(f.calls.find(c=>c.method==='promote_workflow_graph').body.variant,name);
  assert.equal(f.count('trial'),1);
  assert.equal(f.count('promote_workflow_graph'),1);
});

test('invalid and colliding candidate names fail before discovery or journal claims',async t=>{
  const f=await fixture(t);
  for (const name of ['', '  ', ' 新线索', '过长'.repeat(41), 'baseline', 'bad\0name', 123]) {
    f.target.variants=[{name,steps:[]}];
    await assert.rejects(f.run(),/invalid cycle configuration/);
  }
  f.target.variants=[{name:'重复'},{name:'重复'}];
  await assert.rejects(f.run(),/invalid cycle configuration/);
  f.target.variants=[{name:'guard0'}];
  f.target.guard_candidates=[{step:'First',property:'status',equals:'new'}];
  await assert.rejects(f.run(),/invalid cycle configuration/);
  assert.equal(f.calls.length,0);
});

test('paired outcomes never confirm an interrupted or mismatched automatic publication',async t=>{
  for (const interrupted of [true,false]) {
    const f=await fixture(t);
    f.target.automatic=f.automatic;
    const publish=f.responses.promote_workflow_graph;
    f.responses.promote_workflow_graph=body=>interrupted?undefined:{...publish(body),approvedBy:'different'};
    assert.equal((await f.run()).ok,false);
    const request=f.calls.find(c=>c.method==='promote_workflow_graph').body.requestId;
    f.responses.followup=()=>({receiptId:f.proof.receiptId,publicationGeneration:'2',status:'improved',pairedObjects:3,consumedRuns:3});
    for (const generation of ['2','3']) {
      f.finding.expectedGeneration=generation;
      const result=await f.run();
      assert.equal(result.ok,false);
      assert.equal(result.workflows[0].phase,'blocked');
      assert.equal(result.workflows[0].requestId,request);
      assert.equal(result.workflows[0].outcome,undefined);
    }
    assert.equal(f.count('trial'),1);
    assert.equal(f.count('promote_workflow_graph'),1);
  }
});

test('no ambiguous trial or publication is repeated, including concurrent ticks',async t=>{
  const f=await fixture(t);
  const trial=f.responses.trial;
  f.responses.trial=async()=>{ await new Promise(resolve=>setTimeout(resolve,40));return trial(); };
  f.target.automatic=f.automatic;
  f.responses.promote_workflow_graph=()=>undefined;
  await Promise.all([f.run(),f.run()]);
  assert.equal((await f.run()).ok,false);
  assert.equal(f.count('trial'),1);
  assert.equal(f.count('promote_workflow_graph'),1);
  const g=await fixture(t);
  g.responses.trial=()=>undefined;
  assert.equal((await g.run()).ok,false);
  assert.match((await g.run()).workflows[0].reason,/unknown/);
  assert.equal(g.count('trial'),1);
});

test('stale targets, mixed identity, stale receipt, unverified authorization and bad evidence fail closed',async t=>{
  const f=await fixture(t);
  f.target.automatic=f.automatic;
  f.finding.expectedGeneration='2';
  assert.equal((await f.run()).ok,false);
  assert.equal(f.count('trial'),0);
  f.finding.expectedGeneration='1';
  f.automatic.expiresAt='2020-01-01T00:00:00Z';
  assert.equal((await f.run()).ok,false);
  f.automatic.expiresAt=new Date(Date.now()+3600000).toISOString();
  f.finding.attribution.status='unverified';
  assert.equal((await f.run()).ok,false);
  f.finding.attribution.status='verified';
  f.responses.identity=()=>({owner:'wrong'});
  assert.equal((await f.run()).ok,false);
  f.responses.identity=()=>({owner:'operator'});
  f.automatic.candidateBodyDigest='0'.repeat(64);
  assert.equal((await f.run()).ok,false);
  assert.equal(f.count('promote_workflow_graph'),0);
  delete f.target.automatic;
  f.responses.followup=()=>({receiptId:f.proof.receiptId,status:'improved',publicationGeneration:'2',pairedObjects:0});
  assert.equal((await f.run()).ok,false);
  f.target.cases[0].revision++;
  assert.match((await f.run()).workflows[0].reason,/experiment changed/);
  assert.equal(f.count('trial'),1);
});

test('private paths, origins, no redirects, preauthorization, split disjointness',async t=>{
  const f=await fixture(t);
  const origin=f.config.agentsOrigin;
  for(const invalid of ['http://example.com','https://operator@example.com','https://example.com/redirect']) {
    f.config.agentsOrigin=invalid;
    await assert.rejects(f.run());
  }
  f.config.agentsOrigin=origin;
  f.target.automatic={...f.automatic,approvedBy:'operator'};
  await assert.rejects(f.run());
  delete f.target.automatic;
  const original=f.target.cases[0].object;
  f.target.cases[0].object=f.target.cases[1].object;
  await assert.rejects(f.run());
  f.target.cases[0].object=original;
  chmodSync(f.file,0o644);
  await assert.rejects(f.run(), /private/);
  chmodSync(f.file,0o600);
  f.responses.diagnose=()=>({redirect:true});
  await assert.rejects(f.run());
  assert.equal(f.calls.length,1);
});

test('a new generation following a rollback retires the old monitor without a second promotion',async t=>{
  const f=await fixture(t);
  f.target.automatic=f.automatic;
  assert.equal((await f.run()).workflows[0].phase,'monitoring');
  f.finding.expectedGeneration='3';
  const row=(await f.run()).workflows[0];
  assert.equal(row.phase,'superseded');
  assert.equal(row.outcome,undefined);
  assert.equal(f.count('promote_workflow_graph'),1);
  assert.equal(f.count('trial'),1);
});

test('baseline failures and holdout rejection yield no authority to publish',async t=>{
  for (const status of ['replay_only','no_improvement']) {
    const f=await fixture(t);
    f.target.automatic=f.automatic;
    f.responses.trial=()=>({...f.proof, status,baselineExecutionFailed:status==='replay_only',proposal:null});
    assert.equal((await f.run()).workflows[0].phase,status);
    assert.equal((await f.run()).workflows[0].phase,status);
    assert.equal(f.count('trial'),1);
    assert.equal(f.count('identity'),0);
    assert.equal(f.count('promote_workflow_graph'),0);
  }
});
