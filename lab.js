/* Discrete educational pipeline. Counts are logical records, not network bytes. */
const internalDefaults={batchSize:25,linger:2,buffer:1000,compression:50,recordBytes:1000,retries:3,networkThreads:3,networkCapacity:100,ioThreads:4,ioCapacity:80,pageCache:2500,flush:4,segmentSize:50,indexInterval:10,tombstoneGrace:5,fetchMax:100,pollMax:50,processCapacity:35,controllers:3,controllerLive:3,transactionTimeout:10};
const controlSpecs={
 producer:[['batchSize','Batch size (records)',1,500],['linger','Linger (ticks)',0,15],['buffer','Buffer capacity',1,10000],['compression','Compression savings (%)',0,90],['recordBytes','Record size (bytes)',100,10000],['retries','Retry limit',0,10]],
 broker:[['networkThreads','Network threads',1,12],['networkCapacity','Records / thread / tick',1,500],['ioThreads','I/O threads',1,12],['ioCapacity','Records / I/O thread',1,500],['pageCache','Page cache capacity',1,10000],['flush','Disk flush interval (ticks)',1,30]],
 storage:[['segmentSize','Segment size (records)',1,1000],['indexInterval','Index interval (records)',1,100],['tombstoneGrace','Tombstone grace (s)',0,120]],
 consumer:[['fetchMax','Fetch max records / consumer',1,500],['pollMax','Poll max records / consumer',1,500],['processCapacity','Process capacity / consumer',1,500]],
 kraft:[['controllers','Controller voters',1,7],['controllerLive','Live controller voters',0,7]],
 delivery:[['transactionTimeout','Transaction timeout (ticks)',1,60]]
};
const navs=[['producer','Producer'],['broker','Broker'],['storage','Storage'],['consumer','Consumer'],['kraft','KRaft'],['delivery','Delivery semantics']];
let labMode='producer',stageIndex=0,internal={...internalDefaults},metrics={},trace=[],pipelineQueue=[],retryQueue=[],producerQueue=0,queuedSince=0,cacheCount=0,diskCount=0,lastFlush=0,metadataEpoch=1,idempotence=true,failResponse=false,inStep=false,actualProduce=produce,actualStep=step,actualReset=reset,actualElect=elect,actualToggle=toggle,actualRetain=retain;
function m(k){return metrics[k]||0}function inc(k,n){metrics[k]=m(k)+n}
function note(message, source, level) {
  trace.unshift('T+' + t + ' · ' + message);
  trace = trace.slice(0, 8);
  log(message, source, level);
}
function refreshDials(){document.querySelectorAll('.dial').forEach(d=>{let e=$(d.dataset.input);let f=(+e.value-+e.min)/Math.max(1,+e.max-+e.min);d.style.setProperty('--angle',(-135+f*270)+'deg');d.style.setProperty('--arc',(f*270)+'deg');let o=$('out-'+e.id);if(o)o.textContent=Number(e.value).toLocaleString('en-US')});$('batchValue').textContent=$('batch').value}
function nudge(id,sign){let e=$(id);e.value=clamp(+e.value+sign,+e.min,+e.max);e.dispatchEvent(new Event('input',{bubbles:true}));e.dispatchEvent(new Event('change',{bubbles:true}))}
document.addEventListener('pointerdown',e=>{let d=e.target.closest('.dial');if(!d)return;e.preventDefault();let input=$(d.dataset.input),x=e.clientX,y=e.clientY,start=+input.value,span=+input.max-+input.min;d.setPointerCapture(e.pointerId);let move=ev=>{let delta=(ev.clientX-x+y-ev.clientY)/180;input.value=clamp(Math.round(start+delta*span),+input.min,+input.max);input.dispatchEvent(new Event('input',{bubbles:true}))};let end=()=>{d.removeEventListener('pointermove',move);d.removeEventListener('pointerup',end);d.removeEventListener('pointercancel',end);input.dispatchEvent(new Event('change',{bubbles:true}))};d.addEventListener('pointermove',move);d.addEventListener('pointerup',end);d.addEventListener('pointercancel',end)});
document.addEventListener('keydown',e=>{let d=e.target.closest?.('.dial');if(d&&['ArrowLeft','ArrowRight','ArrowUp','ArrowDown'].includes(e.key)){e.preventDefault();nudge(d.dataset.input,['ArrowRight','ArrowUp'].includes(e.key)?1:-1)}});
document.addEventListener('input',e=>{if(e.target.type==='range'){refreshDials();if(e.target.id.startsWith('int-')){let k=e.target.id.slice(4);internal[k]=+e.target.value;if(k==='controllers'){internal.controllerLive=Math.min(internal.controllerLive,internal.controllers);let el=$('int-controllerLive');if(el){el.max=internal.controllers;el.value=internal.controllerLive}}if(k==='controllerLive')internal.controllerLive=Math.min(internal.controllers,internal.controllerLive);renderInternal();refreshDials()}}});
function quorum(){return internal.controllerLive>=Math.floor(internal.controllers/2)+1}

function stopControllers() {
  internal.controllerLive = 0;
  note('Controller quorum lost', 'Controller', 'error');
  chooseInternal('kraft');
}

function restoreControllerQuorum() {
  internal.controllerLive = internal.controllers;
  note('Controller quorum restored', 'Controller');
  P.forEach(elect);
  chooseInternal('kraft');
  render();
}

function flushBrokerCache() {
  diskCount += cacheCount;
  cacheCount = 0;
  inc('flushes', 1);
  note('Manual disk flush', 'Broker', 'info');
  renderInternal();
}

function startBrokerBackpressure() {
  $('producers').value = 1;
  $('rate').value = 50;
  internal.batchSize = 25;
  internal.buffer = Math.max(internal.buffer, 50);
  internal.ioThreads = 1;
  internal.ioCapacity = 10;
  chooseInternal('broker');
}

elect=function(p){if(p.leader!==null&&!B[p.leader]?.online&&!quorum()){p.leader=null;return}if(p.leader===null&&!quorum())return;let before=p.leader;actualElect(p);if(before!==p.leader&&p.leader!==null)metadataEpoch++};
function queueRecords(n){n=Math.max(0,Math.floor(n)||0);let room=Math.max(0,internal.buffer-producerQueue);let accepted=Math.min(room,n);if(!producerQueue)queuedSince=t;producerQueue+=accepted;inc('serialized',accepted);inc('bufferRejected',n-accepted);if(n>accepted)note('Buffer full: '+(n-accepted)+' records blocked', 'Producer', 'warn');}
produce=function(n){if(inStep)return;queueRecords(n);if(!running)note('Batch queued; press Step or Run', 'Producer');};
function pipelineTick(){queueRecords(read('producers')*read('rate'));if(producerQueue&&(producerQueue>=internal.batchSize||t-queuedSince>=internal.linger)){let count=producerQueue>=internal.batchSize?Math.floor(producerQueue/internal.batchSize)*internal.batchSize:producerQueue;producerQueue-=count;queuedSince=t;pipelineQueue.push({n:count,retries:0});inc('batches',Math.ceil(count/internal.batchSize));inc('wireBytes',Math.round(count*internal.recordBytes*(1-internal.compression/100)))}
if(retryQueue.length){pipelineQueue.push(...retryQueue);retryQueue=[]}
let budget=Math.min(internal.networkThreads*internal.networkCapacity,internal.ioThreads*internal.ioCapacity);
while(budget&&pipelineQueue.length){let q=pipelineQueue[0],n=Math.min(q.n,budget);q.n-=n;budget-=n;if(!q.n)pipelineQueue.shift();inc('requests',1);let before=sent;actualProduce(n);let appended=sent-before;inc('append',appended);cacheCount+=appended;if(cacheCount>internal.pageCache){diskCount+=cacheCount-internal.pageCache;cacheCount=internal.pageCache}let rejectedN=n-appended;if(rejectedN&&q.retries<internal.retries){retryQueue.push({n:rejectedN,retries:q.retries+1});inc('retried',rejectedN)}if(failResponse&&appended){failResponse=false;if(idempotence){inc('deduplicated',appended);note('Lost response: retry deduplicated', 'Producer', 'warn')}else{retryQueue.push({n:appended,retries:1});inc('duplicateRetries',appended);note('Lost response: duplicate retry queued', 'Producer', 'warn')}}}
if(t-lastFlush>=internal.flush){diskCount+=cacheCount;cacheCount=0;lastFlush=t;inc('flushes',1)}
}
step = function () {
  pipelineTick();
  const consume = $('consume');
  const rate = consume.value;
  consume.value = Math.min(+rate, internal.fetchMax, internal.pollMax, internal.processCapacity);
  inStep = true;
  try {
    inc('processed', actualStep());
  } finally {
    consume.value = rate;
    inStep = false;
  }
  render();
};
reset=function(){metrics={};trace=[];pipelineQueue=[];retryQueue=[];producerQueue=cacheCount=diskCount=lastFlush=0;metadataEpoch=1;actualReset()};
function compact() {
  let removed = 0;
  let tombstones = 0;
  for (const partition of P) {
    const result = logStorage.compact(partition, internal.tombstoneGrace);
    removed += result.removed;
    tombstones += result.tombstones;
  }
  inc('compacted', removed);
  note('Compaction removed ' + removed + ' records (' + tombstones + ' tombstones)', 'Storage');
  render();
}
function stages(){let parts=P.length,retained=P.reduce((total, partition) => total + logStorage.recordCount(partition), 0),hw=P.reduce((a,p)=>a+p.hw,0),pending=pipelineQueue.reduce((a,q)=>a+q.n,0),lagVal=lag();return {
producer:[['Serializer',m('serialized'),'Converts keys and values to bytes; counts accepted records.'],['Partitioner',$('partitioner').value==='key'?'Key hash':'Round robin','Chooses a partition within the simulated cluster; identical keys follow a stable hash.'],['Record accumulator',producerQueue+' / '+internal.buffer,'Buffers records until batch size or linger triggers a send.'],['Batch & compression',m('batches')+' batches','Batches records and estimates compressed bytes from the compression ratio.'],['Network sender',pending+' queued','Sends batches through the modeled broker queues.'],['ACK / retry',ackCount+' ACK','Retries failed appends up to the configured limit.']],
broker:[['Socket / selector',m('requests')+' requests','Network threads accept client requests; throughput is limited by the thread budget.'],['Request queue',pending+' records','Backpressure builds when producer traffic exceeds network or I/O capacity.'],['I/O handlers',internal.ioThreads+' threads','Request handlers append into the partition log.'],['Page cache',cacheCount+' dirty','Appended records enter a simplified dirty cache before disk flush.'],['Disk flush',diskCount+' records','Flush interval moves dirty records into the persisted-record counter.'],['Response queue',P.reduce((a,p)=>a+p.pending.length,0)+' pending','acks=all responses wait for replication to the high watermark.']],
storage:[['Partition log',retained+' records','Each replica has an ordered append-only log; offsets are never renumbered.'],['Log segments',P.reduce((a,p)=>a+Math.max(1,Math.ceil((p.leo-p.start)/internal.segmentSize)),0),'Logical segment count based on configured records per segment.'],['Offset index',Math.ceil(retained/internal.indexInterval)+' entries','Sparse index maps offsets to approximate positions in segments.'],['Time index',Math.ceil(retained/internal.indexInterval)+' entries','Timestamp lookup is illustrated by sparse index counts; no physical index files.'],['Retention',Math.min(...P.map(p=>p.start))+' start','Advances the log start when retention runs.'],['Compaction',m('compacted')+' removed','Keeps the latest stable value per key. Tombstones can expire after the configured grace period. Removed records leave offset gaps.']],
consumer:[['Group coordinator',consumerMembership.summary().toUpperCase(),'Coordinates membership and partition assignment.'],['Fetch request',hw+' HW','Fetch respects the selected isolation mode and the fetch, poll, and processing limits.'],['Fetch buffer',Math.min(lagVal,internal.fetchMax*read('consumers'))+' estimate','Illustrative available fetch window, not a physical client buffer.'],['Poll & processing',m('processed')+' processed','The effective per-consumer rate is the smallest of processing, poll and fetch controls.'],['Offset commit',read('commitInterval')+'s','Commits acknowledge progress in __consumer_offsets.'],['Lag',lagVal+' records','End offset minus committed group offset; includes uncommitted progress.']],
kraft:[['Controller quorum',internal.controllerLive+'/'+internal.controllers,'Majority is required for leader elections in this model.'],['Active controller',quorum()?'ELECTED':'NO QUORUM','A majority can choose a metadata leader.'],['Metadata log',metadataEpoch+' epoch','Changes in partition leadership advance a modeled metadata epoch.'],['Broker registration',B.filter(b=>b.online).length+' online','Broker online state is represented in cluster topology.'],['Leader election',P.filter(p=>p.leader!==null).length+'/'+parts,'When a leader fails, a live ISR replica can take over if controller quorum exists.']],
delivery:[['Producer ID',idempotence?'ENABLED':'DISABLED','Lost-response retry is deduplicated when idempotence is enabled.'],['Sequence numbers',m('deduplicated')+' deduped','Sequence counters are abstracted into duplicate suppression.'],['Transaction coordinator',transactions.state,'Begin a transaction, write records, then commit or abort it.'],['Transaction writes',transactions.count+' records','Writes have offsets immediately. Replication advances the high watermark.'],['Commit / abort',transactions.committed+' / '+transactions.aborted,'A decision becomes visible once the participating writes have reached their high watermarks.'],['Isolation',transactions.isolation,'Read committed stops at the last stable offset and skips aborted offsets. Read uncommitted can read open and aborted records below the high watermark.']]
}[labMode]}
function renderInternal(){if(!$('pipeline'))return;let data=stages();stageIndex=Math.min(stageIndex,data.length-1);$('pipeline').className='pipeline '+(running?'':'paused');$('pipeline').innerHTML=data.map((a,i)=>(i?'<div class="pipewire"></div>':'')+'<button class="stage '+(i===stageIndex?'active':'')+'" onclick="chooseStage('+i+')">'+a[0]+'<strong>'+a[1]+'</strong><small>Inspect</small></button>').join('');let a=data[stageIndex];$('stageInfo').innerHTML='<small>STAGE INSPECTOR</small><h3 style="margin-top:8px">'+a[0]+'</h3><div class="stat"><strong>'+a[1]+'</strong></div><p style="margin-top:12px">'+a[2]+'</p><small>Recent events</small><div class="log">'+trace.map(x=>'<div>'+x.replace(/[<>&]/g,'')+'</div>').join('')+'</div>';if(labMode==='producer')$('stageInfo').innerHTML+='<p>Compressed bytes: '+m('wireBytes').toLocaleString()+' · Retries: '+m('retried')+' · Buffer blocked: '+m('bufferRejected')+'</p>'}
function chooseStage(i){stageIndex=i;renderInternal()}
function chooseInternal(mode){labMode=mode;stageIndex=0;$('internav').innerHTML=navs.map(([id,name])=>'<button class="'+(id===mode?'on':'')+'" onclick="chooseInternal(&quot;'+id+'&quot;)">'+name+'</button>').join('');fields(controlSpecs[mode].map(([k,l,min,max])=>['int-'+k,l,internal[k],min,k==='controllerLive'?internal.controllers:max]),'internalcontrols');let actions={producer:'<button onclick="failResponse=true;note(\'Next append response will be lost\',\'Producer\',\'warn\');renderInternal()">Lose next response</button>',broker:'<button onclick="flushBrokerCache()">Flush cache</button>',storage:'<button onclick="retain();render()">Run retention</button><button onclick="compact()">Run compaction</button>',consumer:'<button onclick="commit();render()">Commit offsets</button><button onclick="restart();render()">Restart consumer</button><button onclick="seekOffsets()">Seek</button>',kraft:'<button onclick="stopControllers();render()">Stop controllers</button><button onclick="restoreControllerQuorum()">Restore quorum</button>',delivery:'<button onclick="idempotence=!idempotence;renderInternal()">Toggle idempotence</button><button onclick="failResponse=true;note(\'Next response lost\',\'Producer\',\'warn\');renderInternal()">Lose response</button>'};$('transaction-controls').hidden=mode!=='delivery';$('internalactions').innerHTML=actions[mode];refreshDials();renderInternal()}
window.labReady=true;chooseInternal('producer');refreshDials();render();
