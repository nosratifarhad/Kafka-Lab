(() => {
  const cases = [];
  const select = $('scenario-check');
  const summary = $('scenario-check-summary');
  const results = $('scenario-check-results');

  function group(label, entries) {
    const options = document.createElement('optgroup');
    options.label = label;
    for (const [kind, name, run] of entries) {
      options.append(new Option(kind + ' · ' + name, cases.length));
      cases.push({name, run});
    }
    select.append(options);
  }

  function settings(values) {
    for (const [id, value] of Object.entries(values)) $(id).value = value;
  }

  function fresh(values = {}, internals = {}) {
    settings(Object.fromEntries([...cfg, ...live].map(([id, , value]) => [id, value])));
    settings({initial: 0, rate: 0, rebalanceDelay: 0, acks: 'all', partitioner: 'rr',
      batch: 1, 'transaction-isolation': 'read_committed', ...values});
    $('auto').checked = false;
    internal = {...internalDefaults, ...internals};
    idempotence = true;
    failResponse = false;
    $('seekPanel')?.remove();
    apply();
  }

  function advance(ticks = 1) {
    for (let index = 0; index < ticks; index++) step();
  }

  function view(data, internals) {
    if (data) {
      $('data-view').value = data;
      $('data-view').dispatchEvent(new Event('change'));
    }
    if (internals) chooseInternal(internals);
  }

  function write(key = '', value = 'value', topic = 0, transactional = false) {
    return recordTrace.send(topic, key, value, transactional);
  }

  function transaction(action) {
    $('transaction-' + action).click();
  }

  function reads(partition, start = partition.start) {
    const offsets = [];
    transactions.readRecords(partition, start, partition.leo + 1, (from, to) => {
      for (let offset = from; offset < to; offset++) offsets.push(offset);
    });
    return offsets;
  }

  function queueSize() {
    return pipelineQueue.reduce((sum, batch) => sum + batch.n, 0);
  }

  function groupPosition(group) {
    return P.reduce((sum, partition) => sum + partition.pos[group], 0);
  }

  function lagParts() {
    return lagBreakdownByGroup()[0];
  }

  group('Produce and route', [
    ['Case', 'Single record and batch offsets', check => {
      fresh({topics: 1, parts: 1}, {batchSize: 1});
      view('logs', 'producer');
      const record = write('order');
      produce(3);
      advance();
      check(record.offset === 0 && P[0].leo === 4 && P[0].hw === 4, 'The single record and three batch records occupy four successive offsets.');
    }],
    ['Case', 'Round robin for unkeyed records', check => {
      fresh();
      view('logs', 'producer');
      const records = Array.from({length: 4}, () => write());
      check(records.map(record => record.partition.id).join() === '0,1,2,0', 'The fourth record wraps around to partition 0.');
      check(records[3].offset === 1, 'Offsets advance independently within each partition.');
    }],
    ['Case', 'Stable key routing across two topics', check => {
      fresh();
      view('logs', 'producer');
      const first = write('order', 'created');
      const next = write('order', 'paid');
      const other = write('order', 'shipped', 1);
      check(first.partition === next.partition && next.offset === first.offset + 1, 'The same key stays ordered on one partition.');
      check(other.partition.topic === 1 && other.offset === 0, 'The second topic has its own partition log and offsets.');
    }],
    ['Edge', 'Zero producer rate', check => {
      fresh();
      view('logs', 'producer');
      advance(3);
      check(sent === 0 && P.every(partition => partition.leo === 0), 'No writes occur when the producer rate is zero.');
    }],
    ['Edge', 'Partial batch waits for linger', check => {
      fresh({}, {batchSize: 5, linger: 2});
      view(null, 'producer');
      produce(4);
      advance(2);
      check(sent === 0 && producerQueue === 4, 'The partial batch remains buffered before linger elapses.');
      advance();
      check(sent === 4 && m('batches') === 1, 'Linger flushes the partial batch.');
    }]
  ]);

  group('Broker queues and capacity', [
    ['Case', 'Build and drain the broker queue', check => {
      fresh();
      startBrokerBackpressure();
      advance(3);
      check(queueSize() === 120, 'Three ticks add 150 records and process 30.');
      settings({rate: 0});
      advance(12);
      check(queueSize() === 0 && sent === 150, 'The queue drains after production stops.');
    }],
    ['Case', 'Batch size and estimated compression', check => {
      fresh({}, {batchSize: 2, compression: 75});
      view(null, 'producer');
      produce(4);
      advance();
      check(m('batches') === 2 && m('wireBytes') === 1000, 'Two batches containing 4 KB of records count as 1 KB at 75% savings.');
      Object.assign(internal, {batchSize: 4, compression: 0});
      produce(4);
      advance();
      check(m('batches') === 3 && m('wireBytes') === 5000, 'The same load adds one batch and 4 KB with compression off.');
    }],
    ['Edge', 'Producer buffer reaches capacity', check => {
      fresh({}, {buffer: 4, batchSize: 4});
      view(null, 'producer');
      produce(5);
      advance();
      check(sent === 4 && m('bufferRejected') === 1, 'One record is blocked when the four-record producer buffer fills.');
    }],
    ['Edge', 'Capacity boundary and bottleneck shift', check => {
      fresh({}, {batchSize: 1, networkThreads: 1, networkCapacity: 4, ioThreads: 1, ioCapacity: 8});
      view(null, 'broker');
      produce(4);
      advance();
      check(sent === 4 && queueSize() === 0, 'Input equal to the network budget leaves no queue.');
      produce(8);
      advance();
      check(sent === 8 && queueSize() === 4, 'Network limits processing to four records.');
      Object.assign(internal, {networkCapacity: 8, ioCapacity: 2});
      advance();
      check(sent === 10 && queueSize() === 2, 'I/O becomes the bottleneck after the capacity change.');
    }],
    ['Edge', 'Page cache overflow and flush', check => {
      fresh({}, {batchSize: 1, pageCache: 3, flush: 2});
      view(null, 'broker');
      produce(5);
      advance();
      check(cacheCount === 3 && diskCount === 2, 'Records beyond cache capacity reach the simulated disk.');
      flushBrokerCache();
      check(cacheCount === 0 && diskCount === 5, 'Manual flush drains dirty records.');
      produce(2);
      advance(2);
      check(cacheCount === 0 && diskCount === 7 && m('flushes') === 2, 'The periodic flush also drains dirty records.');
    }]
  ]);

  group('Acknowledgments and retry', [
    ['Case', 'Compare all three ACK modes', check => {
      fresh({topics: 1, parts: 1});
      view('replicas', 'broker');
      const all = write();
      settings({acks: '1'});
      const leader = write();
      settings({acks: '0'});
      const none = write();
      check(all.status === 'Waiting for ACK' && leader.status === 'Acknowledged' && none.status === 'No ACK requested',
        'Each ACK mode reports a distinct result immediately after append.');
      advance();
      check(all.status === 'Acknowledged' && ackCount === 2, 'Only the replication tick acknowledges the acks=all record.');
    }],
    ['Edge', 'ISR equals min ISR, then falls below', check => {
      fresh({topics: 1, parts: 1});
      view('replicas', 'broker');
      toggle(1);
      const accepted = write();
      advance();
      settings({minisr: 3});
      const blocked = write();
      check(accepted.status === 'Acknowledged' && blocked.status === 'Rejected' && P[0].leo === 1,
        'Writes are allowed at min ISR and rejected below it.');
    }],
    ['Edge', 'Retry succeeds after recovery', check => {
      fresh({topics: 1, parts: 1, minisr: 3}, {batchSize: 1});
      view('replicas', 'producer');
      toggle(1);
      produce(1);
      advance();
      check(rejected === 1 && m('retried') === 1 && sent === 0, 'The first failed append schedules a retry.');
      toggle(1);
      advance();
      check(sent === 1 && ackCount === 1 && retryQueue.length === 0, 'The retry succeeds once ISR is restored.');
    }],
    ['Edge', 'Retry budget exhausted', check => {
      fresh({topics: 1, parts: 1, minisr: 3}, {batchSize: 1, retries: 2});
      view('replicas', 'producer');
      toggle(1);
      produce(1);
      advance(4);
      check(rejected === 3 && m('retried') === 2 && sent === 0 && retryQueue.length === 0,
        'An initial failure and two retries exhaust the configured budget.');
    }],
    ...[true, false].map(enabled => ['Edge', 'Lost response with idempotence ' + (enabled ? 'on' : 'off'), check => {
      fresh({topics: 1, parts: 1}, {batchSize: 1});
      view('logs', 'delivery');
      idempotence = enabled;
      failResponse = true;
      produce(1);
      advance(2);
      check(enabled ? sent === 1 && m('deduplicated') === 1 : sent === 2 && m('duplicateRetries') === 1,
        enabled ? 'The response loss records a deduplication and leaves one append.' : 'The retry appends a duplicate at the next offset.');
    }])
  ]);

  group('Replication and elections', [
    ['Case', 'Follower outage and recovery', check => {
      fresh({topics: 1, parts: 1});
      view('replicas', 'kraft');
      const partition = P[0];
      toggle(1);
      write();
      advance();
      check(partition.leader === 0 && !partition.isr.includes(1) && partition.hw === 1,
        'The leader stays available and the remaining ISR advances HW.');
      toggle(1);
      check(!partition.isr.includes(1), 'The stale follower stays out of ISR immediately after recovery.');
      advance();
      check(partition.isr.includes(1) && partition.offsets[1] === partition.leo, 'The recovered follower catches up and rejoins ISR.');
    }],
    ['Case', 'Healthy ISR elects a replacement', check => {
      fresh({topics: 1, parts: 1});
      view('replicas', 'kraft');
      write();
      advance();
      failPartitionLeader();
      check(P[0].leader === 1 && P[0].hw === 1 && metadataEpoch === 2, 'An in-sync follower is elected and the replicated record is preserved.');
      toggle(1);
      check(P[0].leader === 2 && metadataEpoch === 3, 'A second failure elects the remaining in-sync replica.');
    }],
    ['Edge', 'ISR timeout boundary and catch-up', check => {
      fresh({topics: 1, parts: 1, replicate: 1, lagTimeout: 2});
      view('replicas', 'broker');
      for (let index = 0; index < 4; index++) write();
      advance();
      check(P[0].leo === 4 && P[0].hw === 1 && P[0].isr.length === 3, 'Before the timeout, follower lag holds HW below LEO.');
      advance();
      check(P[0].hw === 4 && P[0].isr.length === 1, 'At the timeout, the lagging followers leave ISR.');
      settings({replicate: 4});
      advance();
      check(P[0].isr.length === 3, 'Caught-up followers return to ISR.');
    }],
    ['Edge', 'Follower catches up before timeout', check => {
      fresh({topics: 1, parts: 1, replicate: 1, lagTimeout: 3});
      view('replicas', 'broker');
      write();
      write();
      advance(2);
      check(P[0].hw === 2 && P[0].isr.length === 3 && P[0].behind[1] === 0, 'Replication catches up before the follower is removed.');
    }],
    ['Edge', 'Zero fetch rate keeps ACK pending', check => {
      fresh({topics: 1, parts: 1, replicate: 0});
      view('replicas', 'broker');
      const record = write();
      advance(2);
      check(P[0].hw === 0 && P[0].leo === 1 && record.status === 'Waiting for ACK',
        'HW does not advance while the in-sync followers fetch zero records.');
    }],
    ['Edge', 'Single replica outage', check => {
      fresh({topics: 1, parts: 1, rf: 1, minisr: 1});
      view('replicas', 'kraft');
      write();
      advance();
      toggle(0);
      check(P[0].leader === null && write().status === 'Rejected', 'RF=1 has no replacement while its only replica is offline.');
      toggle(0);
      check(P[0].leader === 0 && P[0].hw === 1, 'The original replica restores availability.');
    }],
    ['Edge', 'Quorum with no live ISR replica', check => {
      fresh({topics: 1, parts: 1});
      view('replicas', 'kraft');
      toggle(0);
      toggle(1);
      toggle(2);
      check(quorum() && P[0].leader === null && write().status === 'Rejected', 'Controller quorum alone cannot elect a leader.');
    }],
    ['Edge', 'Majority boundary', check => {
      fresh({}, {controllers: 4, controllerLive: 2});
      view('replicas', 'kraft');
      check(!quorum(), 'Two of four voters are below a majority.');
      internal.controllerLive = 3;
      check(quorum(), 'Three of four voters form a majority.');
    }]
  ]);

  group('Consumer groups and offsets', [
    ['Case', 'New member takes a partition', check => {
      fresh({topics: 1, parts: 3, consumers: 1});
      view('groups', 'consumer');
      const group = consumerMembership.groups[0];
      settings({consumers: 2});
      rebalance();
      check(group.owners.join() === '0,1,0' && group.generation === 2, 'The new member receives a partition in the next generation.');
    }],
    ['Case', 'Auto commit at the configured interval', check => {
      fresh({initial: 2, consume: 50, commitInterval: 3});
      view('groups', 'consumer');
      $('auto').checked = true;
      advance(2);
      check(lagParts().commit === 12, 'Offsets await commit before the interval elapses.');
      advance();
      check(lag() === 0, 'Auto commit catches up at the interval boundary.');
    }],
    ['Case', 'Manual commit and restart', check => {
      fresh({initial: 5, consume: 50});
      view('groups', 'consumer');
      advance();
      check(groupPosition(0) === 30 && lagParts().commit === 30, 'The group reads records before it commits.');
      restart();
      check(groupPosition(0) === 0, 'Restart before commit rewinds to the checkpoint.');
      advance();
      commit();
      restart();
      check(groupPosition(0) === 30 && lag() === 0, 'Restart after manual commit keeps the new checkpoint.');
    }],
    ['Case', 'Seek earliest, latest and a specific offset', check => {
      fresh({topics: 1, parts: 1, initial: 10, retention: 5});
      view('groups', 'consumer');
      retain();
      doSeek('earliest');
      check(P[0].pos[0] === 5, 'Earliest seeks to log Start.');
      doSeek('latest');
      check(P[0].pos[0] === 10, 'Latest seeks to HW with no open transaction.');
      doSeek('7');
      check(P[0].pos[0] === 7 && P[0].comm[0] === 0, 'Seeking changes the position and preserves the checkpoint.');
    }],
    ['Edge', 'More consumers than partitions', check => {
      fresh({topics: 1, parts: 2, consumers: 5});
      view('groups', 'consumer');
      const group = consumerMembership.groups[0];
      check(group.members.filter(Boolean).length === 5 && group.owners.join() === '0,1',
        'Two members own partitions and three members remain idle.');
    }],
    ['Edge', 'Empty group, then member returns', check => {
      fresh({consumers: 1, initial: 2});
      view('groups', 'consumer');
      toggleConsumer(0, 0);
      advance();
      check(consumerMembership.status(consumerMembership.groups[0]) === 'Empty' && groupPosition(0) === 0,
        'The empty group makes no progress.');
      toggleConsumer(0, 0);
      advance();
      check(groupPosition(0) > 0, 'The returning member resumes consumption.');
    }],
    ['Edge', 'Zero-delay rebalance', check => {
      fresh({topics: 1, parts: 2, consumers: 2});
      view('groups', 'consumer');
      toggleConsumer(0, 1);
      const group = consumerMembership.groups[0];
      check(t === 0 && group.generation === 2 && group.owners.join() === '0,0',
        'Ownership changes immediately without advancing the simulation clock.');
    }],
    ['Edge', 'Membership changes during rebalance', check => {
      fresh({topics: 1, parts: 2, consumers: 2, rebalanceDelay: 2});
      view('groups', 'consumer');
      advance(2);
      const group = consumerMembership.groups[0];
      toggleConsumer(0, 1);
      advance();
      toggleConsumer(0, 1);
      advance();
      check(group.generation === 1 && group.rebalanceAt === 5, 'The member returning during rebalance starts a new delay.');
      advance();
      check(group.generation === 2 && group.owners.join() === '0,1', 'One new generation assigns the current set of members.');
    }],
    ['Edge', 'Seek bounds and a compaction gap', check => {
      fresh({topics: 1, parts: 1, initial: 2, retention: 1, consume: 0});
      view('groups', 'consumer');
      retain();
      const old = write('order', 'old');
      const latest = write('order', 'new');
      advance();
      compact();
      doSeek('-1');
      check(P[0].pos[0] === P[0].start, 'An offset below Start clamps to Start.');
      doSeek('99');
      check(P[0].pos[0] === P[0].hw, 'An offset above HW clamps to HW.');
      doSeek(old.offset);
      check(reads(P[0], P[0].pos[0]).join() === String(latest.offset), 'Reading from a compacted offset skips the gap.');
    }]
  ]);

  group('Consumer lag', [
    ['Case', 'Lag grows and catches up', check => {
      fresh({producers: 1, rate: 10, consume: 2, commitInterval: 1}, {batchSize: 1});
      view('groups', 'consumer');
      $('auto').checked = true;
      advance(3);
      check(lagParts().ready > 0 && lagParts().commit === 0, 'The backlog is ready to read when producers outpace consumers.');
      settings({rate: 0, consume: 35});
      advance();
      check(lag() === 0, 'Consumers drain and commit the backlog after production stops.');
    }],
    ['Case', 'Two groups report independent lag', check => {
      fresh({groups: 2, consumers: 1, initial: 3, consume: 35, commitInterval: 1});
      view('groups', 'consumer');
      $('auto').checked = true;
      advance();
      toggleConsumer(0, 0);
      write();
      advance();
      check(lagByGroup().join() === '1,0', 'The stopped group accumulates lag while the active group catches up.');
    }],
    ['Edge', 'All lag components add up', check => {
      fresh({topics: 1, parts: 1, initial: 4, retention: 2, replicate: 0, consume: 1});
      view('groups', 'delivery');
      retain();
      advance();
      transaction('begin');
      transaction('write');
      settings({replicate: 1, consume: 0});
      advance();
      settings({replicate: 0});
      write();
      const parts = lagParts();
      check(Object.values(parts).every(amount => amount > 0), 'Replication, ready, commit, transaction and expired offsets coexist.');
      check(Object.values(parts).reduce((sum, amount) => sum + amount, 0) === lag(), 'The five components sum to committed lag.');
    }]
  ]);

  group('Transactions and isolation', [
    ['Case', 'Open transaction holds LSO', check => {
      fresh({topics: 1, parts: 1, consume: 0});
      view('logs', 'delivery');
      transaction('begin');
      transaction('write');
      write();
      advance();
      check(P[0].hw === 2 && transactions.lastStableOffset(P[0]) === 0, 'Replication advances HW while the open transaction holds LSO.');
      check(reads(P[0]).length === 0, 'Read committed also waits on the ordinary record behind the transaction.');
      settings({'transaction-isolation': 'read_uncommitted'});
      check(reads(P[0]).join() === '0,1', 'Read uncommitted sees both replicated records.');
    }],
    ['Case', 'Commit releases records', check => {
      fresh({topics: 1, parts: 1, consume: 0});
      view('logs', 'delivery');
      transaction('begin');
      const record = write('order', 'paid', 0, true);
      advance();
      transaction('commit');
      check(transactions.state === 'COMMITTED' && transactions.committed === 1 && reads(P[0]).join() === String(record.offset),
        'Read committed can read the previously hidden record.');
      settings({'transaction-isolation': 'read_uncommitted'});
      check(reads(P[0]).join() === String(record.offset), 'Read uncommitted can also read the committed record.');
      settings({'transaction-isolation': 'read_committed'});
    }],
    ['Case', 'Abort and replay with both isolation modes', check => {
      fresh({topics: 1, parts: 1, consume: 0});
      view('logs', 'delivery');
      transaction('begin');
      const record = write('order', 'cancelled', 0, true);
      write();
      advance();
      transaction('abort');
      check(transactions.state === 'ABORTED' && lagParts().unavailable === 1, 'The aborted offset counts as skipped for read committed.');
      transaction('replay');
      check(reads(P[0], P[0].pos[0]).join() === '1', 'Read committed skips the aborted record and reads the next one.');
      settings({'transaction-isolation': 'read_uncommitted'});
      transaction('replay');
      check(P[0].pos[0] === record.offset && reads(P[0], P[0].pos[0]).join() === '0,1', 'Read uncommitted can replay the aborted offset.');
    }],
    ['Edge', 'Empty transaction', check => {
      fresh();
      view('logs', 'delivery');
      transaction('begin');
      transaction('commit');
      check(transactions.state === 'COMMITTED' && transactions.committed === 0 && sent === 0,
        'An empty transaction commits immediately without appending records.');
    }],
    ['Edge', 'Timeout boundary', check => {
      fresh({consume: 0}, {transactionTimeout: 2});
      view('logs', 'delivery');
      transaction('begin');
      transaction('write');
      advance();
      check(transactions.state === 'OPEN', 'The transaction stays open before the timeout.');
      advance();
      check(transactions.state === 'ABORTED' && transactions.aborted === 1, 'The transaction aborts at the timeout boundary.');
    }],
    ...['commit', 'abort'].map(action => ['Edge', action === 'commit' ? 'Commit before replication' : 'Abort before replication', check => {
      fresh({consume: 0, replicate: 0, lagTimeout: 10});
      view('logs', 'delivery');
      transaction('begin');
      transaction('write');
      transaction(action);
      advance();
      check(transactions.state === (action === 'commit' ? 'COMMITTING' : 'ABORTING') && P[0].hw === 0,
        'The requested decision waits for the write to reach HW.');
      settings({replicate: 1});
      advance();
      check(transactions.state === (action === 'commit' ? 'COMMITTED' : 'ABORTED') && P[0].hw === 1,
        'Replication allows the transaction decision to complete.');
    }])
  ]);

  group('Retention and compaction', [
    ['Case', 'Overwrite a key and preserve offsets', check => {
      fresh({topics: 1, parts: 1});
      view('logs', 'storage');
      const previous = write('order', 'old');
      const latest = write('order', 'new');
      advance();
      compact();
      check(logStorage.isGap(P[0], previous.offset) && logStorage.recordAt(P[0], latest.offset)?.value === 'new',
        'Compaction removes the older value and keeps the newer value at its original offset.');
      compact();
      check(m('compacted') === 1 && logStorage.recordCount(P[0]) === 1, 'Re-running compaction makes no additional change.');
    }],
    ['Case', 'Retention advances the log start', check => {
      fresh({topics: 1, parts: 1, initial: 5, retention: 2, consume: 0});
      view('logs', 'storage');
      retain();
      check(P[0].start === 3 && P[0].hw === 5 && P[0].leo === 5 && logStorage.recordCount(P[0]) === 2,
        'Retention drops the prefix and preserves the high watermark and end offset.');
    }],
    ['Edge', 'Compaction on an empty log', check => {
      fresh();
      view('logs', 'storage');
      compact();
      check(m('compacted') === 0 && P.every(partition => partition.leo === 0), 'The empty logs remain unchanged.');
    }],
    ['Edge', 'Tombstone expiry boundary', check => {
      fresh({topics: 1, parts: 1}, {tombstoneGrace: 2});
      view('logs', 'storage');
      const previous = write('order', 'old');
      const tombstone = write('order', null);
      advance();
      compact();
      check(logStorage.isGap(P[0], previous.offset) && logStorage.recordAt(P[0], tombstone.offset)?.value === null,
        'Before expiry, the tombstone replaces the previous value.');
      advance();
      compact();
      check(logStorage.isGap(P[0], tombstone.offset) && logStorage.recordCount(P[0]) === 0,
        'At the grace boundary, the tombstone also becomes a gap.');
    }],
    ['Edge', 'Rewrite a deleted key', check => {
      fresh({topics: 1, parts: 1});
      view('logs', 'storage');
      write('order', 'old');
      const tombstone = write('order', null);
      advance();
      compact();
      const recreated = write('order', 'recreated');
      advance();
      compact();
      check(logStorage.isGap(P[0], tombstone.offset) && logStorage.recordAt(P[0], recreated.offset)?.value === 'recreated',
        'A newer value for the same key survives compaction.');
    }],
    ['Edge', 'Compaction respects an open transaction', check => {
      fresh({topics: 1, parts: 1});
      view('logs', 'storage');
      const previous = write('order', 'old');
      transaction('begin');
      const pending = write('order', 'new', 0, true);
      advance();
      compact();
      check(logStorage.recordCount(P[0]) === 2 && transactions.lastStableOffset(P[0]) === pending.offset,
        'Compaction leaves the previous stable value and the open replacement intact.');
      transaction('commit');
      compact();
      check(logStorage.isGap(P[0], previous.offset) && logStorage.recordAt(P[0], pending.offset)?.value === 'new',
        'After commit, compaction can remove the previous value.');
    }]
  ]);

  group('Combined regressions', [
    ['Combined', 'ISR drops between append and ACK', check => {
      fresh({topics: 1, parts: 1, minisr: 3});
      view('replicas', 'broker');
      const record = write('order');
      check(record.status === 'Waiting for ACK' && P[0].hw === 0, 'The record is appended but the producer is still waiting.');
      toggle(1);
      advance();
      check(record.status === 'ACK failed' && ackCount === 0, 'The write fails its ACK after ISR drops below the minimum.');
      check(P[0].hw === 1 && P[0].leo === 1 && logStorage.recordAt(P[0], record.offset)?.key === 'order',
        'The write remains in the log after the ACK fails.');
    }],
    ['Combined', 'Recover a leader by restoring quorum', check => {
      fresh({topics: 1, parts: 1});
      view('replicas', 'kraft');
      stopControllers();
      failPartitionLeader();
      check(P[0].leader === null && !quorum(), 'Leader loss leaves the partition unavailable without quorum.');
      restoreControllerQuorum();
      check(quorum() && P[0].leader === 1 && !B[0].online, 'Restoring controller quorum elects a new leader while the original stays offline.');
    }],
    ['Combined', 'Rebalance one group during another group’s reads', check => {
      fresh({topics: 1, parts: 2, initial: 8, groups: 2, consumers: 2, consume: 1, rebalanceDelay: 2});
      view('groups', 'consumer');
      advance(2);
      commit();
      advance();
      const moved = P[1];
      const checkpoint = moved.comm[0];
      const before = groupPosition(1);
      toggleConsumer(0, 1);
      advance();
      check(groupPosition(1) > before && moved.pos[0] === checkpoint + 1,
        'The unaffected group advances while the first group pauses.');
      settings({consume: 0});
      advance();
      check(consumerMembership.owner(0, 1) === 0 && moved.pos[0] === checkpoint,
        'The new owner starts at the last committed offset.');
    }],
    ['Combined', 'Transactional commit waits for the slow partition', check => {
      fresh({topics: 2, parts: 1, consume: 0, replicate: 1});
      view('logs', 'delivery');
      transaction('begin');
      const first = write('a', 'one', 0, true);
      const second = write('b', 'one', 1, true);
      write('b', 'two', 1, true);
      transaction('commit');
      advance();
      check(first.partition.hw === 1 && second.partition.hw === 1 && second.partition.leo === 2 && transactions.state === 'COMMITTING',
        'Replicating all writes on only the first partition leaves the commit pending.');
      advance();
      check(transactions.state === 'COMMITTED' && reads(first.partition).length === 1 && reads(second.partition).length === 2,
        'Both partitions become readable when the last write replicates.');
    }],
    ['Combined', 'Restart after retention overtakes the checkpoint', check => {
      fresh({topics: 1, parts: 1, initial: 8, retention: 3, consume: 2});
      view('groups', 'consumer');
      advance();
      commit();
      advance();
      retain();
      restart();
      check(P[0].start === 5 && P[0].pos[0] === 2 && lagParts().unavailable === 3,
        'The stored checkpoint is three offsets behind the new log start.');
      advance();
      check(P[0].pos[0] === 7 && P[0].comm[0] === 2, 'The next fetch resumes at the earliest retained offset.');
      commit();
      check(lagParts().unavailable === 0, 'A manual commit clears the expired part of lag.');
    }],
    ['Combined', 'Aborted tombstone preserves the previous value', check => {
      fresh({topics: 1, parts: 1}, {tombstoneGrace: 0});
      view('logs', 'storage');
      const previous = write('order', 'valid');
      transaction('begin');
      const tombstone = write('order', null, 0, true);
      advance();
      transaction('abort');
      compact();
      check(logStorage.recordAt(P[0], previous.offset)?.value === 'valid' && reads(P[0]).join() === String(previous.offset),
        'Read committed still sees the previous value after compaction.');
      check(transactions.markerAt(P[0], tombstone.offset)?.state === 'aborted', 'The tombstone is marked aborted.');
    }],
    ['Combined', 'Replication backlog moves through consumption and commit', check => {
      fresh({topics: 1, parts: 1, replicate: 0, lagTimeout: 10, consume: 0});
      view('groups', 'consumer');
      write();
      write();
      advance();
      check(lagParts().replication === 2, 'Two writes initially wait for replication.');
      settings({replicate: 2});
      advance();
      check(lagParts().replication === 0 && lagParts().ready === 2, 'After replication the records are ready to read.');
      settings({consume: 2});
      advance();
      check(lagParts().ready === 0 && lagParts().commit === 2, 'After consumption both offsets await commit.');
      commit();
      check(lag() === 0, 'The manual commit clears lag.');
    }]
  ]);

  function appendResult(passed, expectation) {
    const row = document.createElement('li');
    row.className = passed ? 'good' : 'bad';
    row.textContent = (passed ? 'Pass · ' : 'Fail · ') + expectation;
    results.append(row);
  }

  $('scenario-check-form').addEventListener('submit', event => {
    event.preventDefault();
    const scenario = cases[select.value];
    if (!scenario) return;

    results.replaceChildren();
    let passed = 0;
    let failed = 0;
    try {
      scenario.run((ok, expectation) => {
        if (ok) passed++;
        else failed++;
        appendResult(ok, expectation + ' (T+' + t + 's)');
      });
    } catch (error) {
      failed++;
      appendResult(false, error.message);
    }
    summary.textContent = scenario.name + ' · ' + passed + ' passed, ' + failed + ' failed';
    chooseInternal(labMode);
    render();
  });
})();
