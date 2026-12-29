<script lang="ts">
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  import Prose from '#lib/components/Prose.svelte';
  import data from '#lib/worker-sizing.json';
  import weights from '#lib/worker-weights.json';
  import { sizeFor } from '#lib/worker-size.ts';

  const sections = [
    { id: 'estimate', title: 'Estimate the size you need' },
    { id: 'memory', title: 'Memory' },
    { id: 'cpu', title: 'CPU' },
    { id: 'disk', title: 'Disk' },
    { id: 'see-also', title: 'See also' },
  ];

  let gigabytes = $state(1000);
  let recordBytes = $state(400);
  // Each record size is twice the one before it, as each worker size is, so every choice can change the estimate.
  const recordSizes = [
    { bytes: 200, logs: 'Cisco ASA or nginx access logs' },
    { bytes: 400, logs: 'application JSON or Palo Alto firewall logs' },
    { bytes: 800, logs: 'Suricata, FortiGate or Kubernetes container logs' },
    { bytes: 1600, logs: 'AWS CloudTrail events' },
  ];
  const size = $derived(gigabytes > 0 ? sizeFor(gigabytes, recordBytes) : undefined);
</script>

<GuideLayout
  title="Size a worker"
  description="How much memory, CPU and disk a Smeltr worker needs for what it runs."
  {sections}
>
  <h1>Size a worker</h1>
  <p class="lede">
    A worker sizes itself to its memory. Its CPU is one transform thread per core. Its disk is the
    state directory.
  </p>

  <h2 id="estimate">Estimate the size you need</h2>
  <div class="inputs" data-pagefind-ignore>
    <label
      >Uncompressed data per day, in GB<input type="number" min="1" bind:value={gigabytes} /></label
    >
    <label
      >Average record size<select bind:value={recordBytes}
        >{#each recordSizes as size (size.bytes)}<option value={size.bytes}
            >About {size.bytes.toLocaleString('en-US')} bytes, such as {size.logs}</option
          >{/each}</select
      ></label
    >
  </div>
  <div class="table-scroll" role="status">
    <table>
      <thead><tr><th>Workers</th><th>Cores per worker</th><th>Memory per worker</th></tr></thead>
      <tbody>
        {#if size}
          <tr><td>{size.workers}</td><td>{size.cores}</td><td>{size.gib} GiB</td></tr>
        {/if}
      </tbody>
    </table>
  </div>
  <p>
    This estimate is for one worker group that gets that much data at a steady rate. It includes no
    extra room. If the parts under <a href="#memory">Memory</a> add up to more than the memory here, give
    each worker that much. Then decide how much room to add for:
  </p>
  <ul>
    <li>Times of day when more data than average arrives</li>
    <li>Pipelines that do a lot of work for each record</li>
    <li><a href="#maintain-tables">Compaction of Iceberg and Delta tables</a></li>
    <li>Catching up after a worker or a destination was down</li>
  </ul>

  <h3 id="grow">Add cores before workers</h3>
  <p>
    To handle more data, give each worker more cores and memory before you add workers. Transform
    can use all the cores you give a worker. Larger workers are also better for compaction of
    Iceberg and Delta tables:
  </p>
  <ul>
    <li>
      Until a file is a day old, only the worker that wrote it compacts it. So with more workers, a
      table has more small files during that day.
    </li>
    <li>
      If the table has a sort order, adding cores to each worker can make its compaction faster.
    </li>
  </ul>
  <p>Add workers when:</p>
  <ul>
    <li>Your hosts have no more cores to give a worker</li>
    <li>You want data to keep flowing while a worker is down</li>
    <li>Compaction of your Iceberg or Delta tables falls behind</li>
    <li>
      A source that workers share, such as a Kafka topic, falls behind while the workers have idle
      CPU
    </li>
  </ul>

  <h2 id="memory">Memory</h2>
  <p>
    A worker uses 90% of its container's memory limit or host memory by default. If a leader runs in
    the same service, the worker leaves 2 GiB of that to the leader, but always uses at least half
    of the limit or host memory. <code>worker.runtime.memory</code> overrides the default to set the exact
    amount to use instead. The worker sets aside a minimum for each part below, and they can grow to share
    the rest up to the worker limit. More memory holds more data in flight, with no change to the configuration.
    A busy destination takes the room that idle ones leave.
  </p>
  <p>
    Give a worker at least the sum of the parts below for the sources and destinations its group
    runs. Every worker in a worker group runs the whole worker group's configuration, so size each
    one for all of it.
  </p>
  <div class="table-scroll">
    <table>
      <thead
        ><tr><th>Part</th><th>Least</th><th>Grows to</th><th>For each</th><th>Why</th></tr></thead
      >
      <tbody>
        {#each data.parts as p (p.id)}
          <tr>
            <td>{p.part}</td>
            <td><Prose text={p.least} /></td>
            <td><Prose text={p.most ?? ''} /></td>
            <td><Prose text={p.each} /></td>
            <td><Prose text={p.what} /></td>
          </tr>
        {/each}
      </tbody>
    </table>
  </div>
  <p>
    A stated <code>SMELTR_MEMORY_BUDGET_BYTES</code> fixes the columnar budget at what it states,
    and the worker sets it aside whole. A worker whose fixed parts add up to more than its memory
    limit still runs, but can be killed for memory under load. It logs a warning naming each part
    and its share, and the warning stays on Issues while it holds. Select the worker on Status and
    open
    <strong>Memory by part</strong> to see which part it is. Raise the limit, or lower
    <code>SMELTR_MEMORY_BUDGET_BYTES</code>.
  </p>
  <p>
    Set a memory limit on every worker container, so the worker sizes itself to what it may really
    use. Except for those that match by <code>regex</code>, lookup tables are read from disk as they
    are needed and are not counted here.
  </p>
  <p>
    <code>smeltr_memory_peak_bytes</code> shows how much of the columnar budget batches have needed. A
    peak well under the budget means the budget can come down.
  </p>

  <h3 id="share-memory">Change how memory is shared</h3>
  <p>
    Change a weight when one part of a worker runs short of memory while another has room. To see
    how much each part uses, select the worker on Status and open <strong>Memory by part</strong>.
  </p>
  <ul>
    <li><code>worker.runtime.sources_weight</code> for sources</li>
    <li><code>worker.runtime.destinations_weight</code> for destinations</li>
    <li><code>worker.runtime.maintenance_weight</code> for table maintenance</li>
  </ul>
  <p>
    Raise a weight to give that part more memory. The other parts then get less. By default, sources
    have a weight of 1, destinations 2 and table maintenance 3. These weights apply however many
    sources and destinations the worker runs. A part that the worker does not run gets no memory.
  </p>
  <p>
    Kafka sources never use more than the limit in the table above. The worker's other sources share
    the rest of the sources' memory. If the worker has no other sources, destinations and table
    maintenance share the rest.
  </p>
  <p>
    This table shows the memory each part can use beyond its minimum. The example worker may use 16
    GiB and 16 cores, and runs one HTTP receiver and one Delta destination with maintain table on.
  </p>
  <div class="table-scroll">
    <table>
      <thead
        ><tr><th>Weights</th><th>Sources</th><th>Destinations</th><th>Table maintenance</th></tr
        ></thead
      >
      <tbody>
        {#each weights as w (w.weights)}
          <tr
            ><td><Prose text={w.weights} /></td><td>{w.sources}</td><td>{w.destinations}</td><td
              >{w.maintenance}</td
            ></tr
          >
        {/each}
      </tbody>
    </table>
  </div>
  <p>Give every worker in a worker group the same weights. Restart a worker to apply a change.</p>

  <h2 id="cpu">CPU</h2>
  <p>
    Transform does most of the CPU work, and it runs one thread per core the worker may use. Readers
    and destinations run threads of their own that mostly wait on the network, except a receiver
    decompressing gzip and an object destination compressing its files. Start with the
    <a href="#estimate">estimate</a> and the room you add to it. Add cores while CPU stays high under
    normal load.
  </p>
  <p>
    The cores a worker counts are its CPU limit, or the host's cores when it has none. A container
    with a CPU request and no limit counts every core on its node. Set
    <code>worker.runtime.thread_limit</code> to its request, or give it a CPU limit.
  </p>

  <h3 id="maintain-tables">If a worker maintains Iceberg or Delta tables</h3>
  <p>
    This applies only if the worker group has an Iceberg or Delta destination with
    <code>maintainTable</code> on. <code>maintainTable</code> is on by default. Compaction of the
    destination's tables then adds to what a worker needs. It can keep one core busy. If no core is
    free, it takes CPU time from the worker's other work. If a table has a sort order, compaction
    also uses the worker's free cores, and gives them up when other work needs them. It also takes a
    share of the worker's <a href="#share-memory">memory</a>.
  </p>
  <ul>
    <li>
      If other programs on the worker's host need some of its cores, set
      <code>worker.runtime.thread_limit</code> below the number of cores the worker has. Transform then
      has fewer threads, and compaction of a table with a sort order takes longer.
    </li>
    <li>If another tool maintains the table, turn off <code>maintainTable</code>.</li>
  </ul>

  <h2 id="disk">Disk</h2>
  <p>
    The state directory holds the worker's credential, its clone of the configuration repository,
    lookup tables, and what its sources save.
  </p>
  <p>Start with 10 GiB for each worker. Give a worker more if any of these apply:</p>
  <ul>
    <li>
      <strong>It runs a receiver and has more than 8 GiB of memory.</strong> A receiver that stops saves
      the records it has not delivered. Add the memory it has beyond 8 GiB. For example, add 24 GiB for
      a worker with 32 GiB of memory.
    </li>
    <li>
      <strong>It uses lookup tables.</strong> Add four times their size. Each table has an index, which
      can be nearly as large as the table. A new version of both arrives before the old ones are removed.
      For example, add 20 GiB for 5 GiB of tables.
    </li>
    <li>
      <strong>
        A source on it lists objects or files and has <code>afterCommit</code> set to
        <code>keep</code>.
      </strong>
      The worker keeps an entry for each one. Add 4 GiB for every 10 million objects or files.
    </li>
  </ul>
  <p>
    Once the disk is full, the worker takes no new configuration, lookup table or source handoff.
  </p>

  <h2 id="see-also">See also</h2>
  <ul>
    <li><a href="/docs/enroll-worker/kubernetes">Enroll workers on Kubernetes</a></li>
    <li><a href="/docs/reference">Startup configuration reference</a></li>
    <li><a href="/docs/logs-metrics">Logs and metrics</a></li>
  </ul>
</GuideLayout>

<style>
  .inputs {
    display: flex;
    flex-wrap: wrap;
    gap: 0.75rem;
    margin: 1rem 0;
  }
  label {
    display: grid;
    gap: 0.4rem;
    min-width: 0;
    font-size: var(--text-label);
    font-weight: 600;
  }
  select {
    min-width: 0;
    max-width: 100%;
  }
</style>
