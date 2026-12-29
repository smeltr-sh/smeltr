<script lang="ts">
  import GuideLayout from '#lib/components/GuideLayout.svelte';

  const sections = [
    { id: 'cpu', title: 'CPU' },
    { id: 'memory', title: 'Memory' },
    { id: 'disk', title: 'Disk' },
    { id: 'see-also', title: 'See also' },
  ];
</script>

<GuideLayout
  title="Size a leader"
  description="How much CPU, memory and disk a Smeltr leader needs for the workers it serves."
  {sections}
>
  <h1>Size a leader</h1>
  <p class="lede">
    Start with 2 cores, 2 GiB of memory and 25 GiB of disk. That is enough for 100 workers that each
    run 10 routes.
  </p>

  <h2 id="cpu">CPU</h2>
  <p>Start with 2 cores.</p>
  <p>
    Give the leader more if your workers run more than 1,000 routes in total. Count a route once for
    each worker that runs it, so 100 workers that each run 10 routes count as 1,000. Add 1 core for
    each further 1,000 routes.
  </p>

  <h2 id="memory">Memory</h2>
  <p>Start with 2 GiB. This includes room for sample captures and pipeline previews.</p>
  <p>
    Give the leader more if your workers run more than 1,000 routes in total, counted the same way
    as for CPU. Add 1 GiB for each further 1,000 routes.
  </p>
  <p>
    If you run the leader and a worker as one standalone service, give the service 2 GiB more than
    you would give <a href="/docs/enroll-worker/sizing">the worker</a> alone. The worker leaves that
    2 GiB to the leader, or less if the service has less than 5 GiB. If your leader needs more than
    2 GiB, set <code>worker.runtime.memory</code> to what the worker needs, and give the service that
    much plus what the leader needs.
  </p>

  <h2 id="disk">Disk</h2>
  <p>
    The leader's data directory holds its databases, the configuration repository and lookup tables.
    The databases grow for the first 30 days, because the leader keeps statistics for 30 days.
  </p>
  <p>Start with 25 GiB. Give the leader more if any of these apply:</p>
  <ul>
    <li>
      <strong>You have more than 100 workers.</strong> Add 1 GiB for each further 100 workers.
    </li>
    <li>
      <strong>Your workers run more than 1,000 routes in total.</strong> Count a route once for each worker
      that runs it. Add 2 GiB for each further 1,000 routes.
    </li>
    <li>
      <strong>Your worker groups run more than 1,000 routes in total.</strong> Count a route once for
      each worker group that runs it. Add 5 GiB for each further 1,000 routes.
    </li>
    <li>
      <strong>Your Kafka sources read more than 4,000 partitions in total.</strong> Count a partition
      once for each worker group that reads it. Add 1 GiB for each further 4,000 partitions.
    </li>
    <li>
      <strong>Your pipelines have more than 2,000 steps in total.</strong> Count a pipeline's steps once
      for each worker group that runs it. Add 1 GiB for each further 2,000 steps.
    </li>
    <li>
      <strong>You use lookup tables.</strong> Add ten times their size. By default, the leader keeps five
      versions of each table. Each version can also have an index that is about as large as the table.
    </li>
  </ul>
  <p>
    For example, give the leader 32 GiB for 200 workers in 20 worker groups, where each worker runs
    10 routes, with 400 MiB of lookup tables: the first 25 GiB, 1 GiB for the workers, 2 GiB for the
    routes and 4 GiB for the lookup tables.
  </p>

  <h2 id="see-also">See also</h2>
  <ul>
    <li><a href="/docs/enroll-worker/sizing">Size a worker</a></li>
    <li><a href="/docs/reference">Startup configuration reference</a></li>
    <li><a href="/docs/backup-recovery">Backup and recovery</a></li>
  </ul>
</GuideLayout>
