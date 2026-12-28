<script lang="ts">
  import { highlight } from '#lib/highlight/highlight.ts';
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  import ProductScreenshot from '#lib/components/ProductScreenshot.svelte';
  import KindSettings from '#lib/components/KindSettings.svelte';
  import FieldsTable from '#lib/components/FieldsTable.svelte';
  import { SOURCES, kind } from '#lib/connector-reference.ts';
  import examples from '#lib/connector-examples.json';
  const sections = [
    { id: 'before-you-start', title: 'Prepare the account and directory' },
    { id: 'example', title: 'Configure the source' },
    { id: 'verify', title: 'Verify delivery' },
    { id: 'troubleshooting', title: 'Troubleshooting' },
    { id: 'settings', title: 'Settings' },
    { id: 'fields-it-gives', title: 'Source fields' },
    { id: 'how-it-works', title: 'Directory polling and delivery' },
    { id: 'when-it-reads', title: 'When it reads a file' },
    { id: 'see-also', title: 'See also' },
  ];
  const json = (value: unknown) => JSON.stringify(value, null, 2);
</script>

<GuideLayout
  title="SFTP source"
  description="Smeltr polls an SFTP directory and its subdirectories for files under a prefix. Configure the source and verify delivery."
  {sections}
>
  <h1>SFTP</h1>
  <p class="lede">
    Smeltr polls an SFTP directory and its subdirectories for files under a prefix. The account
    needs write access if you want Smeltr to move or delete delivered files.
  </p>
  <p>
    One worker per group lists the directory. By default, a file must remain unchanged across two
    consecutive listings. Check <a href="#when-it-reads">when to read a file</a> if uploads can pause.
  </p>

  <h2 id="before-you-start">Prepare the account and directory</h2>
  <p>
    <strong>The example moves files after delivery.</strong> To leave the originals in place, set
    <code>afterCommit</code>
    to <code>keep</code>. If you use <code>move</code>, choose a <code>movePrefix</code> outside the input
    prefix.
  </p>
  <ul>
    <li>
      Grant the SFTP user list and read access to the directory and its subdirectories. For <code
        >delete</code
      >
      or <code>move</code>, also grant directory write access so Smeltr can remove or rename files.
    </li>
    <li>
      Put the user's password, or its private key, in a <a href="/docs/secrets">credential</a>. The
      private key is an unencrypted RSA, ed25519 or ECDSA key in OpenSSH's format.
    </li>
    <li>
      Ask the server's administrator for the fingerprint of each of its host keys, such as <code
        >SHA256:…</code
      >. A server can have several, and the form shows the fingerprint of one.
    </li>
  </ul>

  <h2 id="example">Configure the source</h2>
  <p>
    In <a href="/docs/sources#create">Build → Routes</a>, choose <strong>+ Add source</strong>. Set
    the server, username, base directory and input prefix. Choose a password or private key for the
    account.
  </p>
  <p>
    Under <strong>host key</strong>, choose <strong>Get key</strong>. A worker reads the key from
    the server without signing in, and the form shows the key's fingerprint. Check that it is one
    the server's administrator gave you. If it is not, do not save. The worker may have reached
    another server.
  </p>
  <p>
    This example signs in with a private key, reads one record per line from <code
      >/srv/export/incoming</code
    >
    and renames delivered files into <code>done/</code>.
  </p>
  <pre><code>{@html highlight(json(examples.sftpSource))}</code></pre>
  <ProductScreenshot
    source="sftp-source-form"
    height={3000}
    crop={{ x: 608, y: 392, width: 1664, height: 2216 }}
    alt="The SFTP form in the add source dialog: id partner-drop, host sftp.example.com, username smeltr, a private key, the host key, directory /srv/export, prefix incoming/, after commit move to done/."
    caption="The same source in the add source dialog, before you pick its private key."
  />

  <h2 id="verify">Verify delivery</h2>
  <ol>
    <li>
      Upload a test file containing a unique line under the input prefix. Allow two poll intervals
      for discovery.
    </li>
    <li>
      Find the line at the destination. Check the worker column on Routes for the assigned worker.
    </li>
    <li>
      Check the file after delivery. With <code>keep</code>, it stays in place and the worker column
      shows the ledger count. With <code>move</code>, look under <code>movePrefix</code>. With
      <code>delete</code>, confirm the original is gone.
    </li>
  </ol>

  <h2 id="troubleshooting">Troubleshooting</h2>
  <dl>
    <dt><strong>the server's host key is not the one configured</strong></dt>
    <dd>
      The source did not sign in. Ask the server's administrator whether the server's host keys
      changed, and for the fingerprint of each key it has now. If they changed, open the source and
      choose <strong>Get key</strong>. If the form shows one of the administrator's fingerprints,
      save and deploy. If the keys did not change, or the form shows another fingerprint, do not
      accept the new key. Check that <code>host</code> names the right server.
    </dd>
    <dt><strong>the server refused the password given for user …</strong></dt>
    <dd>
      The server does not accept that password, or, for a private key, that key, for
      <code>username</code>. Check the credential's value, and for a key, that the user's
      <code>authorized_keys</code> on the server holds its public half.
    </dd>
    <dt><strong>no connection within 30s</strong></dt>
    <dd>
      Connecting and signing in did not finish. Check that the worker host can reach <code
        >host</code
      >
      on <code>port</code>, and that the port is the server's SSH port.
    </dd>
    <dt><strong>Nothing arrives</strong></dt>
    <dd>
      Unless <code>readWhen</code> is <code>immediately</code>, the source waits before it reads a
      file, so allow two poll intervals. Check that the file's path under <code>directory</code>
      starts with
      <code>prefix</code>, and the worker log for the reason a listing failed. With
      <code>keep</code>, a subdirectory under the prefix that the user may not read fails the whole
      listing; with <code>delete</code> or
      <code>move</code> the source skips it with a warning.
    </dd>
    <dt>
      <strong
        >listing takes longer than the source's poll interval, so new objects or files are read late</strong
      >
    </dt>
    <dd>
      If the files may be read later, raise <code>pollIntervalSecs</code>. You can also list less
      with a longer <code>prefix</code>, or with <code>afterCommit</code> set to <code>delete</code>
      or <code>move</code>. After either change, the source can read again a file it has already
      read.
    </dd>
    <dt><strong>The worker column is empty</strong></dt>
    <dd>Check that at least one worker in the group is running and can reach the leader.</dd>
  </dl>

  <h2 id="settings">Settings</h2>
  <p>See also the settings <a href="/docs/sources#settings">common to all sources</a>.</p>
  <KindSettings group={SOURCES} type="sftp" />

  <h2 id="fields-it-gives">Source fields</h2>
  <p>
    <code>__source.bucket</code> holds the directory, and <code>__source.key</code> the file's path under
    it.
  </p>
  <FieldsTable names={kind(SOURCES, 'sftp').fields ?? []} />

  <h2 id="how-it-works">Directory polling and delivery</h2>
  <p>
    Every <code>pollIntervalSecs</code> the source lists <code>directory</code> and each
    subdirectory that may hold a path starting with <code>prefix</code>. It reads regular files
    only: it skips a link. A file's version is its size and modification time. The source reads a
    file it finds new or changed once the next listing finds it the same, and reads it again whole
    if it changes after that. <code>readWhen</code> sets another wait. The source does not see a rewrite
    to the same size within the same second as a change.
  </p>
  <p>
    The source decompresses a gzip, zstd, framed snappy or framed lz4 file first and reads any other
    as it is.
  </p>
  <p>
    The source skips the files an <a href="/docs/destinations/sftp">SFTP destination</a> writes under
    a hidden temporary name before renaming them into place, so it reads a file such a destination writes
    only once it is whole.
  </p>
  <h3>One worker reads it</h3>
  <p>
    Normally, only one worker in the group reads this source. If the leader misses three heartbeats
    from that worker, the next worker in the group to report this source can take over. It resumes
    from the last progress the leader saved, so you may receive duplicate records.
  </p>
  <h3>After commit</h3>
  <p>
    Once Smeltr delivers every record of a file, the source does what <code>afterCommit</code> says:
  </p>
  <ul>
    <li>
      <code>keep</code> leaves the file and records its path and version in a
      <strong>ledger</strong>, which the worker reports to the leader. The next worker to read the
      source reads only what the ledger does not hold. Every poll lists everything under the prefix.
    </li>
    <li><code>delete</code> removes the file.</li>
    <li>
      <code>move</code> renames the file on the server, from under <code>prefix</code> to under
      <code>movePrefix</code>, creating the directories it needs. The rename replaces a file already
      at the new path.
    </li>
  </ul>
  <p>
    With <code>delete</code> or <code>move</code>, the directory is its own queue and the source
    keeps no ledger. Either one first checks that the file still holds the version the source read;
    the source leaves a file changed since in place and reads it again.
  </p>
  <p>
    A file handed out five times and never delivered counts as unreadable, and is not read again
    until it changes. With <code>keep</code> it goes into the ledger as read; with
    <code>delete</code>
    or
    <code>move</code> it stays where it is. With <code>delete</code> or <code>move</code> only the assigned
    worker remembers it, so a restart or a newly assigned worker hands it out again.
  </p>
  <h3>Start</h3>
  <p>
    <code>start</code> says what the source reads first. <code>everything</code> reads every file
    its first listing finds. <code>new</code> reads only files that arrive or change after the source
    first starts. After a restart, it also reads those that arrived while it was stopped. It goes by each
    file's modification time on the server. It skips a file whose time is before the source start time,
    even a file that arrives later. Such a file is, for example, one copied in with its original time
    kept.
  </p>
  <p>
    The source's progress belongs to its name and to its user, host, port, directory and prefix.
    Renamed, or pointed anywhere else, it starts afresh.
  </p>
  <p>
    Once you remove the source and deploy, the leader forgets its progress, so a rollback that
    brings the source back starts it afresh.
  </p>
  <h3>The host key</h3>
  <p>
    The source connects only to the server holding the key in <code>hostKey</code>, and asks the
    server for a key of that kind only, so a server holding keys of several kinds shows the one
    pinned. The source refuses a server offering any other key before it signs in.
  </p>
  <p>
    To set <code>hostKey</code> without the form, copy a key from one of the server's
    <code>/etc/ssh/ssh_host_*_key.pub</code> files.
  </p>

  <h2 id="when-it-reads">When it reads a file</h2>
  <p>
    A file read while it is still being written is read only in part. <code>readWhen</code> sets how the
    source waits for the writer to finish. Pick it by how files are written:
  </p>
  <table>
    <thead
      ><tr
        ><th scope="col"><code>readWhen</code></th><th scope="col">Pick it when</th><th scope="col"
          >Reads a file</th
        ><th scope="col">Trade-off</th></tr
      ></thead
    >
    <tbody>
      <tr
        ><td><code>unchanged</code>, the default</td><td
          >The writer may still be writing when a listing runs.</td
        ><td
          >Once two listings in a row find it the same: one to two poll intervals after its last
          write.</td
        ><td
          >Every new file waits for a second listing, even one written long ago. The source
          remembers at most 10,000 waiting files. More wait for later listings.</td
        ></tr
      >
      <tr
        ><td><code>immediately</code></td><td
          >The writer uploads each file whole, or writes it under another name and renames it into
          place when done.</td
        ><td>At the first listing that shows it.</td><td
          >A file still being written is read only in part.</td
        ></tr
      >
      <tr
        ><td><code>settled</code></td><td
          >As for <code>unchanged</code>, when more than 10,000 new files can wait at once.</td
        ><td
          >Once a poll interval has passed since its modification time, so a file written long ago
          is read at the first listing.</td
        ><td
          >A file still being written is read if the server's clock is a poll interval or more
          behind the worker's.</td
        ></tr
      ></tbody
    >
  </table>
  <p>
    With <code>unchanged</code> or <code>settled</code>, a writer that pauses in the middle of a
    file for a poll interval or more looks finished. Set <code>pollIntervalSecs</code> above the longest
    pause. Every read then waits longer.
  </p>

  <h2 id="see-also">See also</h2>
  <ul>
    <li><a href="/docs/sources">Sources</a></li>
    <li><a href="/docs/sources/s3-list">Amazon S3</a></li>
    <li><a href="/docs/sources/gcs-list">Google Cloud Storage</a></li>
    <li><a href="/docs/sources/azure-blob-list">Azure Blob Storage</a></li>
    <li><a href="/docs/destinations/sftp">SFTP destination</a></li>
    <li><a href="/docs/secrets">Secrets & credentials</a></li>
    <li><a href="/docs/delivery#recovery">Recover and replay</a></li>
  </ul>
</GuideLayout>

<style>
  dd {
    margin: 0.35rem 0 1.25rem;
  }
</style>
