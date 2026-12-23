<script lang="ts">
  import { highlight } from '#lib/highlight/highlight.ts';
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  import KindSettings from '#lib/components/KindSettings.svelte';
  import FieldsTable from '#lib/components/FieldsTable.svelte';
  import { DESTINATIONS, kind } from '#lib/connector-reference.ts';
  import examples from '#lib/connector-examples.json';
  const sections = [
    { id: 'before-you-start', title: 'Prepare the directory and SSH access' },
    { id: 'example', title: 'Configure the destination' },
    { id: 'verify', title: 'Verify the first write' },
    { id: 'troubleshooting', title: 'Troubleshooting' },
    { id: 'settings', title: 'Settings' },
    { id: 'fields-it-reads', title: 'Per-record overrides' },
    { id: 'how-it-works', title: 'File naming and upload timing' },
    { id: 'see-also', title: 'See also' },
  ];
  const json = (value: unknown) => JSON.stringify(value, null, 2);
</script>

<GuideLayout
  title="SFTP destination"
  description="Smeltr uploads batches to an SFTP server and renames each completed file so readers only see finished output at the final path. Configure the destination and verify the first write."
  {sections}
>
  <h1>SFTP</h1>
  <p class="lede">
    Smeltr uploads batches to an SFTP server and renames each completed file so readers only see
    finished output at the final path.
  </p>

  <h2 id="before-you-start">Prepare the directory and SSH access</h2>
  <ul>
    <li>
      Create the base directory on the server. Smeltr creates subdirectories specified by the prefix
      as needed.
    </li>
    <li>
      Grant the SFTP account permission to create files and directories and to rename files in the
      base directory.
    </li>
    <li>
      Ask the server's administrator for the fingerprint of each of its host keys, such as <code
        >SHA256:…</code
      >. A server can have several, and the form shows the fingerprint of one.
    </li>
    <li>
      Put the account's password, or its private key, in a <a href="/docs/secrets">credential</a>.
      The private key is an unencrypted RSA, ed25519 or ECDSA key in OpenSSH's format.
    </li>
  </ul>

  <h2 id="example">Configure the destination</h2>
  <p>
    In <a href="/docs/destinations#create">Build → Destinations</a>, choose
    <strong>+ Add destination</strong>. Set the server, username and existing base directory. Store
    the user’s private key separately.
  </p>
  <p>
    Under <strong>host key</strong>, choose <strong>Get key</strong>. A worker reads the key from
    the server without signing in, and the form shows the key's fingerprint. Check that it is one
    the server's administrator gave you. If it is not, do not save. The worker may have reached
    another server.
  </p>
  <p>
    This example signs in as <code>smeltr</code> using <code>SFTP_PRIVATE_KEY</code> on each worker. The
    connection fails if the server presents a different host key.
  </p>
  <pre><code>{@html highlight(json(examples.sftpDestination))}</code></pre>

  <h2 id="verify">Verify the first write</h2>
  <ol>
    <li>
      Send a record with a unique value. Allow up to <code>fileIntervalSecs</code> for the file to close.
    </li>
    <li>
      Check the output directory and prefix for the completed file. Open it and confirm the record
      is present under the final filename.
    </li>
  </ol>

  <h2 id="troubleshooting">Troubleshooting</h2>
  <dl>
    <dt><strong>the server's host key is not the one configured</strong></dt>
    <dd>
      The destination did not sign in. Ask the server's administrator whether the server's host keys
      changed, and for the fingerprint of each key it has now. If they changed, open the destination
      and choose <strong>Get key</strong>. If the form shows one of the administrator's
      fingerprints, save and deploy. If the keys did not change, or the form shows another
      fingerprint, do not accept the new key. Check that <code>host</code> names the right server.
    </dd>
    <dt><strong>the server refused the password given for user …</strong></dt>
    <dd>
      With a private key, the text names it in place of the password. Check <code>username</code>,
      and that the credential holds that user's password, or a private key whose public half the
      server accepts for that user.
    </dd>
    <dt><strong>no connection within 30s</strong></dt>
    <dd>
      Connecting and signing in did not finish. Check that the worker host can reach
      <code>host</code> on <code>port</code>.
    </dd>
    <dt><strong>writing … no answer within …</strong></dt>
    <dd>
      The server stopped answering while the worker made a folder, wrote the named file or renamed
      it. With <code>stallAfterSecs</code> at 30 or less, an unreachable host shows this too, before the
      30s connection limit runs out.
    </dd>
    <dt><strong>Writing fails with a file not found</strong></dt>
    <dd>Create <code>directory</code> on the server.</dd>
    <dt><strong>Writing fails with permission denied</strong></dt>
    <dd>
      Check that the user may create files and folders in <code>directory</code> and rename files there.
    </dd>
  </dl>

  <h2 id="settings">Settings</h2>
  <p>
    See also the settings <a href="/docs/destinations#settings">common to all destinations</a>.
  </p>
  <KindSettings group={DESTINATIONS} type="sftp" />

  <h2 id="fields-it-reads">Per-record overrides</h2>
  <FieldsTable names={kind(DESTINATIONS, 'sftp').reads ?? []} />

  <h2 id="how-it-works">File naming and upload timing</h2>
  <p>
    Smeltr names each file <code
      >&lt;directory&gt;/&lt;prefix&gt;&lt;random id&gt;.&lt;extension&gt;</code
    >. It keeps one file open per prefix across batches. Parquet, Avro and CSV also use separate
    files for different record types.
  </p>
  <p>Smeltr closes the file when any of these conditions applies.</p>
  <ul>
    <li>The size on disk reaches <code>maxObjectBytes</code>.</li>
    <li>The <code>fileIntervalSecs</code> interval ends.</li>
    <li>The destination reaches its share of worker memory.</li>
    <li>
      Opening another file would exceed the limit of 64. Smeltr closes the least recently written
      file first.
    </li>
  </ul>
  <p>
    Smeltr acknowledges a batch after writing every file that contains its records. Smeltr creates
    any missing subdirectories under the base directory.
  </p>
  <p>
    It writes a file under a hidden temporary name in the same folder, a dot, its own name and a
    tag, ending in <code>.tmp</code>, such as
    <code>.3f9c…e1.ndjson.gz.4182-7-123456789.tmp</code>. Once it has written every byte, it renames
    the file to its own name, so a reader sees the whole file or none of it. An
    <a href="/docs/sources/sftp">SFTP source</a> skips these temporary files.
  </p>
  <p>
    Two files never share a name, so records written again after a failure make new files. On a
    failure the destination deletes the files it already finished, best effort; one it cannot delete
    holds records that are delivered twice. When the rename fails, the destination removes the
    temporary file; a connection lost while writing can leave one behind, which is safe to delete.
  </p>
  <p>
    One SSH connection carries the destination's writes. It connects only to a server that shows the
    pinned host key, and asks the server for that key's algorithm alone. The destination closes a
    connection that stops answering, and the next write opens a new one.
  </p>
  <p>
    To set <code>hostKey</code> without the form, copy a key from one of the server's
    <code>/etc/ssh/ssh_host_*_key.pub</code> files.
  </p>

  <h2 id="see-also">See also</h2>
  <ul>
    <li><a href="/docs/destinations">Destinations</a></li>
    <li><a href="/docs/sources/sftp">SFTP source</a></li>
    <li><a href="/docs/destinations/s3">Amazon S3 destination</a></li>
    <li><a href="/docs/secrets">Secrets & credentials</a></li>
  </ul>
</GuideLayout>

<style>
  dd {
    margin: 0.35rem 0 1.25rem;
  }
</style>
