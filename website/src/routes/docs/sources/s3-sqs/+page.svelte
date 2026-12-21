<script lang="ts">
  import { highlight } from '#lib/highlight/highlight.ts';
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  import ProductScreenshot from '#lib/components/ProductScreenshot.svelte';
  import KindSettings from '#lib/components/KindSettings.svelte';
  import FieldsTable from '#lib/components/FieldsTable.svelte';
  import { SOURCES, kind } from '#lib/connector-reference.ts';
  import examples from '#lib/connector-examples.json';
  const sections = [
    { id: 'before-you-start', title: 'Connect S3 notifications to SQS' },
    { id: 'example', title: 'Configure the source' },
    { id: 'verify', title: 'Verify delivery' },
    { id: 'troubleshooting', title: 'Troubleshooting' },
    { id: 'settings', title: 'Settings' },
    { id: 'fields-it-gives', title: 'Source fields' },
    { id: 'how-it-works', title: 'Queue visibility and retries' },
    { id: 'see-also', title: 'See also' },
  ];
  const json = (value: unknown) => JSON.stringify(value, null, 2);
</script>

<GuideLayout
  title="Amazon S3 via SQS source"
  description="Smeltr reads S3 objects announced by an SQS queue. Configure the source and verify delivery."
  {sections}
>
  <h1>Amazon S3 via SQS</h1>
  <p class="lede">
    Smeltr reads S3 objects announced by an SQS queue. After delivering every record from an object,
    Smeltr deletes the notification from the queue.
  </p>
  <p>
    S3 can notify SQS directly, through SNS or through EventBridge. Grant workers read access to
    each bucket that sends notifications.
  </p>

  <h2 id="before-you-start">Connect S3 notifications to SQS</h2>
  <ul>
    <li>
      Create an SQS queue in the bucket's region, and have the bucket's object-created events reach
      it by one of these:
      <ul>
        <li>
          <strong>Directly</strong>: AWS describes it in
          <a
            href="https://docs.aws.amazon.com/AmazonS3/latest/userguide/ways-to-add-notification-config-to-bucket.html"
            >Configuring a bucket for notifications</a
          >.
        </li>
        <li>
          <strong>Through SNS</strong>: send the bucket's events to an SNS topic and
          <a href="https://docs.aws.amazon.com/sns/latest/dg/subscribe-sqs-queue-to-sns-topic.html"
            >subscribe the queue to the topic</a
          >. Raw message delivery may be on or off.
        </li>
        <li>
          <strong>Through EventBridge</strong>:
          <a
            href="https://docs.aws.amazon.com/AmazonS3/latest/userguide/enable-event-notifications-eventbridge.html"
            >turn on EventBridge</a
          >
          for the bucket, and add a rule that sends its <code>Object Created</code> events to the queue.
        </li>
      </ul>
    </li>
    <li>
      Give the queue a
      <a
        href="https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-dead-letter-queues.html"
        >dead-letter queue</a
      >, so a message the source cannot use stops returning: one whose object it cannot read, or one
      that is not about S3 at all, such as another message on the same SNS topic.
    </li>
    <li>
      Allow the credentials Smeltr uses <code>sqs:ReceiveMessage</code>,
      <code>sqs:ChangeMessageVisibility</code> and <code>sqs:DeleteMessage</code> on the queue, and
      <code>s3:GetObject</code> on the buckets. A versioned bucket also needs
      <code>s3:GetObjectVersion</code>. Allow <code>sqs:GetQueueAttributes</code> too for the source to
      report the queue's depth as its lag; without it the source reads the same, and reports no lag.
    </li>
  </ul>

  <h2 id="example">Configure the source</h2>
  <p>
    In <a href="/docs/sources#create">Build → Routes</a>, choose <strong>+ Add source</strong>. Set
    <code>queueUrl</code> to the queue receiving object creation events. Check access to the queue and
    the objects referenced by its messages.
  </p>
  <p>This example uses the worker’s AWS credentials and reads one record per line.</p>
  <pre><code>{@html highlight(json(examples.s3SqsSource))}</code></pre>
  <ProductScreenshot
    source="s3-sqs-source-form"
    height={2600}
    crop={{ x: 608, y: 446, width: 1664, height: 1708 }}
    alt="The S3 via SQS form in the add source dialog: id bucket-logs, its queue URL, framing lines."
    caption="The same source in the add source dialog."
  />

  <h2 id="verify">Verify delivery</h2>
  <ol>
    <li>
      Upload an object with a unique line to a key that matches the bucket’s notification filters.
      Check that S3 sends an event to SQS.
    </li>
    <li>
      Find the line at the destination. On an otherwise idle queue, the message count should return
      to zero after delivery.
    </li>
  </ol>

  <h2 id="troubleshooting">Troubleshooting</h2>
  <dl>
    <dt><strong>Nothing arrives</strong></dt>
    <dd>
      Check that the bucket's object-created events reach this queue, and that the queue's access
      policy lets the sender in: S3 when the bucket sends directly, SNS when it goes through a
      topic, whose own access policy must also let S3 publish to it, EventBridge when it goes
      through a rule. For EventBridge, also check that the bucket has EventBridge turned on.
    </dd>
    <dt><strong>The same object is read again and again</strong></dt>
    <dd>
      The source cannot read the object: check <code>s3:GetObject</code> on its bucket and the worker
      log for the reason. A dead-letter queue stops the repeats.
    </dd>
  </dl>

  <h2 id="settings">Settings</h2>
  <p>See also the settings <a href="/docs/sources#settings">common to all sources</a>.</p>
  <KindSettings group={SOURCES} type="s3Sqs" />

  <h2 id="fields-it-gives">Source fields</h2>
  <FieldsTable names={kind(SOURCES, 's3Sqs').fields ?? []} />

  <h2 id="how-it-works">Queue visibility and retries</h2>
  <p>
    The source reads the object version the notification names, and decodes a URL-encoded key. The
    source deletes a message that announces anything other than a created object without reading
    anything. A message that is not about S3 at all stays on the queue, like one whose object the
    source cannot read.
  </p>
  <p>
    The source decompresses a gzip, zstd, framed snappy or framed lz4 object first and reads any
    other as it is.
  </p>
  <p>
    The source keeps a message hidden while it reads the message's objects and Smeltr delivers them,
    and deletes it once Smeltr commits every record of every object it names. It never deletes a
    message whose object it cannot read.
  </p>

  <h2 id="see-also">See also</h2>
  <ul>
    <li><a href="/docs/sources">Sources</a></li>
    <li><a href="/docs/destinations/s3">Amazon S3 destination</a></li>
    <li><a href="/docs/delivery#recovery">Recover and replay</a></li>
  </ul>
</GuideLayout>

<style>
  dd {
    margin: 0.35rem 0 1.25rem;
  }
</style>
