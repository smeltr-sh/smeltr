<script lang="ts">
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  const sections = [
    { id: 'read', title: 'Read from the system' },
    { id: 'write', title: 'Write to the system' },
    { id: 'see-also', title: 'See also' },
  ];
</script>

<GuideLayout
  title="A system with no connector"
  description="Run a program of your own that POSTs to an HTTP receiver or answers an HTTP destination, and lose no record."
  {sections}
>
  <h1>A system with no connector</h1>
  <p class="lede">
    Run a small program of your own between smeltr and the system. It sends what it reads to an HTTP
    receiver, or takes what an HTTP destination sends. Written as this page says, it loses no
    record.
  </p>
  <p>
    Write it in any language. Smeltr does not start, stop or watch it, so run it as you run any
    service.
  </p>

  <h2 id="read">Read from the system</h2>
  <ol>
    <li>
      Add an <a href="/docs/sources/http-receiver">HTTP receiver</a> with
      <code>answerAfterDelivery</code> on, so a 200 means every destination has the records.
    </li>
    <li>
      Your program reads from the system and POSTs what it read, one record per line, with one of
      the receiver's tokens as a bearer token (<code>Authorization: Bearer …</code>).
    </li>
    <li>On a 200, it moves its own place in the system past what it sent.</li>
    <li>
      On a 503, it waits as long as the answer's <code>Retry-After</code> says, then sends the same request
      again. On a 408 or no answer, it sends the same request again.
    </li>
    <li>
      On a 400 or a 413, the same request gets the same answer. Fix what it sends, or send less.
    </li>
  </ol>
  <p>
    With <code>answerAfterDelivery</code> on, the 200 waits until every destination has delivered the
    records, so give the program's requests a timeout longer than your slowest destination takes to deliver.
  </p>
  <p>A request sent again after a lost answer is received again, so a record can arrive twice.</p>

  <h2 id="write">Write to the system</h2>
  <ol>
    <li>
      Add an <a href="/docs/destinations/http">HTTP destination</a> whose <code>url</code> is your
      program's address. With its defaults, body <code>lines</code> and format <code>json</code>,
      each request is lines of JSON, one record per line.
    </li>
    <li>Your program writes every record of the request to the system, then answers 200.</li>
    <li>
      When the system cannot take the records now, your program answers 503. The destination waits
      and sends the request again.
    </li>
    <li>
      When the system will not take a record, your program answers 400. The destination splits the
      request until that record is alone, then refuses it.
      <a href="/docs/delivery#refused">Choose what happens to refused records →</a>
    </li>
  </ol>
  <p>
    The destination sends a request again when no answer comes, so a record can arrive twice. Write
    records so that a second copy does no harm. For example, key them by the record's id, so a
    second copy replaces the first.
  </p>

  <h2 id="see-also">See also</h2>
  <ul>
    <li><a href="/docs/sources/http-receiver">HTTP receiver</a>: every answer it gives</li>
    <li>
      <a href="/docs/destinations/http">HTTP destination</a>: every answer it reads, and its bodies
    </li>
  </ul>
</GuideLayout>
