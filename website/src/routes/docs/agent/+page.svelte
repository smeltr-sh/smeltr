<script lang="ts">
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  import ProductScreenshot from '#lib/components/ProductScreenshot.svelte';
  const sections = [
    { id: 'turn-on', title: 'Turn on AI agents' },
    { id: 'instructions', title: 'Tell your agent how you work' },
    { id: 'web', title: 'Let agents read web pages' },
    { id: 'permissions', title: 'Choose what your agent may do' },
    { id: 'ask', title: 'Ask your agent' },
    { id: 'long', title: 'Continue a long conversation' },
  ];
</script>

<GuideLayout
  title="AI agent"
  description="Turn on Smeltr's AI agents, limit what yours may do, and work with it."
  {sections}
>
  <h1>AI agent</h1>
  <p>
    Your agent answers questions about your configuration and your fleet, and makes changes on a
    branch when you ask. Each person has their own.
  </p>
  <h2 id="turn-on">Turn on AI agents</h2>
  <p>
    Before you start, make sure that you may send your data to the model provider. What an agent
    reads is sent to the endpoint you set, and that can include configuration, logs and sample
    records.
  </p>
  <ol>
    <li>Open Admin → System → AI agents and turn on <strong>Enabled</strong>.</li>
    <li>
      Choose the <strong>Provider</strong>. For a service that offers an OpenAI-compatible API,
      choose <strong>Other, OpenAI-compatible</strong>.
    </li>
    <li>
      Check the <strong>Endpoint URL</strong>. For <strong>Other, OpenAI-compatible</strong>, enter
      the base URL that the service documents, including its version, such as
      <code>https://models.example.com/v1</code>. The URL must start with <code>https://</code>,
      unless the endpoint is on the leader's own host.
    </li>
    <li>
      Enter the <strong>Model</strong>, by the name the provider gives it, and an
      <strong>API key</strong> from the provider.
    </li>
    <li>
      Set <strong>Context window</strong> to the number of tokens the model can read at once. For Anthropic,
      Smeltr uses the provider's number instead of yours when the provider reports one.
    </li>
    <li>
      Under <strong>Kept for</strong>, set how many days a conversation is kept after its last
      message.
    </li>
    <li>
      Select <strong>Save</strong>. The leader asks the endpoint for a short answer, and refuses the
      settings if none comes.
    </li>
  </ol>
  <ProductScreenshot
    source="agent-settings"
    width={1664}
    height={2048}
    alt="The AI agents settings: Enabled is on, the provider is Anthropic, and the endpoint, model, context window, API key and Kept for are filled in."
    caption="The settings for Anthropic, ready to save."
  />
  <p>
    The API key is stored encrypted and never shown again. If you change the provider or the
    endpoint, enter a key for the new one.
  </p>
  <p>
    To stop every agent, turn off <strong>Enabled</strong> and save. Agent permissions are kept for when
    you turn agents on again.
  </p>
  <h2 id="instructions">Tell your agent how you work</h2>
  <p>
    Write instructions for what you would otherwise repeat in each conversation. Leave out passwords
    and keys, because instructions are sent to the model provider. For example, describe your steps
    to onboard a dataset under the heading "Standard flow". Then ask your agent to onboard a dataset
    using the standard flow.
  </p>
  <ul>
    <li>
      To instruct every person's agent, open Admin → System → AI agents as an administrator. Write
      under <strong>For every agent</strong> and select <strong>Save</strong>. Everyone who signs in
      can read what you write there.
    </li>
    <li>
      To instruct only your own agent, open <strong>My agent</strong> from the account menu at the
      top right. Write under <strong>Yours</strong> and select <strong>Save</strong>.
    </li>
  </ul>
  <p>
    Your agent follows new instructions from your next message. If yours disagree with your
    administrator's, your agent is told to follow your administrator's. Instructions do not change
    what your agent may do. To let it make changes, set its permissions.
  </p>
  <h2 id="web">Let agents read web pages</h2>
  <p>
    List only sites you trust, because an agent could send data it has read in Smeltr to a listed
    site. Everyone's agent can read the sites you list. If no sites are listed, agents cannot open
    web pages.
  </p>
  <ol>
    <li>Open Admin → System → AI agents as an administrator.</li>
    <li>
      Under <strong>Sites agents may read</strong>, select <strong>+ site</strong> and enter the
      site's name, such as <code>docs.example.com</code>. Its subdomains are included. You can list
      a site on your own network if the leader can reach it. If the site uses HTTPS, the leader's
      host must trust its certificate. Over <code>http://</code>, someone on your network can change
      what the agent reads.
    </li>
    <li>Select <strong>Save</strong>.</li>
  </ol>
  <p>
    To have your agent read a page, give it the page's address in your message. The agent can also
    follow links from that page to other pages on the listed sites. It cannot:
  </p>
  <ul>
    <li>search the web</li>
    <li>sign in to a site</li>
    <li>read text that a page adds with JavaScript</li>
    <li>read a PDF or another file that is not text</li>
    <li>read a page larger than 2 MiB</li>
  </ul>
  <h2 id="permissions">Choose what your agent may do</h2>
  <p>
    At first, your agent has the <strong>viewer</strong> level in every area you hold. It can read
    there but not change anything. To change that, open <strong>My agent</strong> from the account
    menu at the top right and go to <strong>Permissions</strong>. Only you can change them.
  </p>
  <ol>
    <li>
      If you are an administrator, tick <strong>Administrator</strong> only if your agent should be
      able to do everything you can. The levels below then disappear, so go straight to
      <strong>Save</strong>.
    </li>
    <li>
      Under <strong>Every area</strong>, choose the <a href="/docs/accounts#roles">level</a> your
      agent gets everywhere. Choose <strong>editor</strong> to let it save changes on a branch without
      letting it deploy them.
    </li>
    <li>
      Under <strong>By area</strong>, choose another level for the shared configuration or for a
      worker group.
    </li>
    <li>Select <strong>Save</strong>.</li>
  </ol>
  <ProductScreenshot
    source="agent-permissions"
    width={1472}
    height={898}
    alt="The Permissions form under My agent: Administrator is not ticked, Every area is viewer, and the network area is editor."
    caption="This agent can save changes on a branch in the network worker group, and only read elsewhere."
  />
  <p>
    Your agent never holds more than you do. In each area, it gets the lower of your level and the
    level you give it. What it changes is recorded under your name, followed by
    <strong>(agent)</strong>.
  </p>
  <h2 id="ask">Ask your agent</h2>
  <ol>
    <li>
      Select <strong>Agent</strong> in the top bar. A panel opens at the bottom of the page you are on.
      Your agent knows which page that is, so you can ask about "this pipeline".
    </li>
    <li>
      Type your message and press Enter. On the Agent page, select <strong>Send</strong> instead. To choose
      another model, or how long the model thinks, select the model's name first.
    </li>
    <li>
      Read the requests your agent makes as it works. Select one to see what was sent and what came
      back. Select <strong>Stop</strong> to end its work.
    </li>
    <li>
      If you asked for a change, <a href="/docs/review">review</a> the branch it names before you deploy
      it.
    </li>
  </ol>
  <ProductScreenshot
    source="agent-panel"
    height={1810}
    crop={{ x: 0, y: 60, width: 2880, height: 1750 }}
    alt="The agent panel open below the Map. The question is why this source needs attention. The agent made two requests, then answered that no route takes the stream that cisco-asa reads."
    caption="The agent answers about the source selected on the Map."
  />
  <p>
    Your agent cannot upload a file. When it needs one, it tells you where to upload it. It stops
    after 25 rounds of requests and tells you how far it got. Tell it to go on if the work is not
    done.
  </p>
  <p>
    To see all your conversations, or to delete one, select <strong>Open on the Agent page</strong> in
    the panel. Nobody else can see them.
  </p>
  <h2 id="long">Continue a long conversation</h2>
  <p>
    The ring beside the message box shows how full the model's context window is. At 75% full, older
    messages are summarized, and your agent carries on from the summary. Select the ring to act
    sooner:
  </p>
  <ul>
    <li>
      <strong>Summarize now</strong> keeps a summary of the conversation for your agent to carry on from.
    </li>
    <li><strong>Clear</strong> makes your agent forget everything said so far.</li>
  </ul>
  <p>You can still read the whole conversation after either one.</p>
</GuideLayout>
