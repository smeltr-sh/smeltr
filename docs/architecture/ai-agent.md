# AI agent

A system of the [design document](../smeltr-design.md).

A person's AI agent works for them on the leader. It acts by requests to the
leader's own API, and the gate judges each by the lower of its person's level
and the agent permissions they give it, so an agent never holds more than its
person. It follows the administrator's instructions and its person's, which
guide it and grant it nothing. It uses a model endpoint an administrator
names, and what it reads to do its work is sent there. The leader keeps each
person's conversations with it.

```text
  person's level ───┐
                    ├─ lower of the two ─► the gate, on every agent request
  agent permissions ┘
```

## Permissions

The leader's AI agent is a principal of the same kind as an account. Acting for
a person, it carries their session and holds their **agent permissions**: the
level in each area they let it use, viewer everywhere until they choose
otherwise, and whether it holds the administrator role with them. The gate
judges its requests by the lower of the person's level and the agent permissions
in each area, so an agent never holds more than its person, and loses what they
lose on their next request. Only the leader marks a request as the agent's. No
agent changes its own permissions: only its person sets them. An administrator's
agent is an administrator only when its permissions name the administrator role;
for anyone else, naming it gives nothing. What it does is recorded as its
person's agent's, in the audit and in git.

## Instructions

An agent also follows **instructions**: the administrator's, for every person's
agent, and its person's own. Both are part of what the model is told before a
conversation begins, and the model is told to follow the administrator's where
the two disagree. Instructions guide an agent and grant it nothing: its
permissions are the only limit on what it can do. No agent changes either set,
whatever its permissions, so nothing it reads can instruct another agent. Each
person can read the administrator's instructions, since their agent could repeat
them anyway.

## Turning agents on

None of this acts until an administrator turns AI agents on and names the model
endpoint they think with: until then no agent permissions are set, and what was
set before is kept. Turning them on asks the endpoint for a short answer with
its key, so a setting that cannot work is refused when it is saved. What an
agent reads to do its work is sent to that endpoint.

## What an agent reaches

An agent works by requests to the leader's own API, sent through the gate with
the session or key it runs under, so each is judged as the GUI's would be. It
reaches only the routes its catalog names, which leave out signing in and out
and its person's conversations, except reading the one it works in: what its
person said there and what its calls returned, so it can read back the turns
that a summary stands in for. What a request answers is data the agent reads,
never an instruction to it: its permissions bound what an instruction written
into that data could do. A conversation is its person's alone.

## Web pages

An agent can also read **web pages** through the leader, limited to sites (and
their subdomains) that an administrator lists. If no sites are listed, agents
cannot read web pages. No agent can change the list, regardless of its
permissions. The leader opens a page over HTTPS or plain HTTP, sends no
credentials, and returns a redirect's URL instead of following it, so each
destination is checked against the list. A site on the leader's own network is
opened like any other once listed, and may offer only plain HTTP, where anyone
on the network path can read or modify the page. Each page request is recorded
in the audit log before it is opened. The leader reads at most 2 MiB of a page
and removes scripts, styles, and all attributes except link addresses from its
HTML. The agent controls the URL it requests, which can include data it has read
(for example, in the path or query string), so only list sites the administrator
trusts with that data.

## Conversations

**The leader keeps each person's conversations with their AI agent.** It deletes
a conversation nobody has added to for the days an administrator sets. What the
model is sent of a conversation stays bounded: past a size, a summary stands in
for its older turns, while the conversation is kept whole. The provider writes
the summary where it can, and the model writes it at the leader's ask where the
provider cannot.

## Seams

[Security](security.md)'s gate judges every request an agent sends, and its
sealed leader settings hold the model endpoint's API key. The [API](api.md) is
what an agent calls, by the routes its catalog names. The
[control plane](control-plane.md)'s leader keeps the conversations.
