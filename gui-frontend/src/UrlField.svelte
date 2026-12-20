<!--
  A URL a connector or the leader reaches: a `Field` holding one text input, with
  what `urlWarning` says about the address beside it. Once focus has left the field it
  names what `rule`, the leader's rule for this field, would refuse (`urlProblem`), and while there is
  anything it holds back the page's Save, as `LimitedInput` does, and hands it to `problem` for a page
  that decides its own Save. The leader still refuses it on this `field`, and the `Field` shows that
  like any save error.
  `sends` is whether a credential goes with a request besides one in the URL;
  `instead` is where this form names a user and password. `required` and
  `optional` are the `Field`'s, and `optional` also leaves a cleared field unset rather
  than empty.
-->
<script lang="ts">
  import { untrack, type Snippet } from 'svelte';
  import Field from './Field.svelte';
  import { urlProblem, urlWarning, type UrlRule } from './http';
  import { pageValidation } from './validation.svelte';

  let {
    label,
    field,
    value = $bindable(),
    sends,
    instead,
    rule = 'web',
    problem = $bindable(''),
    required = false,
    optional = false,
    error = null,
    placeholder,
    mono = false,
    help,
    note,
  }: {
    label: string;
    field?: string;
    value: string | undefined;
    sends: boolean;
    instead?: string;
    rule?: UrlRule;
    problem?: string;
    required?: boolean;
    optional?: boolean;
    error?: string | null;
    placeholder?: string;
    mono?: boolean;
    help?: Snippet;
    note?: Snippet | string;
  } = $props();

  const warning = $derived(urlWarning(value ?? '', sends, instead) ?? null);
  /** Focus has left the field once: its problem shows from then on. */
  let left = $state(false);
  $effect.pre(() => {
    problem = urlProblem(value ?? '', label, rule);
  });
  const shown = $derived(error ?? ((left && problem) || null));
  const validation = pageValidation();
  $effect(() => {
    if (problem !== '' && validation) return untrack(() => validation.mark());
  });
</script>

<Field {label} {field} error={shown} {warning} {help} {note} {required} {optional}>
  <input
    type="text"
    class:mono
    value={value ?? ''}
    oninput={(e) => {
      const typed = e.currentTarget.value;
      value = optional && typed.trim() === '' ? undefined : typed;
    }}
    onblur={() => (left = true)}
    {placeholder}
  />
</Field>

<style>
</style>
