<!--
  A date and time, picked in the browser's time zone and held as milliseconds. The zone and the same moment in UTC
  stand beside it, so a time read off another system can be checked against it. A field left cleared
  shows its time again, so what is shown is what is saved.
-->
<script lang="ts">
  import { fromLocalInput, toLocalInput, utcOffset, utcTime } from './time';

  let {
    value,
    onchange,
    ariaLabel,
    min,
    max,
    onfocus,
  }: {
    /** Absent until a first time is picked. */
    value: number | undefined;
    onchange: (millis: number) => void;
    /** Its name, where no label around it gives one. */
    ariaLabel?: string;
    /** The earliest and latest times the calendar offers. */
    min?: number;
    max?: number;
    onfocus?: () => void;
  } = $props();

  const id = $props.id();
  const local = (millis: number | undefined) => (millis === undefined ? '' : toLocalInput(millis));
</script>

<span class="picker">
  <input
    type="datetime-local"
    aria-label={ariaLabel}
    aria-describedby={id}
    value={local(value)}
    min={local(min)}
    max={local(max)}
    {onfocus}
    oninput={(e) => {
      const millis = fromLocalInput(e.currentTarget.value);
      if (millis !== undefined) onchange(millis);
    }}
    onblur={(e) => {
      // Only once it is left: a time half typed also reads as none, and writing the field then undoes the typing.
      if (fromLocalInput(e.currentTarget.value) === undefined) e.currentTarget.value = local(value);
    }}
  />
  <span class="zone" {id}
    >{utcOffset(value ?? Date.now())}{#if value !== undefined}{' · '}{utcTime(value)}{/if}</span
  >
</span>

<style>
  .picker {
    display: inline-flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 0.3rem 0.6rem;
  }

  input {
    width: auto;
    font-family: var(--mono);
  }

  .zone {
    color: var(--dim);
    font-size: var(--text-note);
    font-weight: 400;
    font-variant-numeric: tabular-nums;
    white-space: nowrap;
  }
</style>
