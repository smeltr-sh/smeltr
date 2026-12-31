// The metric samples on a heartbeat, as the Status page names and lists them.

import type { MetricSampleDto } from './api/fleet';

/** Label values are joined on a character no label can contain. */
const SEP = '\u0000';

/** Identifies a sample within a thread. One metric appears once per label
 * combination, so the name alone does not. */
export function sampleKey(sample: MetricSampleDto): string {
  return [sample.metric, ...sample.labels.map(([k, v]) => `${k}=${v}`)].join(SEP);
}

/** `name{label=value,...}=N`, or `name=N` with no labels. */
export function formatSample(sample: MetricSampleDto): string {
  const labels = sample.labels.map(([k, v]) => `${k}=${v}`).join(',');
  return `${sample.metric}${labels ? `{${labels}}` : ''}=${sample.value.value}`;
}
