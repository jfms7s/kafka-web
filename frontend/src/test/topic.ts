import type { Schema } from './api'

export const topicConfig = {
  name: 'orders',
  replication_factor: 1,
  partitions: [
    { id: 0, leader: 1, replicas: [1], isr: [1] },
    { id: 1, leader: 1, replicas: [1], isr: [1] },
  ],
  entries: [],
} satisfies Schema<'TopicConfigView'>

const text = (data: string) => ({ encoding: 'utf-8', data, is_json: false }) satisfies Schema<'DecodedView'>
export const message = (offset: number, key = `key-${offset}`) => ({
  partition: 0,
  offset,
  timestamp: 1_700_000_000_000 + offset,
  timestamp_type: 'create',
  key: text(key),
  value: text(`value-${offset}`),
  headers: [],
}) satisfies Schema<'MessageView'>
