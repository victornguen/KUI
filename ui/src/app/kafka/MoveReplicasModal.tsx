import { useMutation, useQuery } from '@tanstack/react-query';
import { Alert, Button, InputNumber, Modal, Select, Space, Table, Typography } from 'antd';
import { useState } from 'react';

import { fetchOverview, moveReplicas } from '../api/kafka-api';
import type { Topic } from '../api/schemas';

type Partition = Topic['partitions'][number];

interface Props {
  cluster: string;
  topic: string;
  partitions: Partition[];
  onClose: () => void;
  onMoved: () => void;
}

/** Round robin over the brokers, so leaders and replicas spread evenly. */
export function spread(partitions: number[], brokers: number[], factor: number): Record<number, number[]> {
  const sorted = [...brokers].sort((a, b) => a - b);
  return Object.fromEntries(
    partitions.map((id, index) => [
      id,
      sorted.concat(sorted).slice(index % sorted.length, (index % sorted.length) + Math.min(factor, sorted.length)),
    ])
  );
}

const same = (a: number[], b: number[]) => a.length === b.length && a.every((id, index) => id === b[index]);

export function MoveReplicasModal({ cluster, topic, partitions, onClose, onMoved }: Props) {
  const overview = useQuery({ queryKey: ['overview', cluster], queryFn: () => fetchOverview(cluster) });
  const brokers = (overview.data?.brokers ?? []).map((broker) => broker.id);
  const [plan, setPlan] = useState<Record<number, number[]>>(() =>
    Object.fromEntries(partitions.map((partition) => [partition.id, partition.replicas]))
  );
  const [factor, setFactor] = useState<number | null>(Math.max(1, partitions[0]?.replicas.length ?? 1));
  const changed = Object.fromEntries(
    partitions
      .filter((partition) => !same(plan[partition.id] ?? [], partition.replicas))
      .map((partition) => [partition.id, plan[partition.id] ?? []])
  );
  const count = Object.keys(changed).length;
  const move = useMutation({ mutationFn: () => moveReplicas(cluster, topic, changed), onSuccess: onMoved });

  return (
    <Modal
      title={`Move replicas of ${topic}`}
      open
      width={720}
      okText={count ? `Move ${String(count)} partition${count === 1 ? '' : 's'}` : 'Move'}
      okButtonProps={{ disabled: count === 0 || Object.values(changed).some((ids) => ids.length === 0) }}
      confirmLoading={move.isPending}
      onCancel={onClose}
      onOk={() => {
        move.mutate();
      }}
    >
      <Typography.Paragraph type="secondary">
        Choose the brokers of each partition; the first one is the preferred leader. Kafka copies the data to new
        replicas in the background at full speed, so on a large topic set a replication throttle on the brokers first.
        You can cancel a move while it runs.
      </Typography.Paragraph>
      <Space style={{ marginBottom: 12 }}>
        Replication factor
        <InputNumber min={1} max={brokers.length || 1} value={factor} onChange={setFactor} />
        <Button
          disabled={!factor || brokers.length === 0}
          onClick={() => {
            if (factor)
              setPlan(
                spread(
                  partitions.map((partition) => partition.id),
                  brokers,
                  factor
                )
              );
          }}
        >
          Spread over all brokers
        </Button>
      </Space>
      {overview.isError && <Alert type="error" showIcon message="Failed to load brokers" />}
      <Table<Partition>
        rowKey="id"
        size="small"
        dataSource={partitions}
        pagination={{ pageSize: 20, hideOnSinglePage: true, showSizeChanger: false }}
        columns={[
          { title: 'Partition', dataIndex: 'id', align: 'right', width: 90 },
          { title: 'Now', dataIndex: 'replicas', width: 120, render: (ids: number[]) => ids.join(', ') },
          {
            title: 'Brokers',
            render: (_: unknown, partition) => (
              <Select<number[]>
                mode="multiple"
                aria-label={`Brokers of partition ${String(partition.id)}`}
                style={{ width: '100%' }}
                status={(plan[partition.id] ?? []).length === 0 ? 'error' : ''}
                value={plan[partition.id] ?? []}
                options={brokers.map((id) => ({ value: id, label: String(id) }))}
                onChange={(ids) => {
                  setPlan((current) => ({ ...current, [partition.id]: ids }));
                }}
              />
            ),
          },
        ]}
      />
      {move.isError && <Alert style={{ marginTop: 12 }} type="error" showIcon message={move.error.message} />}
    </Modal>
  );
}
