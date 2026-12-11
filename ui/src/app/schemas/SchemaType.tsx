import { Tag } from 'antd';

const COLORS: Record<string, string> = { AVRO: 'blue', PROTOBUF: 'purple', JSON: 'gold' };
const LABELS: Record<string, string> = { AVRO: 'Avro', PROTOBUF: 'Protobuf', JSON: 'JSON Schema' };

export function SchemaType({ type }: { type: string }) {
  return <Tag color={COLORS[type] ?? 'default'}>{LABELS[type] ?? type}</Tag>;
}
