import { DeleteOutlined, PlusOutlined, QuestionCircleOutlined, SearchOutlined } from '@ant-design/icons';
import { useQuery } from '@tanstack/react-query';
import { AutoComplete, Button, Card, Input, InputNumber, Popover, Segmented, Select, Space, Typography } from 'antd';
import { useEffect, useState } from 'react';

import { checkQuery } from '../api/kafka-api';
import {
  buildQuery,
  type Condition,
  type ConditionField,
  conditionError,
  FIELD_OPTIONS,
  nameError,
  operatorsFor,
  SCAN_DEFAULT,
  SCAN_MAX,
  SEARCH_LIMIT_DEFAULT,
  SEARCH_LIMIT_MAX,
  type SearchMode,
  type SearchState,
} from './search-query';

const HELP = (
  <Typography style={{ maxWidth: 520 }}>
    <Typography.Paragraph>
      Space-separated conditions are joined with AND. <code>OR</code>, <code>NOT</code> (or <code>-</code> before a
      condition) and parentheses work too.
    </Typography.Paragraph>
    <Typography.Paragraph>
      A word or <code>&quot;phrase&quot;</code> is searched case-insensitively in the key, value and header values. For
      a JWT the decoded payload is searched too, e.g. by email.
    </Typography.Paragraph>
    <Typography.Paragraph>
      Case does not matter for text, the <code>:</code> operator and header names. <code>=</code>, <code>!=</code>,
      comparisons and JSON path keys are case-sensitive. In a regexp use the <code>(?i)</code> flag to ignore case:{' '}
      <code>value~&quot;(?i)answer&quot;</code>.
    </Typography.Paragraph>
    <Typography.Paragraph>
      A field condition is <code>field operator value</code>. Fields: <code>key</code>, <code>value</code>,{' '}
      <code>value.data.user_id</code> (JSON path, array index is a number), <code>header</code> (any),{' '}
      <code>header.token</code>, <code>partition</code>, <code>offset</code>, <code>timestamp</code>. Operators:{' '}
      <code>:</code> contains, <code>=</code>, <code>!=</code>, <code>~</code> regexp, <code>&gt;</code>{' '}
      <code>&gt;=</code> <code>&lt;</code> <code>&lt;=</code>, <code>field:*</code> means the field is present.
    </Typography.Paragraph>
    <Typography.Paragraph>
      Examples: <code>header.source=billing value.event_type=ORDER_CREATED</code>,{' '}
      <code>(value.data.n&gt;10 OR key~&quot;^k-\d+$&quot;) -header.trace:*</code>,{' '}
      <code>timestamp&gt;=2026-12-08T10:00:00Z</code>. Quote text with spaces, parentheses or colons.
    </Typography.Paragraph>
  </Typography>
);

function useDebounced<T>(value: T, delay: number): T {
  const [debounced, setDebounced] = useState(value);
  useEffect(() => {
    const timer = setTimeout(() => {
      setDebounced(value);
    }, delay);
    return () => {
      clearTimeout(timer);
    };
  }, [value, delay]);
  return debounced;
}

interface ConditionRowProps {
  condition: Condition;
  headerNames: string[];
  onChange: (condition: Condition) => void;
  onRemove: () => void;
}

function ConditionRow({ condition, headerNames, onChange, onRemove }: ConditionRowProps) {
  const operators = operatorsFor(condition.field);
  const hasValue = condition.operator !== 'exists' && condition.operator !== 'missing';
  const problem = conditionError(condition);
  const nameStatus = nameError(condition) ? 'error' : '';
  const set = (patch: Partial<Condition>) => {
    onChange({ ...condition, ...patch });
  };

  return (
    <Space wrap align="start">
      <Select<ConditionField>
        aria-label="Field"
        style={{ width: 200 }}
        value={condition.field}
        options={FIELD_OPTIONS.map((option) => ({ ...option }))}
        onChange={(field) => {
          const allowed = operatorsFor(field).map((option) => option.value);
          const operator = allowed.includes(condition.operator) ? condition.operator : (allowed[0] ?? 'equals');
          set({ field, name: '', operator });
        }}
      />
      {condition.field === 'header' && (
        <AutoComplete
          aria-label="Header name"
          style={{ width: 180 }}
          placeholder="name (empty = any)"
          status={nameStatus}
          value={condition.name}
          options={headerNames.map((name) => ({ value: name }))}
          filterOption={(input, option) => (option?.value ?? '').toLowerCase().includes(input.toLowerCase())}
          onChange={(name: string) => {
            set({ name });
          }}
        />
      )}
      {condition.field === 'json' && (
        <Input
          aria-label="JSON path"
          style={{ width: 180 }}
          placeholder="data.user_id"
          status={nameStatus}
          value={condition.name}
          onChange={(event) => {
            set({ name: event.target.value });
          }}
        />
      )}
      <Select
        aria-label="Operator"
        style={{ width: 120 }}
        value={condition.operator}
        options={operators}
        onChange={(operator) => {
          set({ operator });
        }}
      />
      {hasValue && (
        <Input
          aria-label="Value"
          style={{ width: 260 }}
          type={condition.field === 'timestamp' ? 'datetime-local' : 'text'}
          value={condition.value}
          status={problem ? 'error' : ''}
          onChange={(event) => {
            set({ value: event.target.value });
          }}
        />
      )}
      <Button aria-label="Remove condition" icon={<DeleteOutlined />} onClick={onRemove} />
      {problem && <Typography.Text type="danger">{problem}</Typography.Text>}
    </Space>
  );
}

interface SearchPanelProps {
  value: SearchState;
  headerNames: string[];
  onChange: (value: SearchState) => void;
  onSubmit: () => void;
}

export function SearchPanel({ value, headerNames, onChange, onSubmit }: SearchPanelProps) {
  const set = (patch: Partial<SearchState>) => {
    onChange({ ...value, ...patch });
  };
  const draft = useDebounced(value.mode === 'query' ? value.text.trim() : '', 300);
  const check = useQuery({
    queryKey: ['kafka-query-check', draft],
    queryFn: () => checkQuery(draft),
    enabled: draft !== '',
    staleTime: Infinity,
  });
  const syntaxError = draft !== '' && value.mode === 'query' ? check.data : null;
  const query = buildQuery(value);

  return (
    <Card size="small" title="Search">
      <Space direction="vertical" style={{ width: '100%' }}>
        <Space.Compact style={{ width: '100%' }}>
          <Segmented<SearchMode>
            value={value.mode}
            options={[
              { value: 'text', label: 'Text' },
              { value: 'query', label: 'Query' },
            ]}
            onChange={(mode) => {
              set({ mode });
            }}
          />
          <Input
            aria-label="Search"
            allowClear
            placeholder={
              value.mode === 'text'
                ? 'Text in key, value or headers'
                : 'header.source=billing value.event_type:order OR -key:*'
            }
            value={value.text}
            status={syntaxError ? 'error' : ''}
            onChange={(event) => {
              set({ text: event.target.value });
            }}
            onPressEnter={onSubmit}
          />
          <Popover content={HELP} title="Query language" trigger="click" placement="bottomRight">
            <Button icon={<QuestionCircleOutlined />}>Syntax</Button>
          </Popover>
        </Space.Compact>
        {syntaxError && (
          <Typography.Text type="danger">
            Character {syntaxError.position}: {syntaxError.message}
          </Typography.Text>
        )}
        {value.conditions.map((condition, index) => (
          <ConditionRow
            key={index}
            condition={condition}
            headerNames={headerNames}
            onChange={(next) => {
              set({ conditions: value.conditions.map((item, position) => (position === index ? next : item)) });
            }}
            onRemove={() => {
              set({ conditions: value.conditions.filter((_, position) => position !== index) });
            }}
          />
        ))}
        <Space wrap>
          <Button
            icon={<PlusOutlined />}
            onClick={() => {
              set({ conditions: [...value.conditions, { field: 'header', name: '', operator: 'equals', value: '' }] });
            }}
          >
            Condition
          </Button>
          <span>Find at most</span>
          <InputNumber
            aria-label="Find at most"
            min={1}
            max={SEARCH_LIMIT_MAX}
            value={value.limit}
            onChange={(limit) => {
              set({ limit: limit ?? SEARCH_LIMIT_DEFAULT });
            }}
          />
          <span>Depth</span>
          <InputNumber
            aria-label="Search depth"
            min={1}
            max={SCAN_MAX}
            step={SCAN_DEFAULT}
            value={value.scan}
            onChange={(scan) => {
              set({ scan: scan ?? SCAN_DEFAULT });
            }}
          />
          <Typography.Text type="secondary">messages per partition from the start point</Typography.Text>
          <Button type="primary" icon={<SearchOutlined />} onClick={onSubmit}>
            Search
          </Button>
        </Space>
        {query && (
          <Typography.Text type="secondary">
            Query:{' '}
            <Typography.Text code copyable>
              {query}
            </Typography.Text>
          </Typography.Text>
        )}
      </Space>
    </Card>
  );
}
