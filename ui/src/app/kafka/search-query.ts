import { z } from 'zod';

export type SearchMode = 'text' | 'query';

export const FIELD_OPTIONS = [
  { value: 'header', label: 'Header' },
  { value: 'key', label: 'Key' },
  { value: 'value', label: 'Value' },
  { value: 'json', label: 'JSON path in value' },
  { value: 'partition', label: 'Partition' },
  { value: 'offset', label: 'Offset' },
  { value: 'timestamp', label: 'Timestamp' },
] as const;

export type ConditionField = (typeof FIELD_OPTIONS)[number]['value'];

const OPERATORS = {
  contains: { label: 'contains, any case', token: ':' },
  equals: { label: '=', token: '=' },
  notEquals: { label: '≠', token: '!=' },
  regex: { label: 'regexp', token: '~' },
  gt: { label: '>', token: '>' },
  gte: { label: '≥', token: '>=' },
  lt: { label: '<', token: '<' },
  lte: { label: '≤', token: '<=' },
  exists: { label: 'exists', token: ':' },
  missing: { label: 'missing', token: ':' },
} as const;

export type ConditionOperator = keyof typeof OPERATORS;

const TEXT_OPERATORS: ConditionOperator[] = ['contains', 'equals', 'notEquals', 'regex', 'exists', 'missing'];
const NUMBER_OPERATORS: ConditionOperator[] = ['equals', 'notEquals', 'gt', 'gte', 'lt', 'lte'];
const JSON_OPERATORS: ConditionOperator[] = [...TEXT_OPERATORS, 'gt', 'gte', 'lt', 'lte'];

export function operatorsFor(field: ConditionField) {
  const allowed =
    field === 'partition' || field === 'offset' || field === 'timestamp'
      ? NUMBER_OPERATORS
      : field === 'json'
        ? JSON_OPERATORS
        : TEXT_OPERATORS;
  return allowed.map((value) => ({ value, label: OPERATORS[value].label }));
}

export const conditionSchema = z.object({
  field: z.enum(FIELD_OPTIONS.map((option) => option.value) as [ConditionField, ...ConditionField[]]),
  name: z.string().default(''),
  operator: z.enum(Object.keys(OPERATORS) as [ConditionOperator, ...ConditionOperator[]]),
  value: z.string().default(''),
});

export type Condition = z.infer<typeof conditionSchema>;

export const SEARCH_LIMIT_DEFAULT = 10;
export const SEARCH_LIMIT_MAX = 500;
export const SCAN_DEFAULT = 1000;
export const SCAN_MAX = 100000;
export const VIEW_LIMIT_DEFAULT = 50;

export const searchStateSchema = z.object({
  mode: z.enum(['text', 'query']).default('text'),
  text: z.string().default(''),
  conditions: z.array(conditionSchema).default([]),
  scan: z.number().int().min(1).max(SCAN_MAX).default(SCAN_DEFAULT),
  limit: z.number().int().min(1).max(SEARCH_LIMIT_MAX).default(SEARCH_LIMIT_DEFAULT),
});

export type SearchState = z.infer<typeof searchStateSchema>;

export const EMPTY_SEARCH: SearchState = searchStateSchema.parse({});

/** A query language string literal: only `"` and `\` are escaped inside quotes. */
export function quote(text: string): string {
  return `"${text.replace(/[\\"]/g, (char) => `\\${char}`)}"`;
}

const NAME_PATTERN = /^[^\s()"]+$/;
const OPERATOR_CHARS = /[:=!~<>]/;

/** A header name or JSON path is unquoted in the query, so some characters are not allowed. */
export function nameError(condition: Condition): string | null {
  if (condition.field !== 'header' && condition.field !== 'json') return null;
  const name = condition.name.trim();
  if (condition.field === 'json' && name === '') return 'Enter a path, e.g. data.user_id';
  if (name === '') return null;
  if (!NAME_PATTERN.test(name) || OPERATOR_CHARS.test(name))
    return 'Spaces, parentheses, quotes and : = ! ~ < > are not allowed';
  if (condition.field === 'json' && name.split('.').includes('')) return 'Empty path segment';
  return null;
}

export function valueError(condition: Condition): string | null {
  if (condition.operator === 'exists' || condition.operator === 'missing') return null;
  if (condition.value === '') return 'Enter a value';
  if ((condition.field === 'partition' || condition.field === 'offset') && !/^-?\d+$/.test(condition.value)) {
    return 'Must be an integer';
  }
  if (condition.field === 'timestamp' && Number.isNaN(Date.parse(condition.value))) return 'Must be a date and time';
  if (condition.operator === 'regex') {
    try {
      new RegExp(condition.value);
    } catch {
      return 'Invalid regular expression';
    }
  }
  return null;
}

export function conditionError(condition: Condition): string | null {
  return nameError(condition) ?? valueError(condition);
}

function fieldOf(condition: Condition): string {
  const name = condition.name.trim();
  switch (condition.field) {
    case 'header':
      return name ? `header.${name}` : 'header';
    case 'json':
      return `value.${name}`;
    default:
      return condition.field;
  }
}

export function conditionToQuery(condition: Condition): string | null {
  if (conditionError(condition)) return null;
  const field = fieldOf(condition);
  if (condition.operator === 'exists') return `${field}:*`;
  if (condition.operator === 'missing') return `-${field}:*`;
  const value = condition.field === 'timestamp' ? new Date(condition.value).toISOString() : condition.value;
  return `${field}${OPERATORS[condition.operator].token}${quote(value)}`;
}

/** The final query: conditions joined by AND, then the search box (text as one phrase, query in parentheses). */
export function buildQuery(state: SearchState): string {
  const parts = state.conditions.map(conditionToQuery).filter((part): part is string => part !== null);
  const text = state.text.trim();
  if (text) parts.push(state.mode === 'text' ? quote(text) : `(${text})`);
  return parts.join(' ');
}
