import {
  buildQuery,
  type Condition,
  conditionToQuery,
  EMPTY_SEARCH,
  nameError,
  quote,
  valueError,
} from '@/app/kafka/search-query';

const condition = (patch: Partial<Condition>): Condition => ({
  field: 'header',
  name: 'source',
  operator: 'equals',
  value: 'x',
  ...patch,
});

describe('search query', () => {
  it('quotes text exactly like the backend lexer expects', () => {
    expect(quote('say "hi" \\ (x) OR -y a:b')).toBe('"say \\"hi\\" \\\\ (x) OR -y a:b"');
    expect(quote('http://host/path')).toBe('"http://host/path"');
    expect(quote('\\d{3}')).toBe('"\\\\d{3}"');
  });

  it('turns conditions into field terms', () => {
    expect(conditionToQuery(condition({}))).toBe('header.source="x"');
    expect(conditionToQuery(condition({ name: '', operator: 'contains' }))).toBe('header:"x"');
    expect(conditionToQuery(condition({ operator: 'exists' }))).toBe('header.source:*');
    expect(conditionToQuery(condition({ operator: 'missing' }))).toBe('-header.source:*');
    expect(conditionToQuery(condition({ operator: 'regex', value: '^a\\d' }))).toBe('header.source~"^a\\\\d"');
    expect(conditionToQuery(condition({ field: 'json', name: 'data.items.0.n', operator: 'gte', value: '5' }))).toBe(
      'value.data.items.0.n>="5"'
    );
    expect(conditionToQuery(condition({ field: 'offset', operator: 'lt', value: '10' }))).toBe('offset<"10"');
    expect(conditionToQuery(condition({ field: 'key', operator: 'notEquals', value: 'k "1"' }))).toBe(
      'key!="k \\"1\\""'
    );
  });

  it('skips invalid conditions instead of sending a broken query', () => {
    expect(nameError(condition({ name: 'bad name' }))).not.toBeNull();
    expect(nameError(condition({ name: 'a:b' }))).not.toBeNull();
    expect(nameError(condition({ field: 'json', name: 'a..b' }))).not.toBeNull();
    expect(valueError(condition({ field: 'offset', value: 'ten' }))).not.toBeNull();
    expect(valueError(condition({ operator: 'regex', value: '(' }))).not.toBeNull();
    expect(conditionToQuery(condition({ value: '' }))).toBeNull();
  });

  it('combines filters with the search box', () => {
    expect(buildQuery(EMPTY_SEARCH)).toBe('');
    expect(buildQuery({ ...EMPTY_SEARCH, text: '  needle (1)  ' })).toBe('"needle (1)"');
    expect(
      buildQuery({
        ...EMPTY_SEARCH,
        mode: 'query',
        text: 'a OR b',
        conditions: [condition({}), condition({ value: '' })],
      })
    ).toBe('header.source="x" (a OR b)');
  });
});
