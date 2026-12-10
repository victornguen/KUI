import { detectPayload, detectText, hexDump, parseJsonContainer } from '@/shared/format/detect';

function b64url(value: unknown): string {
  return btoa(JSON.stringify(value)).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
}

describe('detectText', () => {
  it('detects JSON objects and arrays', () => {
    expect(detectText('{"a": [1, 2]}')).toEqual({ kind: 'json', value: { a: [1, 2] } });
    expect(detectText(' [1, 2] ')).toEqual({ kind: 'json', value: [1, 2] });
  });

  it('keeps scalars and broken JSON as plain text', () => {
    expect(detectText('42').kind).toBe('text');
    expect(detectText('{"a": ').kind).toBe('text');
    expect(detectText('hello world')).toEqual({ kind: 'text', text: 'hello world' });
  });

  it('detects a JWT with a redacted signature and a Bearer prefix', () => {
    const token = `${b64url({ alg: 'RS256', typ: 'JWT' })}.${b64url({ sub: 'user-1', aud: 'kui' })}.<redacted>`;
    expect(detectText(`Bearer ${token}`)).toEqual({
      kind: 'jwt',
      prefix: 'Bearer',
      header: { alg: 'RS256', typ: 'JWT' },
      payload: { sub: 'user-1', aud: 'kui' },
      signature: '<redacted>',
    });
  });

  it('does not treat a dotted identifier as a JWT', () => {
    expect(detectText('com.example.app').kind).toBe('text');
  });

  it('pretty-prints XML with indentation', () => {
    const detected = detectText('<root a="1"><item>x</item><empty/></root>');
    expect(detected).toEqual({ kind: 'xml', text: '<root a="1">\n  <item>x</item>\n  <empty/>\n</root>' });
  });

  it('falls back to text for malformed markup', () => {
    expect(detectText('<root><a></root>').kind).toBe('text');
  });
});

describe('detectPayload', () => {
  it('uses text as is', () => {
    expect(detectPayload({ text: '{"k": 1}' })).toEqual({ kind: 'json', value: { k: 1 } });
  });

  it('decodes base64 UTF-8 and recurses', () => {
    const base64 = btoa(String.fromCharCode(...new TextEncoder().encode('{"naïve": "café"}')));
    expect(detectPayload({ base64 })).toEqual({ kind: 'json', value: { naïve: 'café' } });
  });

  it('shows invalid UTF-8 and control bytes as binary', () => {
    expect(detectPayload({ base64: btoa('\xff\xfe\x00') }).kind).toBe('binary');
    expect(detectPayload({ base64: btoa('ab\x00cd') }).kind).toBe('binary');
  });

  it('handles empty values', () => {
    expect(detectPayload(null)).toEqual({ kind: 'text', text: '' });
  });
});

describe('hexDump', () => {
  it('prints offset, hex and ascii columns', () => {
    const line = hexDump(Uint8Array.from([0x48, 0x69, 0x00]));
    expect(line).toBe(`00000000  48 69 00${' '.repeat(47 - 8)}  |Hi.|`);
  });
});

describe('parseJsonContainer', () => {
  it('returns null for non-containers', () => {
    expect(parseJsonContainer('"text"')).toBeNull();
    expect(parseJsonContainer('null')).toBeNull();
  });
});
