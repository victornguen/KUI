export interface Payload {
  text?: string | undefined;
  base64?: string | undefined;
}

export type Detected =
  | { kind: 'json'; value: unknown }
  | { kind: 'xml'; text: string }
  | { kind: 'jwt'; prefix: string; header: unknown; payload: unknown; signature: string }
  | { kind: 'binary'; bytes: Uint8Array }
  | { kind: 'text'; text: string };

const JWT_PATTERN = /^(Bearer\s+)?([\w-]+)\.([\w-]+)\.(<redacted>|[\w-]*)$/;
const HEX_DUMP_LIMIT = 4096;
const decoder = new TextDecoder('utf-8', { fatal: true });

function hasControlChars(text: string): boolean {
  return Array.from(text).some((char) => {
    const code = char.charCodeAt(0);
    return code < 9 || (code > 13 && code < 32);
  });
}

function isContainer(value: unknown): value is object {
  return typeof value === 'object' && value !== null;
}

export function parseJsonContainer(text: string): object | null {
  const trimmed = text.trim();
  if (!trimmed.startsWith('{') && !trimmed.startsWith('[')) return null;
  try {
    const value: unknown = JSON.parse(trimmed);
    return isContainer(value) ? value : null;
  } catch {
    return null;
  }
}

function base64ToBytes(value: string): Uint8Array {
  const binary = atob(value.replace(/-/g, '+').replace(/_/g, '/'));
  return Uint8Array.from(binary, (char) => char.charCodeAt(0));
}

function decodeSegment(segment: string): object | null {
  try {
    return parseJsonContainer(decoder.decode(base64ToBytes(segment)));
  } catch {
    return null;
  }
}

function detectJwt(text: string): Detected | null {
  const match = JWT_PATTERN.exec(text.trim());
  if (!match) return null;
  const header = decodeSegment(match[2] ?? '');
  const payload = decodeSegment(match[3] ?? '');
  if (!header || !payload) return null;
  return { kind: 'jwt', prefix: match[1]?.trim() ?? '', header, payload, signature: match[4] ?? '' };
}

function escapeXml(value: string, isAttribute = false): string {
  const escaped = value.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
  return isAttribute ? escaped.replace(/"/g, '&quot;') : escaped;
}

function prettyNode(node: Node, depth: number): string[] {
  const pad = '  '.repeat(depth);
  if (node.nodeType === Node.TEXT_NODE) {
    const text = (node.textContent ?? '').trim();
    return text ? [pad + escapeXml(text)] : [];
  }
  if (node.nodeType === Node.CDATA_SECTION_NODE) return [`${pad}<![CDATA[${node.textContent ?? ''}]]>`];
  if (node.nodeType === Node.COMMENT_NODE) return [`${pad}<!--${node.textContent ?? ''}-->`];
  if (node.nodeType === Node.PROCESSING_INSTRUCTION_NODE)
    return [`${pad}<?${node.nodeName} ${node.textContent ?? ''}?>`];
  if (node.nodeType !== Node.ELEMENT_NODE) return [];

  const element = node as Element;
  const attributes = Array.from(element.attributes)
    .map((attribute) => ` ${attribute.name}="${escapeXml(attribute.value, true)}"`)
    .join('');
  const children = Array.from(element.childNodes).flatMap((child) => prettyNode(child, depth + 1));
  const name = element.tagName;
  if (children.length === 0) return [`${pad}<${name}${attributes}/>`];
  const [only] = children;
  const isInline =
    children.length === 1 && element.childNodes.length === 1 && element.firstChild?.nodeType === Node.TEXT_NODE;
  if (isInline && only !== undefined) return [`${pad}<${name}${attributes}>${only.trim()}</${name}>`];
  return [`${pad}<${name}${attributes}>`, ...children, `${pad}</${name}>`];
}

function detectXml(text: string): Detected | null {
  const trimmed = text.trim();
  if (!/^<[!?a-zA-Z]/.test(trimmed) || !trimmed.endsWith('>')) return null;
  const isHtml = /^<(!doctype html|html[\s>])/i.test(trimmed);
  const doc = new DOMParser().parseFromString(trimmed, isHtml ? 'text/html' : 'application/xml');
  if (doc.getElementsByTagName('parsererror').length > 0) return null;
  const lines = Array.from(doc.childNodes).flatMap((child) =>
    child.nodeType === Node.DOCUMENT_TYPE_NODE ? [`<!DOCTYPE ${(child as DocumentType).name}>`] : prettyNode(child, 0)
  );
  return { kind: 'xml', text: lines.join('\n') };
}

export function detectText(text: string): Detected {
  const json = parseJsonContainer(text);
  if (json) return { kind: 'json', value: json };
  return detectJwt(text) ?? detectXml(text) ?? { kind: 'text', text };
}

export function detectPayload(payload: Payload | null | undefined): Detected {
  if (!payload) return { kind: 'text', text: '' };
  if (payload.text !== undefined) return detectText(payload.text);
  if (payload.base64 === undefined) return { kind: 'text', text: '' };

  let bytes: Uint8Array;
  try {
    bytes = base64ToBytes(payload.base64);
  } catch {
    return { kind: 'text', text: payload.base64 };
  }
  try {
    const text = decoder.decode(bytes);
    if (!hasControlChars(text)) return detectText(text);
  } catch {
    // not UTF-8: show as binary
  }
  return { kind: 'binary', bytes };
}

export function hexDump(bytes: Uint8Array): string {
  const lines: string[] = [];
  const shown = bytes.subarray(0, HEX_DUMP_LIMIT);
  for (let offset = 0; offset < shown.length; offset += 16) {
    const row = shown.subarray(offset, offset + 16);
    const hex = Array.from(row, (byte) => byte.toString(16).padStart(2, '0')).join(' ');
    const ascii = Array.from(row, (byte) => (byte >= 0x20 && byte < 0x7f ? String.fromCharCode(byte) : '.')).join('');
    lines.push(`${offset.toString(16).padStart(8, '0')}  ${hex.padEnd(47)}  |${ascii}|`);
  }
  if (bytes.length > shown.length) lines.push(`… ${String(bytes.length - shown.length)} more bytes`);
  return lines.join('\n');
}

export function previewOf(payload: Payload | null | undefined, max = 120): string {
  if (!payload) return '';
  if (payload.text !== undefined) return payload.text.replace(/\s+/g, ' ').slice(0, max);
  return payload.base64 === undefined ? '' : '[binary data]';
}
