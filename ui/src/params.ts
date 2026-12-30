// What a page over peerquet is given is one JSON object, its params: a
// pointer (as `peerquet pointer` writes it), to which an app may add keys
// of its own. A link is that object, base64url, in the fragment:
//
//   #<key>=<the object>&<anything else the app keeps in the link>
//
// A browser never sends the fragment to the server the page came from.
// `?<key>=` is read too, for links written by hand. Pasting the JSON into
// the page and following the link open the same thing; a link is the one
// that can grow too long to pass around.

/** A pointer's fields. Only `id`, `seq` and `peerquet` are required of one. */
export interface Pointer {
  peerquet: number;
  id: string;
  seq: number;
  name?: string;
  trackers?: string[];
  bases?: string[];
  stun?: string[];
  key?: string;
  sig?: string;
}

/** A pointer and whatever the app adds to it. */
export type Params = Record<string, unknown>;

/** What a link holds: the params (null if it names none) and the fragment's other keys. */
export interface Link {
  params: Params | null;
  rest: Record<string, string>;
}

export function encode(text: string): string {
  let binary = '';
  for (const byte of new TextEncoder().encode(text)) binary += String.fromCharCode(byte);
  return btoa(binary).replaceAll('+', '-').replaceAll('/', '_').replace(/=+$/, '');
}

export function decode(encoded: string): string {
  const binary = atob(encoded.replaceAll('-', '+').replaceAll('_', '/'));
  return new TextDecoder('utf-8', { fatal: true }).decode(Uint8Array.from(binary, c => c.charCodeAt(0)));
}

function object(text: string): Params | null {
  try {
    const value: unknown = JSON.parse(text);
    return value && typeof value === 'object' && !Array.isArray(value) ? (value as Params) : null;
  } catch { return null; }
}

function decoded(encoded: string): Params | null {
  try { return object(decode(encoded)); } catch { return null; }
}

/** Reads a location's `hash` and `search`. */
export function readLink(key: string, hash: string, search = ''): Link {
  const fragment = new URLSearchParams(hash.replace(/^#/, ''));
  const encoded = fragment.get(key) ?? new URLSearchParams(search).get(key);
  const rest: Record<string, string> = {};
  for (const [name, value] of fragment) if (name !== key) rest[name] = value;
  return { params: encoded ? decoded(encoded) : null, rest };
}

/** The fragment for these params: `#<key>=…`, then `rest`, less what is empty. */
export function writeLink(key: string, params: Params, rest: Record<string, string> = {}): string {
  const fragment = new URLSearchParams({ [key]: encode(JSON.stringify(params)) });
  for (const [name, value] of Object.entries(rest)) if (value) fragment.set(name, value);
  return '#' + fragment;
}

/** What someone pasted: the JSON, a link, or the encoded object alone. Null if none of those. */
export function pasted(key: string, text: string): Link | null {
  text = text.trim();
  if (text.startsWith('{')) {
    const params = object(text);
    return params && { params, rest: {} };
  }
  if (/[#?]/.test(text)) {
    try {
      const address = new URL(text, 'http://none/');
      const link = readLink(key, address.hash, address.search);
      return link.params && link;
    } catch { return null; }
  }
  const params = decoded(text);
  return params && { params, rest: {} };
}
