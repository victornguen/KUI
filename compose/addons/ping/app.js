// A KUI addon is a static page in a same-origin frame: it calls KUI's API with
// the user's session, and learns its cluster from ?cluster= and its settings
// from GET /api/v1/addons.
const cluster = new URLSearchParams(location.search).get('cluster');
const $ = (id) => document.getElementById(id);

async function api(path, options = {}) {
  const response = await fetch(`/api/v1${path}`, {
    ...options,
    headers: options.body ? { 'Content-Type': 'application/json' } : {},
  });
  const body = await response.json().catch(() => ({}));
  if (!response.ok) throw new Error(body.error ?? `HTTP ${response.status}`);
  return body;
}

const [me, addons] = await Promise.all([api('/me'), api('/addons')]);
const { topic } = addons.items.find((addon) => addon.name === 'ping').settings;
const base = `/clusters/${encodeURIComponent(cluster)}/topics/${encodeURIComponent(topic)}`;
$('who').textContent = `${me.email ?? 'Anonymous'} on cluster ${cluster}, topic ${topic}`;
$('token').disabled = !me.loginToken;

$('send').addEventListener('submit', async (event) => {
  event.preventDefault();
  const id = crypto.randomUUID();
  const headers = [{ key: 'request-id', value: id }];
  if ($('token').checked) headers.push({ key: 'token', fromLogin: 'bearer' });
  $('status').className = '';
  try {
    const sent = await api(`${base}/messages`, {
      method: 'POST',
      body: JSON.stringify({ value: JSON.stringify({ text: $('text').value, from: me.email ?? null }), headers }),
    });
    $('status').textContent = `Sent to partition ${sent.partition}, offset ${sent.offset}. Reading it back…`;
    // Search from the send time for the request id: the way to find a reply.
    const query = new URLSearchParams({ from: 'timestamp', timestamp: sent.timestamp, q: `header.request-id="${id}"` });
    const found = await api(`${base}/messages?${query}`);
    const item = document.createElement('li');
    item.textContent = found.items.map((message) => `#${message.offset} ${JSON.parse(message.value?.text ?? '{}').text}`).join(', ') || 'not found';
    $('found').prepend(item);
    $('status').textContent = 'Found it again by its request-id header.';
  } catch (error) {
    $('status').className = 'error';
    $('status').textContent = error.message;
  }
});
