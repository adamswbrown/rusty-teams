use axum::Router;
use axum::response::Html;
use axum::routing::get;

const REVIEW_HTML: &str = r#"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>rusty-teams-mcpd review</title>
<style>
  :root { color-scheme: light dark; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif; }
  body { max-width: 780px; margin: 24px auto; padding: 0 16px; line-height: 1.5; }
  header { display: flex; justify-content: space-between; align-items: center; gap: 12px; margin-bottom: 16px; }
  h1 { font-size: 1.25rem; margin: 0; }
  .pill { font-size: 0.85rem; padding: 3px 10px; border-radius: 999px; border: 1px solid currentColor; opacity: 0.8; }
  .card { border: 1px solid rgba(128,128,128,0.35); border-radius: 10px; padding: 14px; margin-bottom: 14px; }
  .meta { font-size: 0.85rem; opacity: 0.75; margin-bottom: 8px; }
  textarea { width: 100%; min-height: 90px; box-sizing: border-box; font: inherit; padding: 8px; border-radius: 6px; border: 1px solid rgba(128,128,128,0.4); }
  .actions { display: flex; gap: 8px; margin-top: 10px; flex-wrap: wrap; }
  button { padding: 6px 14px; border-radius: 6px; border: 1px solid rgba(128,128,128,0.4); cursor: pointer; font: inherit; }
  button.primary { background: #2563eb; color: #fff; border-color: #2563eb; }
  button.danger { color: #dc2626; }
  #token-bar { display: flex; gap: 8px; margin-bottom: 16px; }
  #token-bar input { flex: 1; padding: 6px 10px; font: inherit; border-radius: 6px; border: 1px solid rgba(128,128,128,0.4); }
  .empty { opacity: 0.7; padding: 24px 0; text-align: center; }
  .err { color: #dc2626; margin-bottom: 12px; }
</style>
</head>
<body>
<header>
  <h1>rusty-teams-mcpd review</h1>
  <span id="status" class="pill">disconnected</span>
</header>
<div id="token-bar">
  <input id="token" type="password" placeholder="Paste bearer token (run: rusty-teams-mcpd token show)">
  <button onclick="saveToken()">Connect</button>
  <button onclick="refresh()">Refresh</button>
</div>
<div id="err" class="err"></div>
<div id="list"></div>
<script>
const tokenInput = document.getElementById('token');
tokenInput.value = sessionStorage.getItem('mcpd_token') || '';
function getToken() { return (sessionStorage.getItem('mcpd_token') || '').trim(); }
function saveToken() {
  sessionStorage.setItem('mcpd_token', tokenInput.value.trim());
  refresh();
}
async function api(path, opts = {}) {
  const token = getToken();
  if (!token) throw new Error('Enter bearer token above.');
  const res = await fetch(path, {
    ...opts,
    headers: { 'Authorization': 'Bearer ' + token, 'Content-Type': 'application/json', ...(opts.headers || {}) }
  });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(data.error || ('HTTP ' + res.status));
  return data;
}
async function refresh() {
  const err = document.getElementById('err');
  err.textContent = '';
  try {
    const st = await api('/api/status');
    document.getElementById('status').textContent = (st.connected ? 'connected' : st.session_phase || 'offline') + ' · ' + (st.me_name || 'no user');
    const data = await api('/api/proposals');
    const items = [...data.messages, ...data.reactions, ...data.meetings];
    const list = document.getElementById('list');
    if (!items.length) { list.innerHTML = '<div class="empty">No pending proposals.</div>'; return; }
    list.innerHTML = '';
    for (const item of items) {
      const card = document.createElement('div');
      card.className = 'card';
      const title = item.conversation_title || item.conversation_id || item.kind;
      const meta = document.createElement('div');
      meta.className = 'meta';
      meta.textContent = `[${item.kind}] ${title} · ${item.agent || 'agent'} · ${item.id}`;
      card.appendChild(meta);
      let ta = null;
      if (item.kind === 'message') {
        ta = document.createElement('textarea');
        ta.value = item.text;
        card.appendChild(ta);
      } else {
        const p = document.createElement('p');
        p.textContent = item.text;
        card.appendChild(p);
      }
      const actions = document.createElement('div');
      actions.className = 'actions';
      const sendBtn = document.createElement('button');
      sendBtn.className = 'primary';
      sendBtn.textContent = item.kind === 'message' ? 'Send' : 'Approve';
      sendBtn.onclick = async () => {
        const body = (ta && ta.value !== item.text) ? { text: ta.value } : {};
        await runAction(`/api/proposals/${encodeURIComponent(item.id)}/approve`, body);
      };
      actions.appendChild(sendBtn);
      const discardBtn = document.createElement('button');
      discardBtn.className = 'danger';
      discardBtn.textContent = 'Discard';
      discardBtn.onclick = () => runAction(`/api/proposals/${encodeURIComponent(item.id)}/discard`, {});
      actions.appendChild(discardBtn);
      card.appendChild(actions);
      list.appendChild(card);
    }
  } catch (e) {
    err.textContent = e.message;
  }
}
async function runAction(path, body) {
  const err = document.getElementById('err');
  err.textContent = '';
  try {
    await api(path, { method: 'POST', body: JSON.stringify(body) });
    await refresh();
  } catch (e) {
    err.textContent = e.message;
  }
}
if (getToken()) refresh();
setInterval(() => { if (getToken()) refresh(); }, 5000);
</script>
</body>
</html>
"#;

pub fn router() -> Router {
    Router::new().route("/review", get(|| async { Html(REVIEW_HTML) }))
}
