const $ = (id) => document.getElementById(id);
const state = { workspaceId: '', sessionId: '', source: null, cursor: '', activeRun: null, messages: new Map(), pendingKeys: new Map() };
const welcome = $('welcome');

async function request(path, options = {}) {
  const response = await fetch(path, { ...options, headers: { 'content-type': 'application/json', ...options.headers } });
  const body = await response.json();
  if (!response.ok) throw new Error(body.error ?? `HTTP ${response.status}`);
  return body;
}
function scroll() { $('messages').scrollTop = $('messages').scrollHeight; }
function setStatus(text) { $('status').textContent = text; }
function setConnection(kind, text) { $('connection').className = `connection ${kind}`; $('connection').innerHTML = `<span></span>${text}`; }
function addMessage(role, runId, text = '') {
  const key = `${runId}:${role}`;
  if (state.messages.has(key)) {
    const existing = state.messages.get(key);
    existing.text = text;
    existing.node.querySelector('.bubble').textContent = text;
    existing.node.querySelector('.bubble').classList.remove('pending');
    scroll();
    return;
  }
  if (welcome) welcome.hidden = true;
  const node = document.createElement('article');
  node.className = `message ${role}`;
  const avatar = document.createElement('div');
  avatar.className = 'avatar';
  avatar.textContent = role === 'assistant' ? 'π' : '你';
  const body = document.createElement('div');
  body.className = 'message-body';
  const author = document.createElement('div');
  author.className = 'author';
  author.textContent = role === 'assistant' ? 'Pi Agent' : '你';
  const bubble = document.createElement('div');
  bubble.className = 'bubble';
  bubble.textContent = text;
  body.append(author, bubble);
  node.append(avatar, body);
  $('messages').append(node);
  state.messages.set(key, { node, text });
  scroll();
}
function appendDelta(runId, delta) {
  const key = `${runId}:assistant`;
  if (!state.messages.has(key)) addMessage('assistant', runId, '');
  const message = state.messages.get(key);
  message.text += delta;
  const bubble = message.node.querySelector('.bubble');
  bubble.textContent = message.text;
  scroll();
}
function activity(text) {
  $('activity').hidden = !text;
  $('activity').textContent = text ?? '';
}
function terminal() {
  state.activeRun = null;
  $('stop').hidden = true;
  $('send').disabled = false;
  activity('');
  setStatus('就绪');
}
async function loadWorkspaces() {
  const { workspaces } = await request('/api/workspaces');
  $('workspace').replaceChildren();
  for (const workspace of workspaces) {
    const option = document.createElement('option');
    option.value = workspace.id;
    option.textContent = workspace.name || workspace.id;
    $('workspace').append(option);
  }
  if (!workspaces.length) throw new Error('没有可用 Workspace');
  state.workspaceId = workspaces[0].id;
  $('workspace').value = state.workspaceId;
  $('version').textContent = workspaces[0].agentVersionId || 'Agent';
  await loadSessions();
}
async function loadSessions(selectLatest = true) {
  const { sessions } = await request(`/api/sessions?workspaceId=${encodeURIComponent(state.workspaceId)}`);
  sessions.sort((a, b) => String(a.createdAt).localeCompare(String(b.createdAt)));
  $('sessions').replaceChildren();
  for (const session of sessions.slice().reverse()) {
    const button = document.createElement('button');
    button.className = `session${session.id === state.sessionId ? ' active' : ''}`;
    button.dataset.id = session.id;
    const title = document.createElement('span');
    title.className = 'session-title';
    title.textContent = `对话 ${session.id.slice(5, 13) || session.id.slice(0, 8)}`;
    const meta = document.createElement('span');
    meta.className = 'session-meta';
    meta.textContent = session.status ?? 'READY';
    button.append(title, meta);
    button.onclick = () => selectSession(session.id);
    $('sessions').append(button);
  }
  if (selectLatest && sessions.length && !sessions.some((s) => s.id === state.sessionId)) await selectSession(sessions.at(-1).id);
  else if (!sessions.length) await newSession();
}
async function newSession() {
  const { session } = await request('/api/sessions', { method: 'POST', body: JSON.stringify({ workspaceId: state.workspaceId, requestKey: crypto.randomUUID() }) });
  await loadSessions(false);
  await selectSession(session.id);
}
async function selectSession(id) {
  state.sessionId = id;
  state.cursor = '';
  state.activeRun = null;
  state.messages.clear();
  $('messages').replaceChildren();
  if (welcome) { welcome.hidden = false; $('messages').append(welcome); }
  $('chat-title').textContent = `对话 ${id.slice(5, 13) || id.slice(0, 8)}`;
  terminal();
  document.querySelectorAll('.session').forEach((node) => node.classList.toggle('active', node.dataset.id === id));
  openEvents();
}
function openEvents() {
  state.source?.close();
  setConnection('', '连接中');
  const source = new EventSource(`/api/events?sessionId=${encodeURIComponent(state.sessionId)}&after=${encodeURIComponent(state.cursor)}`);
  state.source = source;
  source.onopen = () => setConnection('online', '已连接');
  source.onerror = () => setConnection('offline', '重连中');
  const listen = (name, handler) => source.addEventListener(name, (message) => {
    const data = JSON.parse(message.data);
    if (data.sessionId !== state.sessionId) return;
    state.cursor = data.id;
    handler(data);
  });
  listen('MESSAGE_DELTA', (data) => appendDelta(data.runId, data.delta));
  listen('MESSAGE_COMPLETED', (data) => addMessage(data.message.role.toLowerCase(), data.message.runId || data.runId, data.message.text));
  for (const name of ['RUN_ACCEPTED', 'RUN_STARTED']) listen(name, (data) => {
    state.activeRun = data.runId;
    $('stop').hidden = false;
    $('send').disabled = true;
    setStatus(name === 'RUN_ACCEPTED' ? '已接受，等待启动…' : 'Agent 正在工作…');
  });
  listen('TOOL_STARTED', (data) => activity(`正在调用 ${data.tool.name}…`));
  listen('TOOL_OUTPUT', (data) => { if (data.tool.output) activity(data.tool.output.slice(-300)); });
  listen('TOOL_COMPLETED', (data) => activity(data.tool.error ? `${data.tool.name} 失败` : `${data.tool.name} 完成`));
  for (const name of ['RUN_COMPLETED', 'RUN_FAILED', 'RUN_CANCELLED', 'RUN_INTERRUPTED', 'RUN_OUTCOME_UNKNOWN']) listen(name, (data) => {
    if (data.run.error) setStatus(data.run.error);
    terminal();
  });
  listen('AGENT_VERSION_ACTIVATED', (data) => { $('version').textContent = data.agentVersionId; });
  listen('USAGE_RECORDED', (data) => { $('usage').textContent = `${data.usage.input + data.usage.output} tokens`; });
}
async function send(text) {
  if (!text.trim() || state.activeRun) return;
  const requestKey = crypto.randomUUID();
  state.pendingKeys.set(requestKey, text);
  $('input').value = '';
  $('input').style.height = 'auto';
  setStatus('正在提交…');
  try {
    const { run } = await request('/api/messages', { method: 'POST', body: JSON.stringify({ sessionId: state.sessionId, requestKey, text }) });
    addMessage('user', run.id, text);
    state.activeRun = run.id;
    $('stop').hidden = false;
    $('send').disabled = true;
    $('version').textContent = run.agentVersionId;
    setStatus('Agent 正在工作…');
  } catch (error) {
    setStatus(error.message);
  } finally {
    state.pendingKeys.delete(requestKey);
  }
}
$('composer').addEventListener('submit', (event) => { event.preventDefault(); void send($('input').value); });
$('input').addEventListener('keydown', (event) => {
  if (event.key === 'Enter' && !event.shiftKey) { event.preventDefault(); void send($('input').value); }
});
$('input').addEventListener('input', () => { $('input').style.height = 'auto'; $('input').style.height = `${Math.min($('input').scrollHeight, 180)}px`; });
$('new-session').onclick = () => void newSession();
$('workspace').onchange = () => { state.workspaceId = $('workspace').value; state.sessionId = ''; void loadSessions(); };
$('stop').onclick = () => {
  if (!state.activeRun) return;
  setStatus('正在停止…');
  void request('/api/cancel', { method: 'POST', body: JSON.stringify({ runId: state.activeRun, requestKey: crypto.randomUUID() }) }).catch((error) => setStatus(error.message));
};
document.querySelectorAll('[data-prompt]').forEach((button) => { button.onclick = () => { $('input').value = button.dataset.prompt; $('input').focus(); }; });
loadWorkspaces().catch((error) => { setConnection('offline', '连接失败'); setStatus(error.message); });
