import { PiChatClient, ConversationRenderer } from '/sdk/index.js';

const $ = (id) => document.getElementById(id);
const client = new PiChatClient();
const welcome = $('welcome');
const state = { workspaceId: '', sessionId: '', generation: 0, activeRun: null, controller: null };
const renderer = new ConversationRenderer($('messages'), ({ activeRun, status, version, usage }) => {
  state.activeRun = activeRun;
  $('stop').hidden = !activeRun;
  $('send').disabled = Boolean(activeRun);
  $('status').textContent = status;
  $('version').textContent = version || 'Agent';
  $('usage').textContent = usage;
  if (welcome) welcome.hidden = !renderer.empty;
});

function setConnection(kind, text) { $('connection').className = `connection ${kind}`; $('connection').innerHTML = `<span></span>${text}`; }
async function loadWorkspaces() {
  const workspaces = await client.workspaces();
  $('workspace').replaceChildren();
  for (const workspace of workspaces) {
    const option = document.createElement('option');
    option.value = workspace.id; option.textContent = workspace.name || workspace.id;
    $('workspace').append(option);
  }
  if (!workspaces.length) throw new Error('没有可用 Workspace');
  state.workspaceId = workspaces[0].id;
  $('workspace').value = state.workspaceId;
  await loadSessions();
}
async function loadSessions(selectLatest = true) {
  const sessions = await client.sessions(state.workspaceId);
  sessions.sort((a, b) => String(a.createdAt).localeCompare(String(b.createdAt)));
  $('sessions').replaceChildren();
  for (const session of sessions.slice().reverse()) {
    const button = document.createElement('button');
    button.className = `session${session.id === state.sessionId ? ' active' : ''}`;
    button.dataset.id = session.id;
    const title = document.createElement('span'); title.className = 'session-title';
    title.textContent = `对话 ${session.id.slice(5, 13) || session.id.slice(0, 8)}`;
    const meta = document.createElement('span'); meta.className = 'session-meta'; meta.textContent = session.status || 'READY';
    button.append(title, meta); button.onclick = () => selectSession(session.id);
    $('sessions').append(button);
  }
  if (selectLatest && sessions.length) await selectSession(sessions.at(-1).id);
  else if (!sessions.length) await newSession();
}
async function newSession() {
  const session = await client.createSession(state.workspaceId, crypto.randomUUID());
  await loadSessions(false);
  await selectSession(session.id);
}
async function selectSession(id) {
  state.sessionId = id;
  state.generation++;
  state.controller?.abort();
  renderer.reset();
  $('messages').replaceChildren();
  if (welcome) { welcome.hidden = false; $('messages').append(welcome); }
  $('chat-title').textContent = `对话 ${id.slice(5, 13) || id.slice(0, 8)}`;
  document.querySelectorAll('.session').forEach((node) => node.classList.toggle('active', node.dataset.id === id));
  void stream(state.generation);
}
async function stream(generation) {
  let cursor = '';
  while (generation === state.generation) {
    const controller = new AbortController();
    state.controller = controller;
    try {
      setConnection('', '连接中');
      await client.stream(state.sessionId, cursor, (event) => {
        if (generation !== state.generation) return;
        cursor = event.id;
        renderer.apply(event);
        setConnection('online', '已连接');
      }, controller.signal);
    } catch {
      // AbortController is owned by the current iteration; reconnect only while selected.
    }
    if (generation !== state.generation) break;
    setConnection('offline', '重连中');
    await new Promise((resolve) => setTimeout(resolve, 750));
  }
}
async function send(text) {
  if (!text.trim() || state.activeRun) return;
  $('input').value = ''; $('input').style.height = 'auto';
  $('status').textContent = '正在提交…';
  try {
    const run = await client.sendMessage(state.sessionId, crypto.randomUUID(), text);
    renderer.apply({ id: '', type: 'MESSAGE_COMPLETED', sessionId: state.sessionId, runId: run.id,
      agentVersionId: run.agentVersionId, message: { id: '', role: 'USER', text, runId: run.id } });
  } catch (error) { $('status').textContent = error.message; }
}
$('composer').addEventListener('submit', (event) => { event.preventDefault(); void send($('input').value); });
$('input').addEventListener('keydown', (event) => { if (event.key === 'Enter' && !event.shiftKey) { event.preventDefault(); void send($('input').value); } });
$('input').addEventListener('input', () => { $('input').style.height = 'auto'; $('input').style.height = `${Math.min($('input').scrollHeight, 180)}px`; });
$('new-session').onclick = () => void newSession();
$('workspace').onchange = () => { state.workspaceId = $('workspace').value; state.generation++; void loadSessions(); };
$('stop').onclick = () => { if (state.activeRun) void client.cancelRun(state.activeRun, crypto.randomUUID()).catch((error) => { $('status').textContent = error.message; }); };
document.querySelectorAll('[data-prompt]').forEach((button) => { button.onclick = () => { $('input').value = button.dataset.prompt; $('input').focus(); }; });
loadWorkspaces().catch((error) => { setConnection('offline', '连接失败'); $('status').textContent = error.message; });
