const $ = id => document.getElementById(id);
let ws, activeNote, currentState = 'IDLE', slideTexts = [], pairs = [];
const esc = s => String(s).replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
function toast(text) { $('toast').textContent = text; $('toast').classList.add('show'); clearTimeout(toast.timer); toast.timer = setTimeout(() => $('toast').classList.remove('show'), 7000); }
function show(name) { document.querySelectorAll('.screen').forEach(e => e.classList.remove('active')); $(name + '-screen').classList.add('active'); }
async function api(path, body) {
  const r = await fetch(path, body === undefined ? {} : {method:'POST', headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});
  const data = await r.json(); if (!r.ok) throw new Error(typeof data.detail === 'string' ? data.detail : JSON.stringify(data.detail)); return data;
}
function send(command, extra={}) { if (!ws || ws.readyState !== WebSocket.OPEN) return toast('Нет соединения с сервером'); ws.send(JSON.stringify({command,...extra})); }
function state(value) {
  currentState = value;
  const active = !['IDLE','DONE'].includes(value);
  $('start-button').disabled = active;
  $('choose-folder').disabled = active;
  $('change-folder').disabled = active;
  $('record-status').textContent = value;
  $('status-text').textContent = value;
  if (active) show('record');
  if (value === 'IDLE') show('home');
}
function renderPanels() {
  $('slide-count').textContent = slideTexts.length + ' слайдов';
  $('slide-strip').innerHTML = slideTexts.map((s,i)=>`<article class="slide-card"><strong>Слайд ${i+1}</strong><p>${esc(s)}</p></article>`).join('');
  $('question-count').textContent = pairs.length + ' вопросов';
  $('question-area').innerHTML = pairs.map(p=>`<div><strong>${esc(p.question)}</strong><p>${esc(p.answer)}</p></div>`).join('');
  if (currentState === 'ANSWERING') {
    const b = document.createElement('button'); b.className='btn'; b.textContent='Конспектировать дальше'; b.onclick=()=>send('continue'); $('question-area').append(b);
  }
}
async function refresh() {
  const notes = await api('/api/conspects'); $('note-count').textContent=notes.length;
  $('library').replaceChildren();
  notes.forEach(n=>{ const b=document.createElement('button'); b.className='note-item'; b.textContent=n.title+' · '+n.date;
    b.onclick=async()=>{if (!['IDLE','DONE'].includes(currentState)) return; activeNote=n; $('view-mode').value='full'; try {await readNote(); show('view');} catch(e){toast(e.message);} }; $('library').append(b); });
}
async function readNote() { if (!activeNote) return; const n=await api('/api/conspects/'+encodeURIComponent(activeNote.id)+'?mode='+$('view-mode').value); $('document-content').textContent=n.content; $('document-content').style.whiteSpace='pre-wrap'; }
function connect() {
  ws = new WebSocket(location.origin.replace(/^http/, 'ws')+'/ws');
  ws.onmessage = async e => {
    const m=JSON.parse(e.data);
    if (m.type==='state' || m.type==='snapshot') state(m.state);
    if (m.type==='snapshot') { $('live-note').textContent=m.text; slideTexts=m.slides; pairs=m.pairs; }
    if (m.type==='note_update') $('live-note').textContent=m.text;
    if (m.type==='slide') slideTexts.push(m.description);
    if (m.type==='qa') pairs=m.pairs;
    if (m.type==='error' || m.type==='status') toast(m.message);
    if (m.type==='saved') { $('save-modal').classList.remove('open'); toast('Конспект сохранён'); await refresh(); }
    renderPanels();
  };
  ws.onclose=()=>{ $('status-text').textContent='Соединение потеряно'; $('start-button').disabled=true; setTimeout(connect,1500); };
}
async function chooseFolder() {
  try {
    const path = window.electronAPI ? await window.electronAPI.chooseFolder() : prompt('Абсолютный путь к существующей папке');
    if (!path) return;
    const result=await api('/api/set-folder',{path}); $('folder-path').textContent=result.path; localStorage.setItem('notesFolder',result.path); await refresh();
  } catch(e) {toast(e.message);}
}
['choose-folder','change-folder','modal-choose-folder'].forEach(id=>$(id).onclick=chooseFolder);
$('start-button').onclick=()=>{$('modal-folder-path').textContent=$('folder-path').textContent; $('consent-modal').classList.add('open');};
$('consent-cancel').onclick=()=>$('consent-modal').classList.remove('open');
$('consent-accept').onclick=()=>{slideTexts=[];pairs=[];$('live-note').textContent='';$('consent-modal').classList.remove('open');send('start');};
$('cancel-button').onclick=()=>{if(confirm('Отменить текущую лекцию?')) send('cancel');};
$('save-button').onclick=()=>{$('note-title').value='Лекция '+new Date().toLocaleDateString('ru-RU');$('save-modal').classList.add('open');};
$('save-cancel').onclick=()=>$('save-modal').classList.remove('open');
$('save-confirm').onclick=()=>send('save',{title:$('note-title').value});
$('view-mode').onchange=()=>readNote().catch(e=>toast(e.message));
$('back-button').onclick=$('close-note').onclick=()=>show('home');
$('send-text').onclick=async()=>{try {await api('/api/text',{text:$('transcript').value});$('transcript').value='';} catch(e){toast(e.message);} };
(async()=>{
  try {
    const h=await api('/health'); $('folder-path').textContent=h.folder;
    $('record-subtitle').textContent=h.provider==='mock'?'OFFLINE MOCK — ИИ отключён':`GigaChat · ввод: ${h.capture}`;
    $('elapsed').textContent=h.capture==='system'?'Захват системного звука':'Ввод текста лекции';
    if (!h.configured) toast('Укажите GIGACHAT_CREDENTIALS в .env и перезапустите сервер');
    const folder=localStorage.getItem('notesFolder');
    if(folder) {try {const r=await api('/api/set-folder',{path:folder});$('folder-path').textContent=r.path;}catch(e){toast(e.message);}}
    await refresh(); connect();
  }catch(e){toast(e.message);}
})();
