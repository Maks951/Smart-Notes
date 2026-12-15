const $=id=>document.getElementById(id);
let ws, health, currentState='IDLE', notes=[], activeNote=null, slides=[], pairs=[], selectedSlide=0;
let selectedSource=null, previewSource=null, captureEnabled=false, frameBusy=null, captureEpoch=0, previewEpoch=0;
let submittedManual=null, localBusy=false, readVersion=0, slideRenderKey='', connected=false;
const labels={IDLE:'Готово к работе',CONSPECTING:'Запись продолжается',FINALIZING:'Завершение записи',STOPPED:'Черновик лекции · повторите сохранение',DONE:'Готово к сохранению',SAVING:'Сохранение конспекта'};
function toast(text){$('toast').textContent=text;$('toast').hidden=false;clearTimeout(toast.timer);toast.timer=setTimeout(()=>$('toast').hidden=true,8000);}
function show(screen){document.querySelectorAll('.screen').forEach(e=>e.classList.toggle('active',e.id===screen+'-screen'));$('breadcrumb').textContent='Smart Notes / '+({home:'Главная',record:'Текущая лекция',view:'Мои конспекты'}[screen]);}
async function api(path,body,method=body===undefined?'GET':'POST'){const r=await fetch(path,body===undefined?{method}:{method,headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});const data=await r.json();if(!r.ok)throw new Error(typeof data.detail==='string'?data.detail:JSON.stringify(data.detail));return data;}
function send(command,extra={}){if(!ws||ws.readyState!==WebSocket.OPEN)throw new Error('Нет соединения с сервером');ws.send(JSON.stringify({command,...extra}));}
function setState(value){
  const old=currentState;currentState=value;
  $('status-text').textContent=labels[value]||value;$('record-status').textContent=labels[value]||value;
  const active=value!=='IDLE',saving=['SAVING','FINALIZING'].includes(value);
  $('start-button').disabled=active||!connected;$('choose-folder').disabled=active;
  document.querySelectorAll('.note-item').forEach(b=>b.disabled=active);
  $('save-button').disabled=saving||localBusy;$('cancel-button').disabled=saving;
  $('send-text').disabled=value!=='CONSPECTING'||localBusy;$('open-source').disabled=saving;
  $('save-button').textContent=value==='STOPPED'?'Повторить сохранение':'Сохранить конспект';
  $('transcript').disabled=value!=='CONSPECTING';
  if(saving||value==='STOPPED'){
    captureEnabled=false;captureEpoch++;
  }
  $('save-progress').hidden=!saving;
  if(saving && !$('save-progress').textContent)$('save-progress').textContent='Собираем конспект из полученного материала…';
  if(active)show('record');else if(old!=='IDLE')show('home');
  if(value==='IDLE'){captureEnabled=false;captureEpoch++;}
}
function timeLabel(seconds){const n=Math.floor(seconds||0);return String(Math.floor(n/60)).padStart(2,'0')+':'+String(n%60).padStart(2,'0');}
function renderLive(data){
  const pane=$('live-note'),nearBottom=pane.scrollHeight-pane.clientHeight-pane.scrollTop<65,top=pane.scrollTop;
  const fragment=document.createDocumentFragment();
  const all=[...(data.blocks||[]).map(b=>({...b,draft:false})),...(data.draft||[]).map(b=>({...b,draft:true}))];
  all.sort((a,b)=>a.at-b.at);
  if(!all.length){const p=document.createElement('p');p.className='empty';p.textContent='Ожидаем речь или вашу заметку…';fragment.append(p);}
  all.forEach(b=>{
    const article=document.createElement('article');article.className='live-block'+(b.draft?' draft':'')+(b.source==='manual'?' manual':'');
    const meta=document.createElement('div');meta.className='block-meta';meta.textContent=timeLabel(b.at)+' · '+(b.source==='manual'?'Моя заметка':b.deferred?'Речь · обработка при сохранении':b.draft?'Новая речь · ожидает обработки':b.formatted?'Оформленный фрагмент':'Распознанная реплика');article.append(meta);
    const content=document.createElement('div');
    if(b.markdown){content.className='markdown';renderMarkdown(content,b.markdown);}else{content.className='verbatim';content.textContent=b.text;}
    article.append(content);fragment.append(article);
  });
  pane.replaceChildren(fragment);
  if(nearBottom){pane.scrollTop=pane.scrollHeight;$('jump-latest').hidden=true;}else{pane.scrollTop=top;$('jump-latest').hidden=false;}
}
$('jump-latest').onclick=()=>{$('live-note').scrollTop=$('live-note').scrollHeight;$('jump-latest').hidden=true;};
$('live-note').onscroll=()=>{const e=$('live-note');if(e.scrollHeight-e.clientHeight-e.scrollTop<65)$('jump-latest').hidden=true;};
function renderSlides(force=false){
  selectedSlide=Math.max(0,Math.min(selectedSlide,slides.length-1));
  const select=$('slide-select');select.replaceChildren();
  if(!slides.length){select.add(new Option('Слайдов пока нет',''));}else slides.forEach((s,i)=>select.add(new Option((i+1)+'. '+s.title,String(i))));
  select.value=slides.length?String(selectedSlide):'';select.disabled=!slides.length;
  $('slide-count').textContent=slides.length?(selectedSlide+1)+' из '+slides.length:'0 слайдов';
  $('slide-prev').disabled=selectedSlide<=0;$('slide-next').disabled=selectedSlide>=slides.length-1;
  const s=slides[selectedSlide],key=s?JSON.stringify([s.id,s.status,s.description]):'empty';
  if(force||key!==slideRenderKey){
    slideRenderKey=key;
    if(s){renderMarkdown($('slide-content'),s.status==='processing'?'*Описание слайда готовится…*':s.description);}
    else{$('slide-content').textContent='Здесь появится описание выбранного слайда.';}
    $('slide-content').scrollTop=0;
  }
  $('retry-slide').hidden=!s||s.status!=='error';$('retry-slide').disabled=currentState!=='CONSPECTING';
}
$('slide-prev').onclick=()=>{selectedSlide--;renderSlides(true);};$('slide-next').onclick=()=>{selectedSlide++;renderSlides(true);};$('slide-select').onchange=()=>{selectedSlide=Number($('slide-select').value);renderSlides(true);};
function renderQuestions(){
  pairs=pairs.filter(p=>p.status==='ready' && typeof p.answer==='string' && p.answer.trim());
  const pane=$('question-area'),top=pane.scrollTop,nearBottom=pane.scrollHeight-pane.clientHeight-top<45;
  pane.replaceChildren();$('question-count').textContent=pairs.length+' / 100';
  if(!pairs.length){const p=document.createElement('p');p.className='empty';p.textContent='Вопросы из речи преподавателя появятся здесь.';pane.append(p);}
  pairs.forEach(p=>{
    const card=document.createElement('article');card.className='question-card';const title=document.createElement('h3');title.textContent=p.question;card.append(title);
    const answer=document.createElement('div');answer.className='markdown';renderMarkdown(answer,p.answer);card.append(answer);
    const button=document.createElement('button');button.className='btn small';button.textContent='Развернуть ответ';button.onclick=()=>{$('answer-heading').textContent=p.question;renderMarkdown($('answer-content'),p.answer);$('answer-modal').showModal();};card.append(button);
    pane.append(card);
  });
  pane.scrollTop=nearBottom?pane.scrollHeight:top;
}
$('answer-close').onclick=()=>$('answer-modal').close();
async function refresh(){
  notes=await api('/api/conspects');$('note-count').textContent=String(notes.length);
  const library=$('library'),openTopics=new Map([...library.querySelectorAll('details')].map(e=>[e.dataset.topic,e.open]));library.replaceChildren();
  const groups=new Map();notes.forEach(n=>{const topic=n.topic||'Без темы';if(!groups.has(topic))groups.set(topic,[]);groups.get(topic).push(n);});
  if(!notes.length){const p=document.createElement('p');p.className='empty';p.textContent='Сохрани первую лекцию, и она появится здесь.';library.append(p);}
  $('topics').replaceChildren();
  for(const [topic,items] of groups){
    $('topics').append(new Option(topic,topic));const group=document.createElement('details');group.className='topic-group';group.dataset.topic=topic;group.open=openTopics.get(topic)??true;
    const summary=document.createElement('summary');summary.textContent=topic+' · '+items.length;group.append(summary);
    items.forEach(n=>{const b=document.createElement('button');b.className='note-item'+(activeNote?.id===n.id?' selected':'');b.disabled=currentState!=='IDLE';
      const title=document.createElement('strong');title.textContent=n.title;const meta=document.createElement('small');meta.dataset.noteId=n.id;meta.textContent=n.progress||n.date+' · '+(n.available_modes?.length||1)+'/3 вариантов';b.append(title,meta);
      b.onclick=async()=>{if(currentState!=='IDLE')return;activeNote=n;$('view-mode').value='full';try{await readNote();show('view');library.querySelectorAll('.note-item').forEach(x=>x.classList.remove('selected'));b.classList.add('selected');}catch(e){toast(e.message);}};group.append(b);});library.append(group);
  }
}
function variantStatus(meta){
  const available=meta.available_modes||['full'];
  [...$('view-mode').options].forEach(o=>{o.disabled=!available.includes(o.value);});
  if(meta.audio_pending){
    $('variant-status').hidden=false;
    $('variant-status').textContent=meta.busy?(meta.progress||'Звук сохранён. Ожидается распознавание…'):'Распознавание прервалось. Оставшийся звук сохранён.';
    $('build-variants').hidden=meta.busy;
    $('build-variants').textContent='Продолжить распознавание';
    return;
  }
  $('build-variants').textContent='Подготовить недостающие варианты';
  if(meta.busy){
    $('build-variants').hidden=true;
    $('variant-status').hidden=false;
    $('variant-status').textContent='Полный конспект сохранён. Идёт фоновая обработка · '+available.length+'/3 вариантов готовы.';
    return;
  }
  const missing=available.length<3;
  $('build-variants').hidden=!missing;$('build-variants').disabled=localBusy;
  $('variant-status').hidden=!missing && !String(meta.review||'').startsWith('failed') && meta.status!=='processing';
  $('variant-status').textContent=missing?'Не все варианты готовы. Нажатие кнопки ниже создаст только недостающие; переключение готовых вариантов не вызывает ИИ.':String(meta.review||'').startsWith('failed')?'Проверка ИИ не завершилась: сохранён оформленный конспект.':'Сохранение было прервано; полный конспект доступен.';
}
async function readNote(){
  if(!activeNote)return;const version=++readVersion,id=activeNote.id,mode=$('view-mode').value;
  const result=await api('/api/conspects/'+encodeURIComponent(id)+'?mode='+mode);
  if(version!==readVersion||id!==activeNote?.id)return;
  activeNote={...activeNote,...result.meta};renderMarkdown($('document-content'),result.content);variantStatus(result.meta);
}
$('view-mode').onchange=()=>readNote().catch(e=>toast(e.message));
$('back-button').onclick=()=>show('home');
$('build-variants').onclick=async()=>{
  if(!activeNote||localBusy)return;localBusy=true;$('build-variants').disabled=true;$('build-variants').textContent='Готовим варианты…';
  try{activeNote={...activeNote,...await api('/api/conspects/'+activeNote.id+'/variants',{})};await readNote();await refresh();}
  catch(e){toast(e.message);}finally{localBusy=false;$('build-variants').disabled=false;$('build-variants').textContent=activeNote?.audio_pending?'Продолжить распознавание':'Подготовить недостающие варианты';}
};
$('delete-note').onclick=async()=>{
  if(!activeNote||localBusy)return;
  const {id,title}=activeNote;
  if(!confirm('Удалить «'+title+'» и все его варианты с диска?'))return;
  const button=$('delete-note');
  button.disabled=true;
  try{
    await api('/api/conspects/'+encodeURIComponent(id),undefined,'DELETE');
    if(activeNote?.id===id){
      readVersion++;activeNote=null;
      $('document-content').replaceChildren();show('home');
    }
    await refresh();
    toast('Конспект удалён');
  }catch(e){toast(e.message);}finally{button.disabled=false;}
};
$('open-profile').onclick=async()=>{
  try{
    const profile=await api('/api/profile');
    $('profile-surname').value=profile.surname;
    $('profile-first-name').value=profile.first_name;
    $('profile-nickname').value=profile.nickname;
    $('profile-modal').showModal();
  }catch(e){toast(e.message);}
};
$('profile-cancel').onclick=()=>$('profile-modal').close();
$('profile-form').onsubmit=async event=>{
  event.preventDefault();$('profile-save').disabled=true;
  try{
    await api('/api/profile',{surname:$('profile-surname').value,first_name:$('profile-first-name').value,nickname:$('profile-nickname').value});
    $('profile-modal').close();toast('Профиль сохранён');
  }catch(e){toast(e.message);}finally{$('profile-save').disabled=false;}
};
$('edit-labels').onclick=()=>{if(!activeNote)return;$('edit-title').value=activeNote.title;$('edit-topic').value=activeNote.topic;$('labels-modal').showModal();};
$('labels-cancel').onclick=()=>$('labels-modal').close();
$('labels-confirm').onclick=async()=>{
  const title=$('edit-title').value.trim(),topic=$('edit-topic').value.trim();if(!title||!topic)return toast('Заполни название и категорию');
  $('labels-confirm').disabled=true;
  try{await api('/api/conspects/'+activeNote.id+'/labels',{title,topic});$('labels-modal').close();await refresh();await readNote();}catch(e){toast(e.message);}finally{$('labels-confirm').disabled=false;}
};
function connect(){
  ws=new WebSocket(location.origin.replace(/^http/,'ws')+'/ws');
  ws.onopen=()=>{connected=true;setState(currentState);};
  ws.onmessage=async event=>{
    try{
      const m=JSON.parse(event.data);
      if(m.type==='snapshot'){
        setState(m.state);renderLive(m);slides=m.slides||[];pairs=m.pairs||[];renderSlides();renderQuestions();
        if(m.state==='STOPPED'||m.state==='DONE'){
          $('note-title').value=m.save_title||'';$('note-topic').value=m.save_topic||'';
        }
        if(m.lost_media)toast('Восстановлен текст черновика. Звук и кадры, которые не успели обработать до перезапуска, недоступны.');
        if(m.screen && !selectedSource && m.state==='CONSPECTING'){$('source-status').textContent='Для продолжения захвата выбери окно заново';}
      }
      if(m.type==='state'){setState(m.state);if(m.state==='SAVING'){
        $('save-modal').close();
        if(submittedManual===$('transcript').value)$('transcript').value='';
        submittedManual=null;
      }}
      if(m.type==='started'){
        captureEnabled=m.screen;captureEpoch++;$('record-subtitle').textContent=(health.provider==='mock'?'OFFLINE MOCK · ':'')+(m.audio?'Записываем системный звук':'Аудио выключено · можно добавлять заметки');
        $('manual-panel').open=!m.audio;if(captureEnabled)scheduleFrame(captureEpoch);
      }
      if(m.type==='audio_lag' && currentState==='CONSPECTING'){
        const delay=m.seconds;
        const label=delay<6?'Распознавание в реальном времени':'В очереди '+delay+' с аудио';
        $('record-subtitle').textContent='Системный звук · '+label;
      }
      if(m.type==='audio_progress'){
        document.querySelectorAll('.note-item small').forEach(el=>{
          if(el.dataset.noteId===m.id)el.textContent=m.message;
        });
      }
      if(m.type==='audio_progress' && activeNote?.id===m.id){
        $('variant-status').hidden=false;
        $('variant-status').textContent=m.message;
      }
      if(m.type==='note_update')renderLive(m);
      if(m.type==='slide'){
        const i=slides.findIndex(s=>s.id===m.slide.id);if(i<0)slides.push(m.slide);else slides[i]=m.slide;
        renderSlides();
      }
      if(m.type==='slide_removed'){
        const index=slides.findIndex(s=>s.id===m.id);
        if(index>=0){
          slides.splice(index,1);
          if(index<selectedSlide)selectedSlide--;
          renderSlides();
        }
      }
      if(m.type==='qa'){pairs=m.pairs;renderQuestions();}
      if(m.type==='status'){
        if(currentState==='SAVING')$('save-progress').textContent=m.message;else toast(m.message);
      }
      if(m.type==='error'){submittedManual=null;toast(m.message);$('consent-accept').disabled=false;$('save-confirm').disabled=false;}
      if(m.type==='note_changed'){
        await refresh();
        if(activeNote?.id===m.id && currentState==='IDLE')await readNote();
      }
      if(m.type==='saved'){
        $('save-modal').close();$('save-confirm').disabled=false;captureEnabled=false;captureEpoch++;
        toast(m.meta?.audio_pending?'Конспект и звук сохранены. Распознавание продолжается в фоне.':'Полный конспект «'+m.title+'» сохранён. Обработка продолжается в фоне.');await refresh();
      }
    }catch(e){toast(e.message);}
  };
  ws.onclose=()=>{connected=false;captureEnabled=false;captureEpoch++;$('status-text').textContent='Соединение потеряно · переподключаемся';$('start-button').disabled=true;setTimeout(connect,1500);};
}
$('choose-folder').onclick=async()=>{
  try{const path=window.electronAPI?await window.electronAPI.chooseFolder():prompt('Абсолютный путь к существующей папке');if(!path)return;const r=await api('/api/set-folder',{path});$('folder-path').textContent=r.path;localStorage.setItem('notesFolder',r.path);await refresh();}catch(e){toast(e.message);}
};
$('start-button').onclick=()=>{$('consent-accept').disabled=false;$('consent-modal').showModal();};
$('consent-cancel').onclick=()=>$('consent-modal').close();
$('consent-accept').onclick=()=>{
  try{
    const screen=$('capture-screen').checked;
    if(screen&&!selectedSource)return toast('Сначала выбери окно лекции');
    slides=[];pairs=[];selectedSlide=0;renderSlides(true);renderQuestions();renderLive({});$('save-progress').textContent='';
    $('note-title').value='';$('note-topic').value='';
    send('start',{audio:$('capture-audio').checked,screen,source_name:selectedSource?.name||''});
    $('consent-modal').close();
  }catch(e){toast(e.message);}
};
$('cancel-button').onclick=()=>{if(confirm('Отменить текущую лекцию? Несохранённые данные будут удалены.')){try{captureEnabled=false;captureEpoch++;send('cancel');}catch(e){toast(e.message);}}};
$('save-button').onclick=()=>{$('save-confirm').disabled=false;$('save-modal').showModal();};
$('save-cancel').onclick=()=>$('save-modal').close();
$('save-confirm').onclick=async()=>{
  $('save-confirm').disabled=true;
  try{
    const manual=currentState==='CONSPECTING'?$('transcript').value.trim():'';
    if(manual.length>20000)throw new Error('В заметке можно сохранить до 20 000 символов');
    captureEnabled=false;
    captureEpoch++;
    submittedManual=$('transcript').value;
    send('save',{manual,title:$('note-title').value.trim(),topic:$('note-topic').value.trim()});$('save-modal').close();
  }catch(e){toast(e.message);$('save-confirm').disabled=false;}
};
async function sendManual(){
  const value=$('transcript').value;if(!value.trim())return;
  if(localBusy)throw new Error('Дождитесь отправки заметки');
  localBusy=true;setState(currentState);$('manual-status').textContent='Добавляем…';
  try{await api('/api/text',{text:value,source:'manual'});if($('transcript').value===value)$('transcript').value='';$('manual-status').textContent='Добавлено · Ctrl + Enter — следующая заметка';}
  catch(e){$('manual-status').textContent='Не отправлено — текст оставлен в поле';throw e;}
  finally{localBusy=false;setState(currentState);}
}
$('send-text').onclick=()=>sendManual().catch(e=>toast(e.message));
$('transcript').onkeydown=e=>{if(e.ctrlKey&&e.key==='Enter'){e.preventDefault();sendManual().catch(e=>toast(e.message));}};
async function loadSources(){
  $('source-error').textContent='';$('source-confirm').disabled=true;previewSource=null;
  if(!window.electronAPI?.listSources){$('source-error').textContent='Выбор окна доступен в настольном приложении Electron. В браузере можно работать со звуком и заметками.';return;}
  $('refresh-sources').disabled=true;
  try{
    const list=await window.electronAPI.listSources();$('source-select').replaceChildren();$('source-select').add(new Option('Выбери окно…',''));
    list.forEach(s=>{$('source-select').add(new Option(s.name,s.id));});
    if(selectedSource&&list.some(s=>s.id===selectedSource.id)){$('source-select').value=selectedSource.id;await loadPreview();}
    else{$('source-preview').hidden=true;$('preview-placeholder').hidden=false;if(!list.length)$('source-error').textContent='Нет доступных окон. Открой презентацию и обнови список.';}
  }catch(e){$('source-error').textContent=e.message;}finally{$('refresh-sources').disabled=false;}
}
async function openSources(){if(!$('source-modal').open)$('source-modal').showModal();await loadSources();}
$('choose-source').onclick=$('open-source').onclick=openSources;
$('refresh-sources').onclick=loadSources;
async function loadPreview(){
  const id=$('source-select').value,epoch=++previewEpoch;previewSource=null;$('source-confirm').disabled=true;$('source-error').textContent='';
  if(!id){$('source-preview').hidden=true;$('preview-placeholder').hidden=false;return;}
  try{const frame=await window.electronAPI.captureFrame(id);if(epoch!==previewEpoch)return;previewSource={id:frame.id,name:frame.name};$('source-preview').src='data:image/jpeg;base64,'+frame.image;$('source-preview').hidden=false;$('preview-placeholder').hidden=true;$('source-confirm').disabled=false;}
  catch(e){if(epoch===previewEpoch){$('source-error').textContent=e.message;$('source-preview').hidden=true;$('preview-placeholder').hidden=false;}}
}
$('source-select').onchange=loadPreview;
$('source-cancel').onclick=()=>{previewEpoch++;$('source-modal').close();};
async function commitSource(source){
  if(currentState==='CONSPECTING')await api('/api/capture',{enabled:!!source,source_name:source?.name||''});
  selectedSource=source;captureEpoch++;captureEnabled=currentState==='CONSPECTING'&&!!source;
  $('capture-screen').checked=!!source;$('chosen-source').textContent=source?.name||'Окно не выбрано';
  $('source-status').textContent=source?'Окно: '+source.name:'Захват слайдов выключен';
  $('source-modal').close();if(captureEnabled)scheduleFrame(captureEpoch);
}
$('source-confirm').onclick=()=>{if(previewSource)commitSource(previewSource).catch(e=>toast(e.message));};
$('source-disable').onclick=()=>commitSource(null).catch(e=>toast(e.message));
function scheduleFrame(epoch){setTimeout(()=>captureFrame(epoch),2000);}
async function captureFrame(epoch){
  if(epoch!==captureEpoch||!captureEnabled||!selectedSource||currentState!=='CONSPECTING')return;
  if(frameBusy===epoch){scheduleFrame(epoch);return;}
  frameBusy=epoch;
  try{
    const frame=await window.electronAPI.captureFrame(selectedSource.id);
    if(epoch!==captureEpoch||currentState!=='CONSPECTING')return;
    const result=await api('/api/slide',{image:frame.image,source:frame.id});
    if(epoch===captureEpoch&&result.status==='limit'){
      captureEnabled=false;$('source-status').textContent='Достигнут лимит в 50 слайдов';
    }else if(epoch===captureEpoch)$('source-status').textContent='Окно: '+frame.name+(result.status==='known'?' · уже обработан':'');
  }catch(e){
    if(epoch===captureEpoch&&currentState==='CONSPECTING'){
      captureEnabled=false;$('source-status').textContent='Захват приостановлен: '+e.message;toast('Захват слайдов приостановлен. Нажми «Источник», чтобы проверить окно и продолжить.');
    }
  }finally{if(frameBusy===epoch)frameBusy=null;if(epoch===captureEpoch&&captureEnabled)scheduleFrame(epoch);}
}
$('retry-slide').onclick=retrySlide;
async function retrySlide(){
  if(!selectedSource)return toast('Выбери окно, в котором открыт этот слайд');
  $('retry-slide').disabled=true;
  const epoch=captureEpoch,id=slides[selectedSlide].id;
  try{
    const frame=await window.electronAPI.captureFrame(selectedSource.id);
    if(epoch===captureEpoch)await api('/api/slides/'+id+'/retry',{image:frame.image,source:frame.id});
  }catch(e){if(epoch===captureEpoch)toast(e.message);}finally{if(epoch===captureEpoch)$('retry-slide').disabled=false;}
}
(async()=>{
  try{
    health=await api('/health');$('folder-path').textContent=health.folder;$('provider-label').textContent=health.provider==='mock'?'OFFLINE MOCK':'GigaChat';
    $('capture-audio').checked=health.audio_available&&health.capture==='system';$('capture-audio').disabled=!health.audio_available;
    $('audio-hint').textContent=health.audio_available?'Звук приложений Windows. Микрофон не записывается.':'Для системного звука нужны Windows и зависимости requirements-capture.txt. Ручные заметки доступны.';
    $('capture-screen').checked=health.screen_default&&!!window.electronAPI;
    $('capture-screen').disabled=!window.electronAPI;
    $('record-subtitle').textContent=health.provider==='mock'?'OFFLINE MOCK — генерация ИИ отключена':'GigaChat · оформление новых блоков каждые '+health.format_interval+' с';
    if(!health.configured)toast('Укажите GIGACHAT_CREDENTIALS в .env и перезапустите сервер');
    const folder=localStorage.getItem('notesFolder');if(folder&&folder!==health.folder){try{const r=await api('/api/set-folder',{path:folder});$('folder-path').textContent=r.path;}catch{}}
    await refresh();connect();
  }catch(e){toast(e.message);}
})();
