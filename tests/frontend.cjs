/* DOM behaviour tests; do not claim to test layout or real Windows capture. */
const assert=require('node:assert/strict');
const fs=require('node:fs');const path=require('node:path');const vm=require('node:vm');
const {JSDOM}=require('../src/static/node_modules/jsdom');
const root=path.resolve(__dirname,'../src/static');
const dom=new JSDOM(fs.readFileSync(path.join(root,'index.html'),'utf8'),{url:'http://127.0.0.1:8000',runScripts:'outside-only',pretendToBeVisual:true});
const w=dom.window;const css=w.document.createElement('style');css.textContent=fs.readFileSync(path.join(root,'style.css'),'utf8');w.document.head.append(css);const tick=()=>new Promise(r=>setImmediate(r));
let ws,requests=[],stored=[],profile={surname:'',first_name:'',nickname:''};
class Socket {
  static OPEN=1;
  constructor(){ws=this;this.readyState=1;setImmediate(()=>this.onopen?.());}
  send(text){requests.push(['ws',JSON.parse(text)]);}
  async emit(data){await this.onmessage({data:JSON.stringify(data)});}
}
w.WebSocket=Socket;
w.HTMLDialogElement.prototype.showModal=function(){this.open=true;};
w.HTMLDialogElement.prototype.close=function(){this.open=false;};
w.confirm=()=>true;
w.fetch=async(url,options)=>{
 requests.push([url,options]);let data={};
 if(url==='/health')data={folder:'/tmp/test-notes',provider:'mock',configured:true,audio_available:false,capture:'text',format_interval:45};
 else if(url==='/api/profile'){
   if(options.method==='POST')profile=JSON.parse(options.body);
   data=profile;
 }
 else if(url==='/api/conspects')data=stored;
 else if(options.method==='DELETE')stored=stored.filter(note=>url!=='/api/conspects/'+note.id);
 else if(url.startsWith('/api/conspects/'))data={content:'# Сохранённый конспект\n\n**Определение.**',meta:stored[0]};
 return {ok:true,json:async()=>data};
};
for(const file of ['vendor/marked.umd.js','vendor/purify.min.js','vendor/katex.min.js','markdown.js','app.js'])w.eval(fs.readFileSync(path.join(root,file),'utf8'));
(async()=>{
 await tick();await tick();assert(ws);
 const $=id=>w.document.getElementById(id);
 const math='# Заголовок\n\n| A | B |\n|---|---|\n| 1 | 2 |\n\n$$\\det A = ad-bc$$\n\n\\(x^2\\) и $y_1$\n\n```js\nconst x = 1;\n```\n\n<img src=x onerror="window.pwned=true"><script>window.pwned=true</script>';
 w.renderMarkdown($('document-content'),math);
 assert.equal($('document-content').querySelectorAll('table').length,1);
 assert.equal($('document-content').querySelectorAll('.katex').length,3);
 assert.equal($('document-content').querySelectorAll('script,img').length,0);
 assert.equal(w.pwned,undefined);
 await ws.emit({type:'snapshot',state:'CONSPECTING',blocks:[],draft:[],slides:[],pairs:[]});
 await ws.emit({type:'audio_lag',seconds:42});
 assert($('record-subtitle').textContent.includes('42 с'));
 await ws.emit({type:'note_update',blocks:[],draft:[{text:'Сразу видим новую речь.',source:'audio',at:3}]});
 assert($('live-note').textContent.includes('Сразу видим новую речь.'));
 $('transcript').value='Моя важная заметка';await $('send-text').onclick();
 assert(requests.some(([p,o])=>p==='/api/text'&&JSON.parse(o.body).source==='manual'));
 assert.equal($('transcript').value,'');
 await ws.emit({type:'qa',pairs:[{question:'А почему так?',answer:'',status:'pending'}]});
 assert.equal($('question-area').querySelectorAll('article').length,0);
 assert.equal($('question-count').textContent,'0 / 100');
 await ws.emit({type:'qa',pairs:[{question:'Вопрос?',answer:'## Ответ\n\n'+('Длинное объяснение. '.repeat(300)),status:'ready'}]});
 assert($('question-area').querySelector('h2'));assert.equal($('record-status').textContent,'Запись продолжается');
 $('question-area').querySelector('button').click();assert($('answer-modal').open);$('answer-close').click();assert(!$('answer-modal').open);
 await ws.emit({type:'slide',slide:{id:1,title:'Первый',description:'## Первый',status:'ready'}});
 await ws.emit({type:'slide',slide:{id:2,title:'Второй',description:'## Второй',status:'ready'}});
 assert.equal($('slide-select').value,'0');$('slide-next').click();assert.equal($('slide-select').value,'1');$('slide-prev').click();assert.equal($('slide-select').value,'0');
 await ws.emit({type:'slide',slide:{id:3,title:'Третий',description:'Новый',status:'ready'}});assert.equal($('slide-select').value,'0');
 assert.equal($('slide-count').textContent,'1 из 3');
 // Simulate scroll metrics (jsdom has no layout engine); verify preserved position logic.
 Object.defineProperties($('live-note'),{scrollHeight:{value:2000,configurable:true},clientHeight:{value:200,configurable:true}});$('live-note').scrollTop=100;
 await ws.emit({type:'note_update',blocks:[{text:'Новая реплика',source:'audio',at:5}],draft:[]});
 assert.equal($('live-note').scrollTop,100);assert(!$('jump-latest').hidden);
 stored=[{id:'a'.repeat(32),title:'Матрицы',topic:'Алгебра',date:'2026-11-10',available_modes:['full'],busy:true}];
 await ws.emit({type:'saved',title:'Матрицы'});await ws.emit({type:'state',state:'IDLE'});
 assert.equal(w.document.querySelector('.note-item').disabled,false);
 assert(w.document.querySelector('.topic-group summary').textContent.includes('Алгебра'));
 const style=w.getComputedStyle(w.document.querySelector('.note-item'));
 assert.equal(style.backgroundColor,'rgba(0, 0, 0, 0)');
 await w.document.querySelector('.note-item').onclick();assert($('view-screen').classList.contains('active'));
 assert($('variant-status').textContent.includes('1/3'));
 assert($('build-variants').hidden);
 stored[0].audio_pending=true;
 await ws.emit({type:'audio_progress',id:stored[0].id,message:'Осталось 15 с аудио'});
 assert($('variant-status').textContent.includes('15 с'));
 assert(w.document.querySelector('.note-item small').textContent.includes('15 с'));
 stored[0].busy=false;
 await ws.emit({type:'note_changed',id:stored[0].id});
 assert(!$('build-variants').hidden);
 assert($('build-variants').textContent.includes('распознавание'));
 stored[0].audio_pending=false;stored[0].available_modes=['full','short','super'];
 await ws.emit({type:'note_changed',id:stored[0].id});
 assert($('variant-status').hidden);
 $('view-mode').value='short';await $('view-mode').onchange();
 assert(requests.some(([p])=>p.includes('?mode=short')));
 assert(!requests.some(([p])=>p.includes('/variants')));
 await $('open-profile').onclick();
 $('profile-surname').value='Иванов';$('profile-first-name').value='Иван';$('profile-nickname').value='@ivan';
 await $('profile-form').onsubmit({preventDefault(){}});
 await $('open-profile').onclick();assert.equal($('profile-nickname').value,'@ivan');
 $('profile-cancel').click();
 w.confirm=()=>false;await $('delete-note').onclick();assert.equal(stored.length,1);
 w.confirm=()=>true;await $('delete-note').onclick();assert.equal(stored.length,0);
 assert.equal(w.document.querySelectorAll('.note-item').length,0);assert($('home-screen').classList.contains('active'));
 // Source preview remains local and does not invoke the slide API before recording.
 let frameCalls=0;
 w.electronAPI={listSources:async()=>[{id:'window:7:0',name:'PowerPoint'}],captureFrame:async()=>{frameCalls++;return {id:'window:7:0',name:'PowerPoint',image:'test'};}};
 await $('choose-source').onclick();$('source-select').value='window:7:0';await $('source-select').onchange();
 assert.equal(frameCalls,1);assert(!$('source-preview').hidden);assert(!$('source-confirm').disabled);
 assert(!requests.some(([p])=>p==='/api/slide'));
 await $('source-confirm').onclick();assert.equal($('chosen-source').textContent,'PowerPoint');
 // A slow frame must not delay the save command or late-send the frame into a new session.
 await ws.emit({type:'state',state:'CONSPECTING'});
 let resolveFrame;
 w.electronAPI.captureFrame=()=>new Promise(resolve=>{resolveFrame=resolve;});
 let scheduled;
 const setTimer=w.setTimeout;
 w.setTimeout=(handler,ms,...rest)=>ms===2000?(scheduled=handler):setTimer(handler,ms,...rest);
 await ws.emit({type:'started',audio:false,screen:true});
 assert(scheduled);const frame=scheduled();
 w.setTimeout=setTimer;
 $('transcript').value='Последняя пометка';
 await $('save-confirm').onclick();
 const save=requests.find(([p,o])=>p==='ws' && o.command==='save');
 assert(save);assert.equal(save[1].manual,'Последняя пометка');
 resolveFrame({id:'window:7:0',name:'PowerPoint',image:'late'});
 await frame;
 assert(!requests.some(([p])=>p==='/api/slide'));
 await ws.emit({type:'state',state:'SAVING'});
 assert($('save-button').disabled);assert($('cancel-button').disabled);
 assert.equal($('transcript').value,'');
 await ws.emit({type:'state',state:'STOPPED'});
 await ws.emit({type:'error',message:'Черновик сохранён на диске.'});
 assert(!$('save-button').disabled);assert.equal($('save-button').textContent,'Повторить сохранение');
 assert($('transcript').disabled);assert($('toast').textContent.includes('Черновик'));
 await $('save-confirm').onclick();
 assert.equal(requests.filter(([p,o])=>p==='ws' && o.command==='save').at(-1)[1].manual,'');
 await ws.emit({type:'state',state:'IDLE'});
 assert(!$('start-button').disabled);
 console.log('PASS: Markdown/table/math/XSS, instant draft, manual notes, independent Q&A, slide selection, scroll retention, library categories, read-only variants, local preview');
 dom.window.close();
 // Main-process IPC contract: self windows excluded, only listed ids capturable, no whole-screen fallback.
 const handlers={},sourceList=[{id:'window:1:0',name:'Smart Notes',thumbnail:{isEmpty:()=>false,toDataURL:()=>''}},
 {id:'window:2:0',name:'PowerPoint',thumbnail:{isEmpty:()=>false,toDataURL:()=>'',toJPEG:()=>Buffer.from('jpeg')}},
 {id:'screen:0:0',name:'Whole screen',thumbnail:{isEmpty:()=>false,toDataURL:()=>''}}];
 const mockElectron={app:{whenReady:()=>({then:()=>{}}),on:()=>{}},BrowserWindow:{getAllWindows:()=>[{getMediaSourceId:()=> 'window:1:0'}]},
 ipcMain:{handle:(name,fn)=>handlers[name]=fn},dialog:{},desktopCapturer:{getSources:async()=>sourceList}};
 vm.runInNewContext(fs.readFileSync(path.join(root,'main.js'),'utf8'),{require:name=>name==='electron'?mockElectron:require(name),__dirname:root,URL,Buffer});
 const senderFrame={url:'http://127.0.0.1:8000/'};const event={senderFrame,sender:{mainFrame:senderFrame}};
 assert.equal((await handlers['capture:list'](event)).length,1);
 await assert.rejects(()=>handlers['capture:frame'](event,'window:1:0'));
 assert.equal((await handlers['capture:frame'](event,'window:2:0')).name,'PowerPoint');
 sourceList.splice(1,1);await assert.rejects(()=>handlers['capture:frame'](event,'window:2:0'));
 console.log('PASS: Electron IPC source filtering, self exclusion, disappeared-window failure');
})().catch(e=>{dom.window.close();console.error(e);process.exitCode=1;});
