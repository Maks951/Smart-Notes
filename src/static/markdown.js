/* Markdown is sanitised before insertion. Math is tokenised before Markdown can eat backslashes. */
(() => {
  const escape = s => String(s).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
  const mathExtension = {
    name:'math',level:'inline',
    start(src){const p=src.search(/\$|\\[([]/);return p<0?undefined:p;},
    tokenizer(src){
      const pairs=[['$$','$$',true],['\\[','\\]',true],['\\(','\\)',false],['$','$',false]];
      for(const [left,right,display] of pairs){
        if(!src.startsWith(left))continue;
        const end=src.indexOf(right,left.length);
        if(end<0)continue;
        const text=src.slice(left.length,end);
        if(!display && (!text.trim() || text.includes('\n')))continue;
        return {type:'math',raw:src.slice(0,end+right.length),text,display};
      }
    },
    renderer(token){return '<span data-sn-math="'+(token.display?'display':'inline')+'">'+escape(token.text)+'</span>';}
  };
  marked.use({extensions:[mathExtension],gfm:true,breaks:false});
  window.renderMarkdown = function(element,text){
    const html=marked.parse(String(text||''));
    element.innerHTML=DOMPurify.sanitize(html,{USE_PROFILES:{html:true},ADD_ATTR:['data-sn-math'],
      FORBID_TAGS:['img','style','form','input','button','iframe','object','video','audio'],FORBID_ATTR:['style','id','name']});
    element.querySelectorAll('[data-sn-math]').forEach(node=>{
      const source=node.textContent;
      try{katex.render(source,node,{displayMode:node.dataset.snMath==='display',throwOnError:false,trust:false,strict:'warn',maxExpand:1000});}
      catch{node.textContent=source;}
    });
    element.querySelectorAll('a').forEach(a=>{
      // Notes remain inside the app; no arbitrary protocol or navigation.
      a.removeAttribute('target');
      a.addEventListener('click',e=>e.preventDefault());
      a.title=a.getAttribute('href')||'';
    });
  };
})();
